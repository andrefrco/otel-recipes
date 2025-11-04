package audit

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"encoding/json"
	"io"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
	"gopkg.in/yaml.v3"
)

// AuditConnector implements both consumer.Traces and component.LogsReceiver
type AuditConnector struct {
	// To receive traces
	tracesConsumer consumer.Traces

	// To send logs
	logsConsumer consumer.Logs

	// Channel for async audit
	auditChan chan TraceAuditData

	// Configuration
	config *Config

	// Lifecycle control
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Logger
	logger *zap.Logger

	// Semantic conventions cache
	conventions map[string]*SemanticConvention
	httpClient  *http.Client
}

// TraceAuditData represents data for audit
// IMPORTANT: All fields are CLONED to avoid race conditions
type TraceAuditData struct {
	span     ptrace.Span                  // Cloned before sending to channel
	resource pcommon.Resource             // Cloned before sending to channel
	scope    pcommon.InstrumentationScope // Cloned before sending to channel
}

// SemanticConvention represents a semantic convention
type SemanticConvention struct {
	Groups []AttributeGroup `yaml:"groups"`
}

type AttributeGroup struct {
	ID         string      `yaml:"id"`
	Type       string      `yaml:"type"`
	Brief      string      `yaml:"brief"`
	Attributes []Attribute `yaml:"attributes"`
}

type Attribute struct {
	ID          string      `yaml:"id"`
	Type        interface{} `yaml:"type"` // Can be string or TypeWithMembers
	Brief       string      `yaml:"brief"`
	Examples    interface{} `yaml:"examples"`
	Requirement string      `yaml:"requirement_level"`
}

type TypeWithMembers struct {
	Members []EnumValue `yaml:"members"`
}

type EnumValue struct {
	ID    string `yaml:"id"`
	Value string `yaml:"value"`
	Brief string `yaml:"brief"`
}

// NewAuditConnector creates a new instance of AuditConnector
func NewAuditConnector(config *Config, tracesConsumer consumer.Traces, logsConsumer consumer.Logs, logger *zap.Logger) *AuditConnector {
	ctx, cancel := context.WithCancel(context.Background())

	return &AuditConnector{
		tracesConsumer: tracesConsumer,
		logsConsumer:   logsConsumer,
		auditChan:      make(chan TraceAuditData, 1000), // Buffer of 1000
		config:         config,
		ctx:            ctx,
		cancel:         cancel,
		logger:         logger,
		conventions:    make(map[string]*SemanticConvention),
		httpClient: &http.Client{
			Timeout: 30 * time.Second, // Timeout to prevent hanging
		},
	}
}

// Start starts the connector
func (ac *AuditConnector) Start(ctx context.Context, host component.Host) error {
	ac.logger.Info("Starting audit connector")

	// Load semantic conventions
	if err := ac.loadSemanticConventions(); err != nil {
		ac.logger.Error("Failed to load semantic conventions", zap.Error(err))
		return err
	}

	// Start audit goroutine
	ac.wg.Add(1)
	go ac.auditWorker()

	return nil
}

// Shutdown stops the connector
func (ac *AuditConnector) Shutdown(ctx context.Context) error {
	ac.logger.Info("Shutting down audit connector")

	// Cancel context
	ac.cancel()

	// Close audit channel
	close(ac.auditChan)

	// Wait for goroutine to finish
	ac.wg.Wait()

	return nil
}

// Capabilities implements the connector.Traces interface
func (ac *AuditConnector) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

// ConsumeTraces implements consumer.Traces
func (ac *AuditConnector) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
	ac.logger.Info("ConsumeTraces called",
		zap.Int("resource_spans", td.ResourceSpans().Len()),
		zap.Int("total_spans", td.SpanCount()))

	// Send traces for async audit
	for i := 0; i < td.ResourceSpans().Len(); i++ {
		rs := td.ResourceSpans().At(i)
		resource := rs.Resource()

		for j := 0; j < rs.ScopeSpans().Len(); j++ {
			ss := rs.ScopeSpans().At(j)
			scope := ss.Scope()

			for k := 0; k < ss.Spans().Len(); k++ {
				span := ss.Spans().At(k)

				ac.logger.Info("Processing span for audit",
					zap.String("span_id", span.SpanID().String()),
					zap.String("span_name", span.Name()))

				// CRITICAL: Clone data to avoid race conditions
				// The Collector may reuse spans after ConsumeTraces returns
				spanClone := ptrace.NewSpan()
				span.CopyTo(spanClone)

				resourceClone := pcommon.NewResource()
				resource.CopyTo(resourceClone)

				scopeClone := pcommon.NewInstrumentationScope()
				scope.CopyTo(scopeClone)

				auditData := TraceAuditData{
					span:     spanClone,
					resource: resourceClone,
					scope:    scopeClone,
				}

				// Send to audit channel (non-blocking)
				select {
				case ac.auditChan <- auditData:
					ac.logger.Debug("Audit data sent to channel",
						zap.String("span_id", span.SpanID().String()))
				default:
					// Channel full, log warning
					ac.logger.Warn("Audit channel full, skipping audit for span",
						zap.String("span_id", span.SpanID().String()))
				}
			}
		}
	}

	// Send traces to next consumer (passthrough)
	return ac.tracesConsumer.ConsumeTraces(ctx, td)
}

// auditWorker processes traces for audit
func (ac *AuditConnector) auditWorker() {
	ac.logger.Info("Audit worker started")

	for auditData := range ac.auditChan {
		ac.logger.Info("Audit worker processing span",
			zap.String("span_id", auditData.span.SpanID().String()),
			zap.String("span_name", auditData.span.Name()))

		// Perform span audit
		issues := ac.auditSpan(auditData.span, auditData.resource, auditData.scope)

		ac.logger.Info("Audit completed",
			zap.String("span_id", auditData.span.SpanID().String()),
			zap.Int("issues_found", len(issues)),
			zap.Any("violations", issues))

		// Generate audit log
		ac.generateAuditLog(auditData.span, auditData.resource, auditData.scope, "semantic_convention", issues)
	}
}

// auditSpan audits an individual span
func (ac *AuditConnector) auditSpan(span ptrace.Span, resource pcommon.Resource, scope pcommon.InstrumentationScope) []AuditIssue {
	var issues []AuditIssue

	// 1. Validate each existing attribute in the span
	span.Attributes().Range(func(attrName string, attrValue pcommon.Value) bool {
		issue := ac.validateAttribute(attrName, attrValue.AsString())
		if issue != nil {
			issues = append(issues, *issue)
		}
		return true
	})

	// 2. Validate missing required attributes in the span
	issues = append(issues, ac.validateMissingRequiredAttributes(span.Attributes())...)

	// 3. Validate resource attributes
	issues = append(issues, ac.validateResourceAttributes(resource)...)

	return issues
}

// validateMissingRequiredAttributes checks if required attributes are missing
func (ac *AuditConnector) validateMissingRequiredAttributes(attributes pcommon.Map) []AuditIssue {
	var issues []AuditIssue

	// Create a quick map of existing attributes for O(1) lookup
	existingAttrs := make(map[string]bool)
	attributes.Range(func(key string, value pcommon.Value) bool {
		existingAttrs[key] = true
		return true
	})

	// Iterate through semantic conventions looking for missing required attributes
	for _, convention := range ac.conventions {
		for _, group := range convention.Groups {
			for _, attr := range group.Attributes {
				if attr.Requirement == "required" {
					if !existingAttrs[attr.ID] {
						issues = append(issues, AuditIssue{
							Attribute:   attr.ID,
							ActualValue: "",
							IssueType:   "missing_required_attribute",
						})
					}
				}
			}
		}
	}

	return issues
}

// validateResourceAttributes validates resource attributes
func (ac *AuditConnector) validateResourceAttributes(resource pcommon.Resource) []AuditIssue {
	var issues []AuditIssue

	// Validate each resource attribute
	resource.Attributes().Range(func(attrName string, attrValue pcommon.Value) bool {
		issue := ac.validateAttribute(attrName, attrValue.AsString())
		if issue != nil {
			// Mark as a resource attribute
			issue.IssueType = "resource_" + issue.IssueType
			issues = append(issues, *issue)
		}
		return true
	})

	return issues
}

// validateSpanAttributes validates span attributes
func (ac *AuditConnector) validateAttribute(attrName, attrValue string) *AuditIssue {
	// Find attribute definition in semantic conventions
	for _, convention := range ac.conventions {
		for _, group := range convention.Groups {
			for _, attr := range group.Attributes {
				if attr.ID == attrName {
					// Found attribute definition - validate
					return ac.validateAttributeValue(attr, attrName, attrValue)
				}
			}
		}
	}

	// Check for template attributes (e.g., k8s.node.label.<key>, k8s.pod.label.<key>)
	// These are dynamic attributes that follow a pattern
	if ac.isTemplateAttribute(attrName) {
		// Template attribute found - it's valid
		return nil
	}

	// Check for known valid attributes that might not be in semantic conventions
	// or are deprecated/legacy but still commonly used
	if ac.isKnownValidAttribute(attrName) {
		// Known valid attribute - accept it
		return nil
	}

	// Special case: k8s attributes that should be in semantic conventions
	// If it starts with k8s. and is not a template, it might be a bug in our loading
	if len(attrName) > 4 && attrName[:4] == "k8s." {
		ac.logger.Debug("K8s attribute not found in conventions",
			zap.String("attribute", attrName),
			zap.Int("conventions_count", len(ac.conventions)))
		// Log first few attribute IDs from k8s model for debugging
		for url, convention := range ac.conventions {
			if len(url) > 0 && url[len(url)-10:] == "k8s/registry.yaml" {
				ac.logger.Debug("K8s convention found",
					zap.String("url", url),
					zap.Int("groups", len(convention.Groups)))
				for _, group := range convention.Groups {
					if len(group.Attributes) > 0 {
						ac.logger.Debug("K8s group attributes sample",
							zap.String("group_id", group.ID),
							zap.Int("attribute_count", len(group.Attributes)),
							zap.String("first_attr", group.Attributes[0].ID))
					}
				}
			}
		}
	}

	// Attribute not found in semantic conventions
	return &AuditIssue{
		Attribute:   attrName,
		ActualValue: attrValue,
		IssueType:   "unknown_attribute",
	}
}

// isKnownValidAttribute checks if an attribute is a known valid attribute
// that may not be in semantic conventions but is widely used and accepted
func (ac *AuditConnector) isKnownValidAttribute(attrName string) bool {
	// Known valid attributes that are commonly used but may not be in all semantic convention versions
	knownValidAttributes := map[string]bool{
		// Code attributes (commonly used for code instrumentation)
		"code.lineno":    true,
		"code.filepath":  true,
		"code.namespace": true,
		"code.function":  true,
		// Thread attributes (commonly used in Java/application instrumentation)
		"thread.name": true,
		"thread.id":   true,
		// Telemetry SDK attributes (common in all SDKs)
		"telemetry.sdk.name":       true,
		"telemetry.sdk.version":    true,
		"telemetry.sdk.language":   true,
		"telemetry.distro.name":    true,
		"telemetry.distro.version": true,
		// Messaging operation (deprecated but still used, replaced by messaging.operation.type/name)
		"messaging.operation": true,
		// Container attributes (should be in container model, but checking here as fallback)
		"container.id": true,
	}

	return knownValidAttributes[attrName]
}

// isTemplateAttribute checks if an attribute name matches a known template pattern
func (ac *AuditConnector) isTemplateAttribute(attrName string) bool {
	// Known template patterns from semantic conventions
	templatePatterns := []string{
		"k8s.node.label.",
		"k8s.node.annotation.",
		"k8s.namespace.label.",
		"k8s.namespace.annotation.",
		"k8s.pod.label.",
		"k8s.pod.annotation.",
		"k8s.replicaset.label.",
		"k8s.replicaset.annotation.",
		"k8s.deployment.label.",
		"k8s.deployment.annotation.",
		"k8s.statefulset.label.",
		"k8s.statefulset.annotation.",
		"k8s.daemonset.label.",
		"k8s.daemonset.annotation.",
		"k8s.job.label.",
		"k8s.job.annotation.",
		"k8s.cronjob.label.",
		"k8s.cronjob.annotation.",
	}

	for _, pattern := range templatePatterns {
		if len(attrName) > len(pattern) && attrName[:len(pattern)] == pattern {
			return true
		}
	}

	return false
}

// validateAttributeValue validates an attribute value
func (ac *AuditConnector) validateAttributeValue(attr Attribute, attrName, attrValue string) *AuditIssue {
	// Extract enum members from type field
	var members []EnumValue

	switch typeValue := attr.Type.(type) {
	case map[string]interface{}:
		// Type is an object with members
		if membersData, ok := typeValue["members"]; ok {
			if membersList, ok := membersData.([]interface{}); ok {
				for _, memberData := range membersList {
					if memberMap, ok := memberData.(map[string]interface{}); ok {
						member := EnumValue{}
						if id, ok := memberMap["id"].(string); ok {
							member.ID = id
						}
						if value, ok := memberMap["value"].(string); ok {
							member.Value = value
						}
						if brief, ok := memberMap["brief"].(string); ok {
							member.Brief = brief
						}
						members = append(members, member)
					}
				}
			}
		}
	case string:
		// Type is a simple string, no enum validation needed
	}

	// If attribute has enum members, validate against them
	if len(members) > 0 {
		var validValues []string
		for _, member := range members {
			validValues = append(validValues, member.Value)
			if member.Value == attrValue {
				return nil // Valid value found
			}
		}

		return &AuditIssue{
			Attribute:   attrName,
			ActualValue: attrValue,
			ValidValues: validValues,
			IssueType:   "invalid_enum_value",
		}
	}

	// For non-enum attributes, only check if value is present
	if attrValue == "" && attr.Requirement == "required" {
		return &AuditIssue{
			Attribute:   attrName,
			ActualValue: attrValue,
			IssueType:   "missing_required_value",
		}
	}

	return nil // Valid
}

// AuditIssue represents a problem found during audit
type AuditIssue struct {
	Attribute   string   `json:"attribute"`
	ActualValue string   `json:"actual_value"`
	ValidValues []string `json:"valid_values,omitempty"`
	IssueType   string   `json:"issue_type"`
}

// generateAuditLog generates an audit log
func (ac *AuditConnector) generateAuditLog(span ptrace.Span, resource pcommon.Resource, scope pcommon.InstrumentationScope, auditType string, issues []AuditIssue) {
	ac.logger.Info("generateAuditLog called",
		zap.String("span_id", span.SpanID().String()),
		zap.Int("issues_count", len(issues)))

	logs := plog.NewLogs()

	// Cria o log record
	logRecord := logs.ResourceLogs().AppendEmpty()
	resource.CopyTo(logRecord.Resource())

	scopeLogs := logRecord.ScopeLogs().AppendEmpty()
	scope.CopyTo(scopeLogs.Scope())

	record := scopeLogs.LogRecords().AppendEmpty()

	// Define campos do log
	record.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))

	if len(issues) > 0 {
		record.SetSeverityText("WARN")
		record.SetSeverityNumber(plog.SeverityNumberWarn)
		record.Body().SetStr(fmt.Sprintf("SEMANTIC_CONVENTION_VIOLATION: %d violations found", len(issues)))
	} else {
		record.SetSeverityText("INFO")
		record.SetSeverityNumber(plog.SeverityNumberInfo)
		record.Body().SetStr("SEMANTIC_CONVENTION_OK: All semantic conventions followed")
	}

	// Add audit attributes
	eventType := "audit_success"
	if len(issues) > 0 {
		eventType = "audit_violation"
	}
	record.Attributes().PutStr("event_type", eventType)
	record.Attributes().PutStr("span_id", span.SpanID().String())
	record.Attributes().PutStr("trace_id", span.TraceID().String())
	record.Attributes().PutStr("span_name", span.Name())
	record.Attributes().PutStr("span_kind", span.Kind().String())
	record.Attributes().PutStr("span_status", span.Status().Code().String())
	record.Attributes().PutStr("audit_type", auditType)
	record.Attributes().PutStr("service", "otel-audit-connector")

	// Add library and version information
	if scope.Name() != "" {
		record.Attributes().PutStr("library_name", scope.Name())
	}
	if scope.Version() != "" {
		record.Attributes().PutStr("library_version", scope.Version())
	}

	// Add resource information (service.name, service.version, etc.)
	if resource.Attributes().Len() > 0 {
		if serviceName, exists := resource.Attributes().Get("service.name"); exists {
			record.Attributes().PutStr("service_name", serviceName.Str())
		}
		if serviceVersion, exists := resource.Attributes().Get("service.version"); exists {
			record.Attributes().PutStr("service_version", serviceVersion.Str())
		}
		if serviceNamespace, exists := resource.Attributes().Get("service.namespace"); exists {
			record.Attributes().PutStr("service_namespace", serviceNamespace.Str())
		}
	}

	// Add issues if any
	if len(issues) > 0 {
		record.Attributes().PutInt("violation_count", int64(len(issues)))

		// Convert issues to JSON string for easier parsing in Loki
		issuesJSON, err := json.Marshal(issues)
		if err == nil {
			record.Attributes().PutStr("violations", string(issuesJSON))
		}
	}

	// Add resource attributes (if they exist)
	if resource.Attributes().Len() > 0 {
		resource.Attributes().CopyTo(record.Attributes())
	}

	ac.logger.Info("About to send audit log to logsConsumer",
		zap.String("span_id", span.SpanID().String()),
		zap.Int("log_records", logs.LogRecordCount()))

	// Send log to consumer
	if err := ac.logsConsumer.ConsumeLogs(context.Background(), logs); err != nil {
		ac.logger.Error("Failed to send audit log", zap.Error(err))
	} else {
		ac.logger.Info("Audit log sent successfully",
			zap.String("span_id", span.SpanID().String()))
	}
}

// loadSemanticConvention loads a specific semantic convention
func (ac *AuditConnector) loadSemanticConvention(url string) (int, error) {
	resp, err := ac.httpClient.Get(url)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}

	var convention SemanticConvention
	if err := yaml.Unmarshal(body, &convention); err != nil {
		return 0, err
	}

	ac.conventions[url] = &convention
	return len(convention.Groups), nil
}

// loadSemanticConventions automatically loads semantic conventions
func (ac *AuditConnector) loadSemanticConventions() error {
	ac.logger.Info("Loading semantic conventions automatically...")

	var models []string
	var err error

	// Check if should use specific model list
	if len(ac.config.SemanticConventions.Models) > 0 {
		ac.logger.Info("Using specific models from config",
			zap.Int("count", len(ac.config.SemanticConventions.Models)))
		models = ac.config.SemanticConventions.Models
	} else if ac.config.SemanticConventions.AutoDiscover {
		// Dynamically discover all available models
		models, err = ac.discoverAvailableModels()
		if err != nil {
			ac.logger.Warn("Failed to discover models, using fallback list", zap.Error(err))
			models = ac.getFallbackModels()
		}
	} else {
		// Use fallback list
		ac.logger.Info("Using fallback models list")
		models = ac.getFallbackModels()
	}

	var loadedCount int
	var totalGroups int

	for _, model := range models {
		url := ac.buildSemanticConventionURL(model)

		ac.logger.Info("Loading semantic convention", zap.String("url", url))

		// Try to load the model
		groups, err := ac.loadSemanticConvention(url)
		if err != nil {
			ac.logger.Debug("Failed to load semantic convention (skipping)",
				zap.String("model", model),
				zap.String("url", url),
				zap.Error(err))
			continue // Skip models that don't exist
		}

		ac.logger.Info("Loaded semantic convention",
			zap.String("url", url),
			zap.String("model", model),
			zap.Int("groups", groups))

		// Log k8s model specifically for debugging
		if model == "k8s" {
			ac.logger.Info("K8s model loaded successfully",
				zap.String("url", url),
				zap.Int("groups", groups))
			// Count attributes in k8s model
			if conv, ok := ac.conventions[url]; ok {
				attrCount := 0
				for _, group := range conv.Groups {
					attrCount += len(group.Attributes)
				}
				ac.logger.Info("K8s model attribute count",
					zap.Int("total_attributes", attrCount))
			}
		}

		loadedCount++
		totalGroups += groups
	}

	ac.logger.Info("Loaded semantic conventions",
		zap.Int("count", loadedCount),
		zap.Int("total_groups", totalGroups))

	return nil
}

// discoverAvailableModels queries the repository to discover available models
func (ac *AuditConnector) discoverAvailableModels() ([]string, error) {
	// Try to query the repository model index
	indexURL := "https://raw.githubusercontent.com/open-telemetry/semantic-conventions/main/model/index.yaml"

	resp, err := ac.httpClient.Get(indexURL)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch model index: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read model index: %w", err)
	}

	var index struct {
		Models []string `yaml:"models"`
	}

	if err := yaml.Unmarshal(body, &index); err != nil {
		return nil, fmt.Errorf("failed to parse model index: %w", err)
	}

	if len(index.Models) > 0 {
		ac.logger.Info("Discovered models from repository", zap.Int("count", len(index.Models)))
		return index.Models, nil
	}

	return nil, fmt.Errorf("no models found in index")
}

// getFallbackModels returns a fallback list in case discovery fails
func (ac *AuditConnector) getFallbackModels() []string {
	return []string{
		"http", "database", "rpc", "messaging", "trace", "resource", "cloud", "deployment",
		"device", "exception", "faas", "host", "k8s", "os", "process", "service", "webengine",
		"client", "server", "internal", "general", "network", "system", "user", "session",
		"browser", "mobile", "ai", "llm", "vector", "embedding", "retrieval", "generation",
		"completion", "chat", "function", "tool", "assistant", "content", "metadata", "container",
	}
}

// buildSemanticConventionURL builds the URL to load semantic conventions
func (ac *AuditConnector) buildSemanticConventionURL(model string) string {
	baseURL := "https://raw.githubusercontent.com/open-telemetry/semantic-conventions"

	// If targetVersion is configured, use it
	if ac.config.SemanticConventions.TargetVersion != "" {
		return fmt.Sprintf("%s/%s/model/%s/registry.yaml",
			baseURL, ac.config.SemanticConventions.TargetVersion, model)
	}

	// Otherwise use main (latest version)
	return fmt.Sprintf("%s/main/model/%s/registry.yaml", baseURL, model)
}
