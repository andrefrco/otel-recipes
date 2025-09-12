package audit

import (
	"context"

	"io"
	"net/http"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor"
	"go.uber.org/zap"
	"gopkg.in/yaml.v3"
)

// auditProcessor is based on schemaprocessor but only audits
// instead of transforming telemetry data
type auditProcessor struct {
	telemetry component.TelemetrySettings
	config    *Config
	log       *zap.Logger
	next      consumer.Traces

	// Use the SAME manager as schemaprocessor
	manager Manager
}

// Manager interface - same as schemaprocessor's translation.Manager
type Manager interface {
	RequestTranslation(ctx context.Context, schemaURL string) (Translation, error)
	AddProvider(p Provider)
}

// Translation interface - same as schemaprocessor's translation.Translation
type Translation interface {
	ApplyAllResourceChanges(resource interface{}, schemaURL string) error
	ApplyScopeSpanChanges(spans interface{}, schemaURL string) error
}

// Provider interface - same as schemaprocessor's translation.Provider
type Provider interface {
	Retrieve(ctx context.Context, schemaURL string) ([]byte, error)
}

func newAuditProcessor(config *Config, set processor.CreateSettings, next consumer.Traces) (processor.Traces, error) {
	// Create semantic manager that loads real semantic conventions
	manager := &semanticManager{
		logger:      set.Logger.Named("semantic-manager"),
		targets:     config.Targets,
		conventions: make(map[string]*SemanticConvention),
		httpClient:  &http.Client{},
	}

	return &auditProcessor{
		telemetry: set.TelemetrySettings,
		config:    config,
		log:       set.Logger,
		next:      next,
		manager:   manager,
	}, nil
}

func (ap *auditProcessor) Start(ctx context.Context, host component.Host) error {
	ap.log.Info("Schema audit processor starting", zap.Strings("targets", ap.config.Targets))
	return nil
}

func (ap *auditProcessor) Shutdown(ctx context.Context) error {
	ap.log.Info("Schema audit processor stopped")
	return nil
}

func (ap *auditProcessor) Capabilities() consumer.Capabilities {
	// Key difference from schemaprocessor: we DON'T mutate data
	return consumer.Capabilities{MutatesData: false}
}

func (ap *auditProcessor) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
	// AUDIT: Copy the schemaprocessor logic but for auditing
	ap.auditTraces(ctx, td)

	// Pass data unchanged to next consumer
	return ap.next.ConsumeTraces(ctx, td)
}

// auditTraces - COPIED from schemaprocessor.processTraces but for auditing
func (ap *auditProcessor) auditTraces(ctx context.Context, td ptrace.Traces) {
	for rt := 0; rt < td.ResourceSpans().Len(); rt++ {
		rTrace := td.ResourceSpans().At(rt)
		resourceSchemaURL := rTrace.SchemaUrl()

		if resourceSchemaURL != "" {
			ap.log.Debug("requesting translation for resourceSchemaURL", zap.String("resourceSchemaURL", resourceSchemaURL))
			tr, err := ap.manager.RequestTranslation(ctx, resourceSchemaURL)
			if err != nil {
				ap.log.Error("failed to request translation", zap.Error(err))
				continue
			}
			// AUDIT: Instead of applying changes, we audit what WOULD change
			ap.auditResourceChanges(rTrace, resourceSchemaURL, tr)
		}

		for ss := 0; ss < rTrace.ScopeSpans().Len(); ss++ {
			span := rTrace.ScopeSpans().At(ss)
			spanSchemaURL := span.SchemaUrl()
			if spanSchemaURL == "" {
				spanSchemaURL = resourceSchemaURL
			}
			if spanSchemaURL == "" {
				// Use first target as fallback for spans without schema
				if len(ap.config.Targets) > 0 {
					spanSchemaURL = ap.config.Targets[0]
				} else {
					continue
				}
			}
			tr, err := ap.manager.RequestTranslation(ctx, spanSchemaURL)
			if err != nil {
				ap.log.Error("failed to request translation", zap.Error(err))
				continue
			}
			// AUDIT: Instead of applying changes, we audit what WOULD change
			ap.auditScopeSpanChanges(span, spanSchemaURL, tr)
		}
	}
}

type AuditReport struct {
	SpanID   string       `json:"span_id"`
	SpanName string       `json:"span_name"`
	Issues   []AuditIssue `json:"issues"`
}

type AuditIssue struct {
	Attribute   string   `json:"attribute"`
	ActualValue string   `json:"actual_value"`
	ValidValues []string `json:"valid_values,omitempty"`
	IssueType   string   `json:"issue_type"`
}

// SemanticConvention represents a semantic convention definition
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

// semanticManager - implements Manager interface for semantic validation
type semanticManager struct {
	logger      *zap.Logger
	targets     []string
	conventions map[string]*SemanticConvention
	httpClient  *http.Client
}

func (m *semanticManager) RequestTranslation(ctx context.Context, schemaURL string) (Translation, error) {
	// Load semantic conventions for this schema
	if err := m.loadSemanticConventions(ctx, schemaURL); err != nil {
		return nil, err
	}

	return &semanticTranslation{
		logger:      m.logger,
		schemaURL:   schemaURL,
		conventions: m.conventions,
	}, nil
}

func (m *semanticManager) AddProvider(p Provider) {
	// Not needed for semantic validation
}

func (m *semanticManager) loadSemanticConventions(_ context.Context, schemaURL string) error {
	if _, exists := m.conventions[schemaURL]; exists {
		return nil // Already loaded
	}

	// Convert schema URL to semantic conventions URLs
	conventionURLs := m.getSemanticConventionURLs(schemaURL)

	for _, url := range conventionURLs {
		m.logger.Info("Loading semantic convention", zap.String("url", url))

		resp, err := m.httpClient.Get(url)
		if err != nil {
			m.logger.Error("Failed to fetch semantic convention", zap.String("url", url), zap.Error(err))
			continue
		}
		defer resp.Body.Close()

		body, err := io.ReadAll(resp.Body)
		if err != nil {
			m.logger.Error("Failed to read response", zap.Error(err))
			continue
		}

		var convention SemanticConvention
		if err := yaml.Unmarshal(body, &convention); err != nil {
			m.logger.Error("Failed to parse YAML", zap.Error(err))
			continue
		}

		m.conventions[url] = &convention
		m.logger.Info("Loaded semantic convention",
			zap.String("url", url),
			zap.Int("groups", len(convention.Groups)))
	}

	return nil
}

func (m *semanticManager) getSemanticConventionURLs(_ string) []string {
	// Load semantic conventions from the correct paths
	baseURL := "https://raw.githubusercontent.com/open-telemetry/semantic-conventions/main/model"

	return []string{
		baseURL + "/messaging/registry.yaml",
		baseURL + "/http/registry.yaml",
		baseURL + "/database/registry.yaml",
		baseURL + "/rpc/registry.yaml",
	}
}

// semanticTranslation - implements Translation interface for semantic validation
type semanticTranslation struct {
	logger      *zap.Logger
	schemaURL   string
	conventions map[string]*SemanticConvention
}

func (t *semanticTranslation) ApplyAllResourceChanges(_ interface{}, schemaURL string) error {
	// Don't actually apply - just audit
	t.logger.Info("AUDIT: Validating resource attributes",
		zap.String("schema_url", schemaURL))
	return nil
}

func (t *semanticTranslation) ApplyScopeSpanChanges(_ interface{}, schemaURL string) error {
	// Don't actually apply - just audit
	t.logger.Info("AUDIT: Validating span attributes",
		zap.String("schema_url", schemaURL))
	return nil
}

// Audit functions
func (ap *auditProcessor) auditResourceChanges(_ ptrace.ResourceSpans, schemaURL string, _ Translation) {
	ap.log.Info("AUDIT: Resource would be transformed",
		zap.String("schema_url", schemaURL))
}

func (ap *auditProcessor) auditScopeSpanChanges(spans ptrace.ScopeSpans, _ string, tr Translation) {
	// Cast to semantic translation to access conventions
	semanticTr, ok := tr.(*semanticTranslation)
	if !ok {
		ap.log.Error("Invalid translation type")
		return
	}

	// Validate each span against semantic conventions
	for i := 0; i < spans.Spans().Len(); i++ {
		span := spans.Spans().At(i)
		ap.validateSpanAttributes(span, semanticTr.conventions)
	}
}

func (ap *auditProcessor) validateSpanAttributes(span ptrace.Span, conventions map[string]*SemanticConvention) {
	var issues []AuditIssue

	// Validate each attribute in the span
	span.Attributes().Range(func(attrName string, attrValue pcommon.Value) bool {
		issue := ap.validateAttribute(attrName, attrValue.AsString(), conventions)
		if issue != nil {
			issues = append(issues, *issue)
		}
		return true
	})

	// Log audit results with structured fields for Loki
	if len(issues) > 0 {
		// Log with structured fields that Loki can parse easily
		ap.log.Warn("SEMANTIC_CONVENTION_VIOLATION",
			zap.String("event_type", "audit_violation"),
			zap.String("span_id", span.SpanID().String()),
			zap.String("span_name", span.Name()),
			zap.Int("violation_count", len(issues)),
			zap.Any("violations", issues),
			zap.String("service", "otel-audit-processor"))
	} else {
		ap.log.Info("SEMANTIC_CONVENTION_OK",
			zap.String("event_type", "audit_success"),
			zap.String("span_id", span.SpanID().String()),
			zap.String("span_name", span.Name()),
			zap.String("service", "otel-audit-processor"))
	}
}

func (ap *auditProcessor) validateAttribute(attrName, attrValue string, conventions map[string]*SemanticConvention) *AuditIssue {
	// Find the attribute definition in semantic conventions
	for _, convention := range conventions {
		for _, group := range convention.Groups {
			for _, attr := range group.Attributes {
				if attr.ID == attrName {
					// Found the attribute definition - validate it
					return ap.validateAttributeValue(attr, attrName, attrValue)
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

func (ap *auditProcessor) validateAttributeValue(attr Attribute, attrName, attrValue string) *AuditIssue {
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

	// For non-enum attributes, just check if value is present
	if attrValue == "" && attr.Requirement == "required" {
		return &AuditIssue{
			Attribute:   attrName,
			ActualValue: attrValue,
			IssueType:   "missing_required_value",
		}
	}

	return nil // Valid
}
