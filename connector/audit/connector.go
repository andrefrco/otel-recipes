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
	// Para receber traces
	tracesConsumer consumer.Traces

	// Para enviar logs
	logsConsumer consumer.Logs

	// Canal para auditoria assíncrona
	auditChan chan TraceAuditData

	// Configuração
	config *Config

	// Controle de lifecycle
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Logger
	logger *zap.Logger

	// Semantic conventions cache
	conventions map[string]*SemanticConvention
	httpClient  *http.Client
}

// TraceAuditData representa os dados para auditoria
type TraceAuditData struct {
	span     ptrace.Span
	resource pcommon.Resource
	scope    pcommon.InstrumentationScope
}

// SemanticConvention representa uma convenção semântica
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

// NewAuditConnector cria uma nova instância do AuditConnector
func NewAuditConnector(config *Config, tracesConsumer consumer.Traces, logsConsumer consumer.Logs, logger *zap.Logger) *AuditConnector {
	ctx, cancel := context.WithCancel(context.Background())

	return &AuditConnector{
		tracesConsumer: tracesConsumer,
		logsConsumer:   logsConsumer,
		auditChan:      make(chan TraceAuditData, 1000), // Buffer de 1000
		config:         config,
		ctx:            ctx,
		cancel:         cancel,
		logger:         logger,
		conventions:    make(map[string]*SemanticConvention),
		httpClient:     &http.Client{},
	}
}

// Start inicia o connector
func (ac *AuditConnector) Start(ctx context.Context, host component.Host) error {
	ac.logger.Info("Starting audit connector")

	// Carrega as semantic conventions
	if err := ac.loadSemanticConventions(); err != nil {
		ac.logger.Error("Failed to load semantic conventions", zap.Error(err))
		return err
	}

	// Inicia a goroutine de auditoria
	ac.wg.Add(1)
	go ac.auditWorker()

	return nil
}

// Shutdown para o connector
func (ac *AuditConnector) Shutdown(ctx context.Context) error {
	ac.logger.Info("Shutting down audit connector")

	// Cancela o contexto
	ac.cancel()

	// Fecha o canal de auditoria
	close(ac.auditChan)

	// Aguarda a goroutine terminar
	ac.wg.Wait()

	return nil
}

// Capabilities implementa a interface connector.Traces
func (ac *AuditConnector) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

// ConsumeTraces implementa consumer.Traces
func (ac *AuditConnector) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
	ac.logger.Info("ConsumeTraces called",
		zap.Int("resource_spans", td.ResourceSpans().Len()),
		zap.Int("total_spans", td.SpanCount()))

	// Envia traces para auditoria assíncrona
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

				// Cria cópia dos dados para auditoria assíncrona
				auditData := TraceAuditData{
					span:     span,
					resource: resource,
					scope:    scope,
				}

				// Envia para canal de auditoria (não-bloqueante)
				select {
				case ac.auditChan <- auditData:
					ac.logger.Debug("Audit data sent to channel",
						zap.String("span_id", span.SpanID().String()))
				default:
					// Canal cheio, log de warning
					ac.logger.Warn("Audit channel full, skipping audit for span",
						zap.String("span_id", span.SpanID().String()))
				}
			}
		}
	}

	// Envia traces para o próximo consumer (passthrough)
	return ac.tracesConsumer.ConsumeTraces(ctx, td)
}

// auditWorker processa traces para auditoria
func (ac *AuditConnector) auditWorker() {
	ac.logger.Info("Audit worker started")

	for auditData := range ac.auditChan {
		ac.logger.Info("Audit worker processing span",
			zap.String("span_id", auditData.span.SpanID().String()),
			zap.String("span_name", auditData.span.Name()))

		// Realiza auditoria do span
		issues := ac.auditSpan(auditData.span, auditData.resource, auditData.scope)

		ac.logger.Info("Audit completed",
			zap.String("span_id", auditData.span.SpanID().String()),
			zap.Int("issues_found", len(issues)))

		// Gera log de auditoria
		ac.generateAuditLog(auditData.span, auditData.resource, auditData.scope, "semantic_convention", issues)
	}
}

// auditSpan audita um span individual
func (ac *AuditConnector) auditSpan(span ptrace.Span, resource pcommon.Resource, scope pcommon.InstrumentationScope) []AuditIssue {
	var issues []AuditIssue

	// Valida cada atributo no span
	span.Attributes().Range(func(attrName string, attrValue pcommon.Value) bool {
		issue := ac.validateAttribute(attrName, attrValue.AsString())
		if issue != nil {
			issues = append(issues, *issue)
		}
		return true
	})

	return issues
}

// validateSpanAttributes valida os atributos do span
func (ac *AuditConnector) validateAttribute(attrName, attrValue string) *AuditIssue {
	// Encontra a definição do atributo nas semantic conventions
	for _, convention := range ac.conventions {
		for _, group := range convention.Groups {
			for _, attr := range group.Attributes {
				if attr.ID == attrName {
					// Encontrou a definição do atributo - valida
					return ac.validateAttributeValue(attr, attrName, attrValue)
				}
			}
		}
	}

	// Atributo não encontrado nas semantic conventions
	return &AuditIssue{
		Attribute:   attrName,
		ActualValue: attrValue,
		IssueType:   "unknown_attribute",
	}
}

// validateAttributeValue valida o valor de um atributo
func (ac *AuditConnector) validateAttributeValue(attr Attribute, attrName, attrValue string) *AuditIssue {
	// Extrai membros enum do campo type
	var members []EnumValue

	switch typeValue := attr.Type.(type) {
	case map[string]interface{}:
		// Type é um objeto com members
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
		// Type é uma string simples, não precisa de validação enum
	}

	// Se o atributo tem membros enum, valida contra eles
	if len(members) > 0 {
		var validValues []string
		for _, member := range members {
			validValues = append(validValues, member.Value)
			if member.Value == attrValue {
				return nil // Valor válido encontrado
			}
		}

		return &AuditIssue{
			Attribute:   attrName,
			ActualValue: attrValue,
			ValidValues: validValues,
			IssueType:   "invalid_enum_value",
		}
	}

	// Para atributos não-enum, só verifica se o valor está presente
	if attrValue == "" && attr.Requirement == "required" {
		return &AuditIssue{
			Attribute:   attrName,
			ActualValue: attrValue,
			IssueType:   "missing_required_value",
		}
	}

	return nil // Válido
}

// AuditIssue representa um problema encontrado na auditoria
type AuditIssue struct {
	Attribute   string   `json:"attribute"`
	ActualValue string   `json:"actual_value"`
	ValidValues []string `json:"valid_values,omitempty"`
	IssueType   string   `json:"issue_type"`
}

// generateAuditLog gera um log de auditoria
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

	// Adiciona atributos de auditoria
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

	// Adiciona informações da biblioteca e versão
	if scope.Name() != "" {
		record.Attributes().PutStr("library_name", scope.Name())
	}
	if scope.Version() != "" {
		record.Attributes().PutStr("library_version", scope.Version())
	}

	// Adiciona informações do resource (service.name, service.version, etc.)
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

	// Adiciona issues se houver
	if len(issues) > 0 {
		record.Attributes().PutInt("violation_count", int64(len(issues)))

		// Converte issues para JSON string para facilitar parsing no Loki
		issuesJSON, err := json.Marshal(issues)
		if err == nil {
			record.Attributes().PutStr("violations", string(issuesJSON))
		}
	}

	// Adiciona atributos do resource (se existirem)
	if resource.Attributes().Len() > 0 {
		resource.Attributes().CopyTo(record.Attributes())
	}

	ac.logger.Info("About to send audit log to logsConsumer",
		zap.String("span_id", span.SpanID().String()),
		zap.Int("log_records", logs.LogRecordCount()))

	// Envia o log para o consumer
	if err := ac.logsConsumer.ConsumeLogs(context.Background(), logs); err != nil {
		ac.logger.Error("Failed to send audit log", zap.Error(err))
	} else {
		ac.logger.Info("Audit log sent successfully",
			zap.String("span_id", span.SpanID().String()))
	}
}

// loadSemanticConvention carrega uma semantic convention específica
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

// loadSemanticConventions carrega as semantic conventions automaticamente
func (ac *AuditConnector) loadSemanticConventions() error {
	ac.logger.Info("Loading semantic conventions automatically...")

	var models []string
	var err error

	// Verifica se deve usar lista específica de modelos
	if len(ac.config.SemanticConventions.Models) > 0 {
		ac.logger.Info("Using specific models from config",
			zap.Int("count", len(ac.config.SemanticConventions.Models)))
		models = ac.config.SemanticConventions.Models
	} else if ac.config.SemanticConventions.AutoDiscover {
		// Descobre dinamicamente todos os modelos disponíveis
		models, err = ac.discoverAvailableModels()
		if err != nil {
			ac.logger.Warn("Failed to discover models, using fallback list", zap.Error(err))
			models = ac.getFallbackModels()
		}
	} else {
		// Usa lista de fallback
		ac.logger.Info("Using fallback models list")
		models = ac.getFallbackModels()
	}

	var loadedCount int
	var totalGroups int

	for _, model := range models {
		url := ac.buildSemanticConventionURL(model)

		ac.logger.Info("Loading semantic convention", zap.String("url", url))

		// Tenta carregar o modelo
		groups, err := ac.loadSemanticConvention(url)
		if err != nil {
			ac.logger.Debug("Failed to load semantic convention (skipping)",
				zap.String("model", model),
				zap.String("url", url),
				zap.Error(err))
			continue // Pula modelos que não existem
		}

		ac.logger.Info("Loaded semantic convention",
			zap.String("url", url),
			zap.Int("groups", groups))

		loadedCount++
		totalGroups += groups
	}

	ac.logger.Info("Loaded semantic conventions",
		zap.Int("count", loadedCount),
		zap.Int("total_groups", totalGroups))

	return nil
}

// discoverAvailableModels consulta o repositório para descobrir modelos disponíveis
func (ac *AuditConnector) discoverAvailableModels() ([]string, error) {
	// Tenta consultar o índice de modelos do repositório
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

// getFallbackModels retorna uma lista de fallback caso a descoberta falhe
func (ac *AuditConnector) getFallbackModels() []string {
	return []string{
		"http", "database", "rpc", "messaging", "trace", "resource", "cloud", "deployment",
		"device", "exception", "faas", "host", "k8s", "os", "process", "service", "webengine",
		"client", "server", "internal", "general", "network", "system", "user", "session",
		"browser", "mobile", "ai", "llm", "vector", "embedding", "retrieval", "generation",
		"completion", "chat", "function", "tool", "assistant", "content", "metadata",
	}
}

// buildSemanticConventionURL constrói a URL para carregar semantic conventions
func (ac *AuditConnector) buildSemanticConventionURL(model string) string {
	baseURL := "https://raw.githubusercontent.com/open-telemetry/semantic-conventions"

	// Se targetVersion estiver configurado, usa ele
	if ac.config.SemanticConventions.TargetVersion != "" {
		return fmt.Sprintf("%s/%s/model/%s/registry.yaml",
			baseURL, ac.config.SemanticConventions.TargetVersion, model)
	}

	// Senão usa main (versão mais recente)
	return fmt.Sprintf("%s/main/model/%s/registry.yaml", baseURL, model)
}
