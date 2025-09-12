package audit

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

const (
	typeStr   = "audit"
	stability = component.StabilityLevelAlpha
)

// NewFactory creates a factory for audit connector.
func NewFactory() connector.Factory {
	return connector.NewFactory(
		component.MustNewType(typeStr),
		createDefaultConfig,
		connector.WithTracesToLogs(createTracesToLogs, stability),
	)
}

// createDefaultConfig creates the default configuration for the connector.
func createDefaultConfig() component.Config {
	return &Config{
		SemanticConventions: SemanticConventionsConfig{
			TargetVersion: "main",
			AutoDiscover:  true,
			Models:        []string{},
		},
		Rules: AuditRules{
			EnableHTTPAudit:     true,
			EnableDatabaseAudit: true,
			EnableRPCAudit:      true,
			StrictMode:          false,
		},
	}
}

func createTracesToLogs(
	_ context.Context,
	set connector.Settings,
	cfg component.Config,
	logsConsumer consumer.Logs,
) (connector.Traces, error) {
	config := cfg.(*Config)

	// Cria um consumer de traces que será o próximo na pipeline
	// Por enquanto, usamos um consumer dummy que não faz nada
	tracesConsumer := &dummyTracesConsumer{}

	return NewAuditConnector(config, tracesConsumer, logsConsumer, set.Logger), nil
}

// dummyTracesConsumer é um consumer dummy para completar a interface
// Na implementação real, isso seria o próximo consumer na pipeline
type dummyTracesConsumer struct{}

func (d *dummyTracesConsumer) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

func (d *dummyTracesConsumer) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
	// Por enquanto, não faz nada
	// Na implementação real, enviaria para o próximo consumer
	return nil
}
