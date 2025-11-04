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

	// NOTE: When the connector is used as an EXPORTER (as in config.yaml:36),
	// the Collector manages fanout automatically. The tracesConsumer here
	// is only necessary if the connector were used as an intermediate in the pipeline,
	// but in our case, it's always a final destination (only generates logs).
	// Therefore we use a no-op consumer.
	tracesConsumer := &noOpTracesConsumer{}

	return NewAuditConnector(config, tracesConsumer, logsConsumer, set.Logger), nil
}

// noOpTracesConsumer is a consumer that does nothing
// Used because when the connector is configured as an exporter,
// the Collector already manages fanout and this consumer is never called.
// If in the future we want to use the connector as an intermediate (not exporter),
// we would need to inject the next consumer here via connector.Settings.
type noOpTracesConsumer struct{}

func (d *noOpTracesConsumer) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

func (d *noOpTracesConsumer) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
	// No-op: when used as exporter, the Collector doesn't call this method
	// because it already manages fanout automatically for all exporters
	return nil
}
