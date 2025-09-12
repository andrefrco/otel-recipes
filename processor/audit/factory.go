package audit

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/processor"
)

const (
	typeStr   = "audit"
	stability = component.StabilityLevelAlpha
)

// NewFactory creates a factory for the audit processor
func NewFactory() processor.Factory {
	return processor.NewFactory(
		typeStr,
		createDefaultConfig,
		processor.WithTraces(createTracesProcessor, stability),
	)
}

func createDefaultConfig() component.Config {
	return &Config{
		// Default target to latest OpenTelemetry schema
		Targets: []string{"https://opentelemetry.io/schemas/1.21.0"},
	}
}

func createTracesProcessor(
	_ context.Context,
	set processor.CreateSettings,
	cfg component.Config,
	next consumer.Traces,
) (processor.Traces, error) {
	config := cfg.(*Config)

	return newAuditProcessor(config, set, next)
}
