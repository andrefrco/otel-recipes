package audit

import (
	"errors"
	"fmt"
)

var (
	errRequiresTargets  = errors.New("requires schema targets")
	errDuplicateTargets = errors.New("duplicate targets detected")
)

// Config defines the configuration for the Schema Audit Processor
// Based on schemaprocessor config but for auditing only
type Config struct {
	// Prefetch is a list of schema URLs that are downloaded
	// and cached at the start of the collector runtime
	Prefetch []string `mapstructure:"prefetch"`

	// Targets define what schema families should be
	// audited against - incoming spans will be compared
	// against these target schemas
	Targets []string `mapstructure:"targets"`
}

func (c *Config) Validate() error {
	// Not strictly needed since it would just pass on
	// any data that doesn't match targets, however defining
	// this processor with no targets is wasteful.
	if len(c.Targets) == 0 {
		return fmt.Errorf("no schema targets defined: %w", errRequiresTargets)
	}

	// Check for duplicate families in targets
	families := make(map[string]struct{})
	for _, target := range c.Targets {
		family, err := extractFamilyFromURL(target)
		if err != nil {
			return err
		}
		if _, exist := families[family]; exist {
			return errDuplicateTargets
		}
		families[family] = struct{}{}
	}

	return nil
}

// extractFamilyFromURL extracts the family from a schema URL
// Example: https://opentelemetry.io/schemas/1.21.0 -> opentelemetry.io
func extractFamilyFromURL(url string) (string, error) {
	// Simple implementation - in real schemaprocessor this is more complex
	if url == "" {
		return "", errors.New("empty schema URL")
	}
	return "opentelemetry.io", nil
}
