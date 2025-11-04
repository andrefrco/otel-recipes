package audit

import "go.opentelemetry.io/collector/component"

// Config defines the audit connector configuration
type Config struct {
	SemanticConventions SemanticConventionsConfig `mapstructure:"semantic_conventions"`
	Rules               AuditRules                `mapstructure:"rules"`
}

// SemanticConventionsConfig defines the semantic conventions configuration
type SemanticConventionsConfig struct {
	TargetVersion string   `mapstructure:"target_version"` // Specific version (e.g., "v1.25.0", "main", "latest")
	AutoDiscover  bool     `mapstructure:"auto_discover"`  // Whether to automatically discover models
	Models        []string `mapstructure:"models"`         // Specific model list (optional, overrides auto_discover)
}

// AuditRules defines the audit rules configuration
type AuditRules struct {
	// Enable/disable specific audit types
	EnableHTTPAudit     bool `mapstructure:"enable_http_audit"`
	EnableDatabaseAudit bool `mapstructure:"enable_database_audit"`
	EnableRPCAudit      bool `mapstructure:"enable_rpc_audit"`

	// Strict mode - fail fast on violations
	StrictMode bool `mapstructure:"strict_mode"`
}

// Validate checks if the configuration is valid.
func (cfg *Config) Validate() error {
	// Add validation logic here if needed
	return nil
}

var _ component.Config = (*Config)(nil)
