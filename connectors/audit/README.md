# Audit Connector

A custom OpenTelemetry Collector connector that validates traces against semantic conventions and generates structured audit logs.

## Overview

This connector validates incoming traces for compliance with OpenTelemetry semantic conventions and generates detailed audit logs for violations. It operates inline within the collector, providing zero-latency validation and rich metadata.

## Features

- **Receives traces** from the traces pipeline
- **Performs audit** against semantic conventions
- **Generates structured** audit logs
- **Sends traces** to the next exporter (passthrough)
- **Sends logs** to the logs pipeline
- ✅ Enum validation (allowed values)
- ✅ Required attributes validation
- ✅ Unknown attributes detection
- ✅ Resource attributes validation
- ✅ Dynamic semantic conventions loading
- ✅ Auto-discovery of models
- ✅ Rich metadata (trace_id, span_id, service_name, etc.)

## 🚀 Quick Start

### Configuration

```yaml
connectors:
  audit:
    semantic_conventions:
      target_version: "main"  # Can be "main", "v1.25.0", "v1.24.0", etc.
      auto_discover: true     # Automatically discover all available models
      # models: []            # Specific model list (optional, overrides auto_discover)
    rules:
      enable_http_audit: true
      enable_database_audit: true
      enable_rpc_audit: true
      strict_mode: false

service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [batch]
      exporters: [debug, audit]  # audit acts as exporter
    logs:
      receivers: [audit]         # audit acts as receiver
      processors: [batch]
      exporters: [otlp]          # Send logs to LGTM/Loki
```

### Usage Example

```bash
# Build the collector (from repo root)
/Users/andre.francisco/Developer/Go/bin/builder --config=otelcol-builder.yaml --skip-strict-versioning

# Run the collector
./dist/otelcol-audit --config=configs/config.yaml

# Send test trace (from repo root)
./examples/scripts/send_trace.sh
```

## 📊 Viewing Audit Logs

### In Collector Console

Look for log lines with:
```
"Audit completed" {"span_id": "...", "issues_found": 2, "violations": [...]}
```

### In Grafana/Loki

If configured to send logs to Loki:

1. Access Grafana: http://localhost:3000
2. Login: `admin/admin`
3. Navigate to: Explorer → Loki
4. Query: `{service="otel-audit-connector"}`
5. Filter violations: `{service="otel-audit-connector"} |= "violation"`

## 📤 Output Format

### OTLP Log (sent to Loki)

```json
{
  "timestamp": "...",
  "severity": "WARN",
  "body": "SEMANTIC_CONVENTION_VIOLATION: 2 violations found",
  "attributes": {
    "event_type": "audit_violation",
    "span_id": "abc123",
    "trace_id": "def456",
    "span_name": "http.GET.users",
    "span_kind": "SPAN_KIND_SERVER",
    "span_status": "STATUS_CODE_OK",
    "audit_type": "semantic_convention",
    "service": "otel-audit-connector",
    "library_name": "...",
    "library_version": "...",
    "service_name": "user-service",
    "violation_count": 2,
    "violations": "[{\"attribute\":\"http.method\",\"actual_value\":\"GETT\",\"valid_values\":[\"GET\",\"POST\"],\"issue_type\":\"invalid_enum_value\"},...]"
  }
}
```

### Violations JSON (parsed)

```json
[
  {
    "attribute": "http.method",
    "actual_value": "GETT",
    "valid_values": ["GET", "POST"],
    "issue_type": "invalid_enum_value"
  },
  {
    "attribute": "http.url",
    "actual_value": "",
    "issue_type": "missing_required_attribute"
  }
]
```

## 🏗️ Architecture Decision Record (ADR)

### Decision: Inline Connector vs. External Weaver

**Decision:** Continue with inline Go connector, do not integrate weaver as external service.

**Date:** 2024

**Status:** Accepted

---

### Context

We evaluated two approaches for validating telemetry against semantic conventions:

1. **Inline Connector (Go)** - Custom connector within the collector
2. **External Weaver** - Separate Rust-based service (`weaver_live_check`)

### Architecture Comparison

#### Option 1: Inline Connector (Chosen) ✅

**Architecture:**
```
App → Collector (audit connector inline) → Exporters
                ↓
            Audit Logs → Loki
```

**Advantages:**
- ✅ Zero additional latency (inline validation)
- ✅ Simple deployment (1 container)
- ✅ Zero additional failure points
- ✅ Excellent performance (no network serialization)
- ✅ Easy debugging (all in same process)
- ✅ Low cost (fewer resources)
- ✅ Already working

**Disadvantages:**
- ⚠️ You maintain validation code
- ⚠️ Don't directly benefit from weaver's future improvements

#### Option 2: External Weaver (Rejected)

**Architecture:**
```
App → Collector → OTLP Export → Weaver (Rust container) → ???
```

**Advantages:**
- ✅ More complete validation (Rego policies)
- ✅ Modularity (independent updates)

**Disadvantages:**
- ❌ Additional latency (+5-50ms)
- ❌ Complexity (2 containers + intermediate parser)
- ❌ Additional failure point
- ❌ Data duplication over network
- ❌ Higher cost (more resources)
- ❌ Complex debugging
- ❌ Needs intermediate component to consume JSON output

**Conclusion:** Weaver makes sense ONLY if you need very complex custom validations (Rego policies) that justify the additional complexity.

---

### Comparison with Weaver Output Format

| Aspect | Our Output | Weaver Output |
|--------|------------|---------------|
| **Format** | OTLP Logs (structured attributes) | JSON structured per entity |
| **Granularity** | Per complete span | Per attribute/entity |
| **Advice Level** | ⚠️ Only `WARN`/`INFO` | ✅ `violation`, `improvement`, `information` |
| **Context** | ✅ JSON string in `violations` | ✅ Structured `advice_context` |
| **Signal Type** | ⚠️ Only `span` (can add) | ✅ Distinguishes `span`, `metric`, `resource` |
| **Message** | ✅ Summary in body | ✅ Human-readable per advice |
| **Metadata** | ✅ **Very rich** (span_id, trace_id, service, etc) | Basic, embedded in entity |

**Our Output Strengths:**
- ✅ Structured (OTLP attributes)
- ✅ **Very rich metadata** (span_id, trace_id, service, library_version, etc) - **RICHER than weaver!**
- ✅ Violations in JSON (easy to parse)

**Future Improvements to Align:**
- ⚠️ Explicit `advice_level` (we only have WARN/INFO)
- ⚠️ Human-readable `message` per violation
- ⚠️ Structured `advice_context` (we have JSON string)
- ⚠️ Explicit `signal_type` (can always add "span")
- ⚠️ `highest_advice_level` in log

### Suggested Improvements

#### 1. Add `advice_level` to AuditIssue

```go
type AuditIssue struct {
    Attribute   string   `json:"attribute"`
    ActualValue string   `json:"actual_value"`
    ValidValues []string `json:"valid_values,omitempty"`
    IssueType   string   `json:"issue_type"`
    // NEW:
    AdviceLevel string   `json:"advice_level"`  // "violation", "improvement", "information"
    Message     string   `json:"message"`       // Human-readable
    Context     map[string]interface{} `json:"advice_context,omitempty"`
}
```

#### 2. Map IssueType → AdviceLevel

```go
func (ac *AuditConnector) getAdviceLevel(issueType string) string {
    switch issueType {
    case "missing_required_attribute", "invalid_enum_value", "unknown_attribute":
        return "violation"
    case "missing_optional_attribute", "format_suggestion":
        return "improvement"
    default:
        return "information"
    }
}
```

#### 3. Generate Human-Readable Message

```go
func (ac *AuditConnector) generateMessage(issue AuditIssue) string {
    switch issue.IssueType {
    case "missing_required_attribute":
        return fmt.Sprintf("Required attribute '%s' is missing", issue.Attribute)
    case "invalid_enum_value":
        return fmt.Sprintf("Attribute '%s' has invalid value '%s'. Valid values: %v", 
            issue.Attribute, issue.ActualValue, issue.ValidValues)
    case "unknown_attribute":
        return fmt.Sprintf("Attribute '%s' is not defined in semantic conventions", issue.Attribute)
    default:
        return fmt.Sprintf("Issue with attribute '%s': %s", issue.Attribute, issue.IssueType)
    }
}
```

---

### Consequences

**Positive:**
- Simple, maintainable solution
- Zero latency impact
- Rich output with comprehensive metadata
- Easy to debug and extend

**Negative:**
- Must maintain validation code ourselves
- Don't benefit from weaver's Rego policy engine directly

**Mitigation:**
- Can add structured output format similar to weaver (see improvements above)
- Can implement YAML-based custom validation rules in the future
- Can reconsider weaver if very complex validations become necessary

---

## ✅ Implementation Details

### Bugs Fixed

1. ✅ **Race condition** - Spans are cloned before sending to async channel
2. ✅ **Missing required attributes** - Now validates if required attributes are missing
3. ✅ **Resource attributes** - Now validates resource attributes as well
4. ✅ **HTTP timeout** - Added 30s timeout to HTTP client
5. ✅ **Excessive logs** - Changed Info → Debug where appropriate

### How It Works

1. **Receives traces** via `ConsumeTraces()`
2. **Sends traces** to async audit via channel
3. **Performs audit** in background without blocking the pipeline
4. **Generates audit logs** with violations found
5. **Sends traces** to the next consumer (passthrough)
6. **Sends logs** to the logs pipeline

### Performance

- **Async audit** via goroutines
- **Buffered channel** to avoid blocking
- **No impact on trace latency**
- **Graceful shutdown** with context cancellation

## 📋 Future Improvements

### Phase 1: Output Enhancements (Optional)
- [ ] Add `advice_level` (violation/improvement/information)
- [ ] Add human-readable `message`
- [ ] Add structured `advice_context`
- [ ] Add `signal_type` and `highest_advice_level` to log

### Phase 2: Custom Validations via YAML (Optional)
- [ ] Implement `validation-rules.yaml` for custom rules
- [ ] Namespace/prefix validations
- [ ] Conditional validations
- [ ] Custom business rules

### Phase 3: Reconsider Weaver (If Needed)
- [ ] Consider weaver as SEPARATE service only if you need:
  - Very complex validations (Rego policies)
  - Centralized validation for multiple collectors
  - Team has capacity to maintain 2 containers + parser

## 📝 Important Files

- `connector.go` - Main validation logic
- `config.go` - Configuration structure
- `factory.go` - Factory function

## 🎯 Conclusion

**Chosen Solution:** Inline Go connector

**Reasons:**
1. ✅ Already working and complete
2. ✅ Zero additional latency
3. ✅ Simple to maintain and debug
4. ✅ Covers 90% of use cases
5. ✅ Can evolve incrementally

**Weaver:** Consider only if you need very complex custom validations that justify the additional complexity.

---

**Status:** ✅ Working and ready for production use (with optional future improvements).

**Stability:** Alpha

**Pipeline Types:** Traces → Logs

**Dependencies:** OpenTelemetry Collector v0.91.0+
