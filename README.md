# OpenTelemetry Recipes

A collection of custom OpenTelemetry Collector components (vibe-coded project).

This repository contains reusable components for the OpenTelemetry Collector, including connectors, processors, exporters, and receivers.

## 🏗️ Repository Structure

```
otel-recipes/
├── connectors/    # Connector components
├── processors/    # Processor components
├── exporters/     # Exporter components
├── receivers/     # Receiver components
├── configs/       # Configuration files
├── examples/      # Usage examples
├── docker/        # Docker setup
└── scripts/       # Build and utility scripts
```

## 📦 Components

### Connectors

- **[Audit Connector](connectors/audit/)** - Validates traces against semantic conventions and generates audit logs

### Processors

_(None yet - contributions welcome!)_

### Exporters

_(None yet - contributions welcome!)_

### Receivers

_(None yet - contributions welcome!)_

## 🚀 Quick Start

### Prerequisites

- Go 1.22+
- OpenTelemetry Collector Builder (`otelcol-builder`)
- `curl` (for testing examples)

### Build

```bash
/Users/andre.francisco/Developer/Go/bin/builder --config=otelcol-builder.yaml --skip-strict-versioning
```

This generates the custom collector binary at `./dist/otelcol-audit`.

### Run

```bash
./dist/otelcol-audit --config=configs/config.yaml
```

### Test

See component-specific READMEs for testing instructions. Example scripts are available in `examples/scripts/`.

Example:
```bash
./examples/scripts/send_trace.sh
```

## 📚 Documentation

Each component has its own README with detailed documentation:

- **Connectors**: See `connectors/<name>/README.md`
- **Processors**: See `processors/<name>/README.md`
- **Exporters**: See `exporters/<name>/README.md`
- **Receivers**: See `receivers/<name>/README.md`

## 🔧 Configuration

Configuration files are in the `configs/` directory. Each component may have its own configuration section in the collector config.

Example configuration structure:

```yaml
connectors:
  audit:
    # Component-specific config
    # See component README for details

service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [batch]
      exporters: [debug, audit]
```

## 📝 Contributing

When adding a new component:

1. Create the component in the appropriate directory (`connectors/`, `processors/`, etc.)
2. Follow the structure guidelines in [STRUCTURE.md](STRUCTURE.md)
3. Add the component to `otelcol-builder.yaml`
4. Create a component-specific README
5. Add examples if applicable

## 📄 License

See [LICENSE](LICENSE) for details.
