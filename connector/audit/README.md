# Audit Connector

O **Audit Connector** é um componente híbrido do OpenTelemetry Collector que audita traces contra semantic conventions e gera logs de auditoria.

## Funcionalidades

- **Recebe traces** do pipeline de traces
- **Faz auditoria** contra semantic conventions
- **Gera logs** de auditoria estruturados
- **Envia traces** para o próximo exporter (passthrough)
- **Envia logs** para o pipeline de logs

## Arquitetura

```yaml
connectors:
  audit:
    semantic_conventions:
      - https://opentelemetry.io/schemas/1.21.0
    rules:
      enable_http_audit: true
      enable_database_audit: true
      enable_rpc_audit: true
      strict_mode: false

service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [audit, batch]
      exporters: [debug, audit]  # audit atua como exporter
    
    logs:
      receivers: [audit]  # audit atua como receiver
      processors: [batch]
      exporters: [otlp]
```

## Como Funciona

1. **Recebe traces** via `ConsumeTraces()`
2. **Envia traces** para auditoria assíncrona via canal
3. **Faz auditoria** em background sem bloquear o pipeline
4. **Gera logs** de auditoria com violações encontradas
5. **Envia traces** para o próximo consumer (passthrough)
6. **Envia logs** para o pipeline de logs

## Output dos Logs

```json
{
  "timestamp": "2024-01-15T10:30:00Z",
  "level": "INFO",
  "audit_type": "semantic_violation",
  "span_id": "abc123",
  "trace_id": "def456", 
  "service_name": "user-service",
  "span_name": "GET /users",
  "violations": [
    "Missing required attribute: http.method",
    "Missing required attribute: http.url"
  ]
}
```

## Configuração

### Semantic Conventions
- URLs para carregar definições de semantic conventions
- Suporte a múltiplas fontes

### Rules
- `enable_http_audit`: Habilita auditoria HTTP
- `enable_database_audit`: Habilita auditoria de banco
- `enable_rpc_audit`: Habilita auditoria RPC
- `strict_mode`: Modo estrito (falha rápido em violações)

## Performance

- **Auditoria assíncrona** via goroutines
- **Canal bufferizado** para evitar bloqueios
- **Não impacta latência** dos traces
- **Graceful shutdown** com context cancellation

## Uso

1. Adicione o connector ao `otelcol-builder.yaml`
2. Configure no `config.yaml`
3. Compile com `ocb build`
4. Execute o collector

## Exemplo de Uso

```bash
# Compilar
ocb build

# Executar
./dist/otelcol-audit --config config.yaml
```

## Status

- **Stability**: Alpha
- **Pipeline Types**: Traces → Logs
- **Dependencies**: OpenTelemetry Collector v0.91.0+
