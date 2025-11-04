FROM --platform=linux/amd64 alpine:latest

RUN apk --no-cache add ca-certificates
WORKDIR /root/

# Copy the collector binary
COPY dist/otelcol-audit ./otelcol-audit
RUN chmod +x ./otelcol-audit

# Copy the configuration
COPY configs/config.yaml /etc/otelcol/config.yaml

EXPOSE 4317 4318 8888

CMD ["./otelcol-audit", "--config", "/etc/otelcol/config.yaml"]
