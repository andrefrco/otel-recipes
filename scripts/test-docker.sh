#!/bin/bash

set -e

echo "🐳 Testing Audit Connector with Docker"

# Check if Docker is running
if ! docker ps >/dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker first:"
    echo "   - Docker Desktop: Open Docker Desktop app"
    echo "   - Colima: colima start"
    exit 1
fi

# Build the collector for Linux
echo "📦 Building collector for Linux..."
/Users/andre.francisco/Developer/Go/bin/builder --config=otelcol-builder-docker.yaml --skip-strict-versioning

# Check if binary exists
if [ ! -f "./dist/otelcol-audit" ]; then
    echo "❌ Binary not found at ./dist/otelcol-audit"
    echo "Available files in dist/:"
    ls -la ./dist/ | grep -v "^d" | head -10
    exit 1
fi

echo "✅ Linux binary built successfully"

echo "🐳 Starting Docker Compose..."
cd docker
docker-compose down -v 2>/dev/null || true
docker-compose up --build -d

echo "⏳ Waiting for services to be ready..."
sleep 10

# Check if collector is running
if ! docker-compose ps | grep -q "otel-collector.*Up"; then
    echo "❌ Collector failed to start"
    docker-compose logs otel-collector
    exit 1
fi

echo "✅ Services are running!"
echo ""
echo "📊 Grafana: http://localhost:3000"
echo "📡 Collector OTLP HTTP: http://localhost:4318"
echo ""
echo "🧪 Sending test trace..."
cd ..
sleep 2
./examples/scripts/send_trace.sh

echo ""
echo "📋 To view logs:"
echo "   docker-compose -f docker/docker-compose.yaml logs -f otel-collector"
echo ""
echo "🛑 To stop:"
echo "   docker-compose -f docker/docker-compose.yaml down"

