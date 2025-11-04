#!/bin/bash

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TRACE_FILE="$SCRIPT_DIR/../traces/test_trace.json"

# Check if trace file exists
if [ ! -f "$TRACE_FILE" ]; then
    echo "Error: Trace file not found at $TRACE_FILE"
    exit 1
fi

# Wait for collector to initialize
echo "Waiting for collector to initialize..."
sleep 3

# Send trace to collector
echo "Sending test trace..."
HTTP_CODE=$(curl -s -w "%{http_code}" -o /tmp/curl_response.txt \
    -X POST \
    -H "Content-Type: application/json" \
    -d @"$TRACE_FILE" \
    http://localhost:4318/v1/traces)

echo "Status: $HTTP_CODE"

if [ -s /tmp/curl_response.txt ]; then
    echo "Response:"
    cat /tmp/curl_response.txt
    echo ""
fi

if [ "$HTTP_CODE" = "200" ]; then
    echo "✅ Trace sent successfully!"
else
    echo "❌ Failed to send trace"
    exit 1
fi

