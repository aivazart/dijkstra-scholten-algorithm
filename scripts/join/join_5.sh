#!/bin/bash

# Node5's REST API endpoint
NODE1_REST_API="http://192.168.0.205:5015/join"

# Node5's details
NODE_ID="node5"
NODE_IP="192.168.0.205"
NODE_GRPC_PORT=50055

# Send join request to Node5
curl -X POST -H "Content-Type: application/json" \
    -d "{\"node_id\": \"$NODE_ID\", \"ip\": \"$NODE_IP\", \"port\": $NODE_GRPC_PORT}" \
    $NODE1_REST_API

echo "Sent join request to Node5."