#!/bin/bash

# Node3's REST API endpoint
NODE1_REST_API="http://192.168.0.203:5013/join"

# Node2's details
NODE_ID="node3"
NODE_IP="192.168.0.203"
NODE_GRPC_PORT=50053

# Send join request to Node2
curl -X POST -H "Content-Type: application/json" \
    -d "{\"node_id\": \"$NODE_ID\", \"ip\": \"$NODE_IP\", \"port\": $NODE_GRPC_PORT}" \
    $NODE1_REST_API

echo "Sent join request to Node3."