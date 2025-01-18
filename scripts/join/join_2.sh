#!/bin/bash

# Node2's REST API endpoint
NODE1_REST_API="http://192.168.0.202:5012/join"

# Node2's details
NODE_ID="node2"
NODE_IP="192.168.0.202"
NODE_GRPC_PORT=50052

# Send join request to Node2
curl -X POST -H "Content-Type: application/json" \
    -d "{\"node_id\": \"$NODE_ID\", \"ip\": \"$NODE_IP\", \"port\": $NODE_GRPC_PORT}" \
    $NODE1_REST_API

echo "Sent join request to Node2."