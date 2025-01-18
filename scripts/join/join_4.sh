#!/bin/bash

# Node2's REST API endpoint
NODE1_REST_API="http://192.168.0.204:5014/join"

# Node4's details
NODE_ID="node4"
NODE_IP="192.168.0.204"
NODE_GRPC_PORT=50054

# Send join request to Node4
curl -X POST -H "Content-Type: application/json" \
    -d "{\"node_id\": \"$NODE_ID\", \"ip\": \"$NODE_IP\", \"port\": $NODE_GRPC_PORT}" \
    $NODE1_REST_API

echo "Sent join request to Node4."