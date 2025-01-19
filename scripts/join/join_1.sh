#!/bin/bash

# Node1's REST API endpoint
NODE1_REST_API="http://192.168.0.102:5011/join"

# Node1's details
NODE_ID="node1"
NODE_IP="192.168.0.102"
NODE_GRPC_PORT=50051

# Send join request to Node1
curl -X POST -H "Content-Type: application/json" \
    -d "{\"node_id\": \"$NODE_ID\", \"ip\": \"$NODE_IP\", \"port\": $NODE_GRPC_PORT}" \
    $NODE1_REST_API

echo "Sent join request to Node1."
