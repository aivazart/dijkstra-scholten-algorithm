#!/bin/bash
# kill_node3.sh

# Node3's REST API endpoint
NODE3_REST_API="http://192.168.0.203:5013/kill"

# Send kill request to Node3
curl -X POST $NODE3_REST_API

echo "Sent kill request to Node3."
