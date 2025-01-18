#!/bin/bash
# start_work_node1.sh

# Node1's REST API endpoint
NODE1_REST_API="http://192.168.0.201:5011/startWork"

# Amount of work to start
WORK_AMOUNT=60

# Send start work request to Node1
curl -X POST -H "Content-Type: application/json" \
    -d "{\"amount\": $WORK_AMOUNT}" \
    $NODE1_REST_API

echo "Sent start work request with amount $WORK_AMOUNT to Node1."
