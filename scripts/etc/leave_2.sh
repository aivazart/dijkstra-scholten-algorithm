#!/bin/bash

# Node2's REST API endpoint
NODE2_REST_API="http://192.168.0.202:5012/leave"

# Send leave request to Node2
curl -X POST $NODE2_REST_API

echo "Sent leave request to Node2."
