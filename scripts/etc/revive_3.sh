#!/bin/bash

# Node3's REST API endpoint
NODE3_REST_API="http://192.168.0.203:5013/revive"

# Send revive request to Node3
curl -X POST $NODE3_REST_API

echo "Sent revive request to Node3."