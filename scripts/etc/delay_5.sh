#!/bin/bash

NODE5_REST_API="http://192.168.0.205:5015/setDelay"

DELAY=3

curl -X POST -H "Content-Type: application/json" \
    -d "{\"delay\": $DELAY}" \
    $NODE5_REST_API

echo "Sent set delay request with delay=$DELAY s to Node5."
