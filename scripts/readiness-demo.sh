#!/usr/bin/env bash
set -euo pipefail

producer=${PRODUCER_URL:-http://127.0.0.1:18080}
east=${EAST_URL:-http://127.0.0.1:18090}

json_put() { curl -fsS -X PUT -H 'Content-Type: application/json' --data "$3" "$1$2"; }
json_post() { curl -fsS -X POST -H 'Content-Type: application/json' --data "$3" "$1$2"; }
json_delete() { curl -fsS -X DELETE -H 'Content-Type: application/json' --data "$3" "$1$2"; }

# Two services on the producer; checkout requires database.
json_post "$producer" /v1/services '{"uid":"database-uid","namespace":"default","name":"database","generation":1,"ports":[{"name":"http","protocol":"http","port":80,"target_port":18081}],"endpoints":[{"uid":"database-east-1","host":"fixture-east","instance_generation":1}]}'
json_post "$producer" /v1/services '{"uid":"checkout-uid","namespace":"default","name":"checkout","generation":1,"ports":[{"name":"http","protocol":"http","port":80,"target_port":18081}],"endpoints":[{"uid":"checkout-east-1","host":"fixture-east","instance_generation":1}]}'
json_post "$producer" /v1/exports/database-uid '{"peers":["consumer-east"]}'
json_post "$producer" /v1/exports/checkout-uid '{"peers":["consumer-east"]}'
json_post "$producer" /v1/exchange/sync/consumer-east '{}'

# checkout depends on database; probe both through the real fixture.
json_put "$east" /v1/imports/default/checkout/dependencies '{"dependencies":[{"namespace":"default","name":"database"}]}'
json_post "$east" /v1/imports/default/checkout/probe '{}'
json_post "$east" /v1/imports/default/database/probe '{}'
curl -fsS "$east/v1/imports/default/checkout/ready"

# Withdraw database: checkout is blocked and reports the chain to the missing import.
json_delete "$producer" /v1/exports/database-uid '{"peers":["consumer-east"]}'
json_post "$producer" /v1/exchange/sync/consumer-east '{}'
curl -fsS "$east/v1/imports/default/checkout/ready"
curl -fsS "$east/v1/imports/default/checkout/probes"

# Re-import and probe again: readiness recovers with the same stored rule.
json_post "$producer" /v1/exports/database-uid '{"peers":["consumer-east"]}'
json_post "$producer" /v1/exchange/sync/consumer-east '{}'
json_post "$east" /v1/imports/default/database/probe '{}'
curl -fsS "$east/v1/imports/default/checkout/ready"
