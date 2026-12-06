#!/usr/bin/env bash
# Register or re-apply the olist-synth connector (ODP-44). A PUT of the config is
# idempotent and keeps the stored offsets. The config holds ${env:...}
# placeholders only; the response body is discarded, so nothing is echoed.
set -euo pipefail

url=http://debezium:8083/connectors/olist-synth/config
config=/opt/odp/debezium/olist-synth-connector.json

code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT \
  -H 'Content-Type: application/json' --data "@$config" "$url")
case "$code" in
  200 | 201) echo "connector olist-synth applied (HTTP $code)" ;;
  *)
    echo "connector olist-synth not applied (HTTP $code); see: docker logs odp-debezium" >&2
    exit 1
    ;;
esac
