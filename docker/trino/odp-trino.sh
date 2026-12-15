#!/bin/sh
# Trino CLI inside the trino container, as the odp user over HTTPS (ODP-141).
# The CLI reads the password from TRINO_PASSWORD, so it is in no argv.
# Usage: docker compose exec -T trino odp-trino --execute "SELECT 1"
set -eu
TRINO_PASSWORD="$(cat /etc/trino/odp-auth/odp.password)"
export TRINO_PASSWORD
exec trino --server https://localhost:8443 \
  --truststore-path /etc/trino/odp-auth/trino-cert.pem \
  --user odp --password "$@"
