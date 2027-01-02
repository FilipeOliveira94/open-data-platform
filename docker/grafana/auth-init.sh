#!/bin/sh
# grafana-auth-init (ODP-55): copy the Grafana secrets that
# `make monitoring-auth` writes on the host into a volume only Grafana (uid
# 472) reads. Prints file names only. A missing or blank file stops the
# profile before Grafana starts, which would otherwise create `admin`/`admin`.
set -eu

for f in admin.password secret.key; do
  if ! grep -q '[^[:space:]]' "/odp-auth/$f" 2>/dev/null; then
    echo "grafana-auth-init: $f is missing or blank in ODP_GRAFANA_SECRETS_DIR; run make monitoring-auth" >&2
    exit 1
  fi
done

for f in admin.password secret.key; do
  install -m 400 -o 472 -g 0 "/odp-auth/$f" "/out/.$f.tmp"
  mv -f "/out/.$f.tmp" "/out/$f"
done
echo "grafana-auth-init: secrets copied"
