#!/bin/sh
# trino-auth-init (ODP-141): copy the Trino secrets from the host directory
# that `make trino-auth` writes into one volume per reader, mode 600. Prints
# file names only. A missing file stops the stack before Trino or dbt starts.
set -eu

for f in server/password.db server/shared-secret server/trino.pem \
  server/trino-cert.pem server/odp.password odp/odp.password odp/trino-cert.pem; do
  if [ ! -s "/odp-auth/$f" ]; then
    echo "trino-auth-init: missing $f under ODP_TRINO_SECRETS_DIR; run make trino-auth" >&2
    exit 1
  fi
done

# copy DIR OWNER GROUP: write each file beside its target, then rename, so a
# running reader never sees a missing or half-written file.
copy() {
  for src in "/odp-auth/$1"/*; do
    name=$(basename "$src")
    install -m 600 -o "$2" -g "$3" "$src" "/out/$1/.$name.tmp"
    mv -f "/out/$1/.$name.tmp" "/out/$1/$name"
  done
}

copy server 1000 1000
copy odp "${AIRFLOW_UID:-50000}" 0
echo "trino-auth-init: secrets copied"
