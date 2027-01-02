#!/usr/bin/env bash
# Creates the Grafana admin password and the key that encrypts data source
# secrets, outside the repository (ODP-55). An existing file is kept. Prints
# paths only.
set -euo pipefail
dir="${ODP_GRAFANA_SECRETS_DIR:-${HOME}/.config/odp/grafana}"
[[ "${dir}" == /* ]] || { echo "monitoring-auth: ODP_GRAFANA_SECRETS_DIR must be an absolute path" >&2; exit 1; }
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
case "$(realpath -m "${dir}")/" in
  "${root}/.local/"*) ;;  # ignored by git; the live check uses it
  "${root}/"*) echo "monitoring-auth: ODP_GRAFANA_SECRETS_DIR must be outside the repository" >&2; exit 1 ;;
esac

umask 077
mkdir -p "${dir}"
chmod 700 "${dir}"
for name in admin.password secret.key; do
  [[ -s "${dir}/${name}" ]] && continue
  od -An -N24 -tx1 /dev/urandom | tr -d ' \n' > "${dir}/${name}.tmp"
  mv "${dir}/${name}.tmp" "${dir}/${name}"
  echo "monitoring-auth: wrote ${dir}/${name}"
done
