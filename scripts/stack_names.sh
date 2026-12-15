#!/usr/bin/env bash
# Frees the stack's fixed container names (docker-compose.yml container_name)
# for this checkout's Compose project, before a Make target starts the stack.
#
# A stopped container of another project is removed with `docker rm`, which
# keeps its volumes. A running one stops the target and is named by its
# Compose project label, read now, so the question to Filipe names the stack
# that actually runs (AGENTS.md "Shared resources").
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

command -v docker >/dev/null 2>&1 || exit 0
config="$(docker compose config --no-interpolate)" || { echo "stack-names: docker compose config failed" >&2; exit 1; }
project="$(sed -n 's/^name: //p' <<< "${config}" | head -n 1)"
[[ -n "${project}" ]] || { echo "stack-names: no project name in docker compose config" >&2; exit 1; }

names="$(sed -n 's/^ *container_name: *//p' docker-compose.yml)"
for name in ${names}; do
  state="$(docker container inspect -f '{{index .Config.Labels "com.docker.compose.project"}} {{.State.Running}}' "${name}" 2>/dev/null)" || continue
  owner="${state% *}"
  running="${state##* }"
  [[ "${owner}" == "${project}" ]] && continue
  if [[ -z "${owner}" ]]; then
    echo "stack-names: ${name} exists outside Compose; ask Filipe before removing it." >&2
    exit 1
  fi
  if [[ "${running}" == "true" ]]; then
    echo "stack-names: ${name} runs in Compose project '${owner}', not '${project}'." >&2
    echo "Ask Filipe before stopping it: docker compose -p ${owner} stop" >&2
    exit 1
  fi
  docker rm "${name}" >/dev/null
  echo "stack-names: removed stopped ${name} of '${owner}' (volumes kept)"
done
