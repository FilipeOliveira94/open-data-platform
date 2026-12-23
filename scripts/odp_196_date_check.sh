#!/usr/bin/env bash
# ODP-196 live evidence: BioGuardia dates outside their bounds become
# out_of_range findings, on this checkout's stack (fresh volumes, scale 0.1,
# seed 7). The dates are those of ODP-188. The generator plants no such date, so
# scripts/odp_196_plant_dates.py writes them into 2026-10-01 v2 and 12-04 v1
# before either lands, with the bounds of HEAD's contracts.
#
# The rounds, and the code each one needs, are those of ODP-188:
#
#   git restore --source origin/main -- config dbt src   # the code before
#   scripts/odp_196_date_check.sh before
#   git restore --source HEAD -- config dbt src          # the changed code
#   scripts/odp_196_date_check.sh after|noop
set -u
case "${1:-}" in
  before|after|noop) ;;
  *) echo "usage: $0 before|after|noop" >&2; exit 2 ;;
esac
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
BOUNDS=".local/odp-196/bounds"
mkdir -p "${BOUNDS}"
git archive HEAD config/contracts | tar -x -C "${BOUNDS}" || exit 1
export CHECK_ISSUE=196
export CHECK_COMPARE=scripts/odp_196_planted_compare.py
export CHECK_PLANT="scripts/odp_196_plant_dates.py ${BOUNDS}/config/contracts"
exec scripts/odp_188_range_check.sh "$@"
