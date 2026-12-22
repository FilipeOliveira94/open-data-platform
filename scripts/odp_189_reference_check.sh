#!/usr/bin/env bash
# ODP-189 live evidence: BioGuardia references to species or zones that do not
# exist become missing_reference findings, on this checkout's stack (fresh
# volumes, scale 0.1, seed 7). Dates 2026-10-01 (v1, then v2) and 10-02 hold
# all four planted kinds: detections, lots, devices and incidents.
#
# The rounds, and the code each one needs, are those of ODP-188:
#
#   git restore --source origin/main -- config dbt src   # the code before
#   scripts/odp_189_reference_check.sh before
#   git restore --source HEAD -- config dbt src          # the changed code
#   scripts/odp_189_reference_check.sh after|noop|superseded
set -u
export CHECK_ISSUE=189 CHECK_DATES="2026-10-01 2026-10-02"
export CHECK_COMPARE=scripts/odp_189_planted_compare.py
exec "$(dirname "${BASH_SOURCE[0]}")/odp_188_range_check.sh" "$@"
