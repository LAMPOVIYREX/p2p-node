#!/usr/bin/env bash
# Start with unshare -Urn bash scripts/run_netem_series.sh <new-output> <binary>
set -euo pipefail
out=${1:?result directory}
binary=${2:?node executable}
shift 2
mkdir -p "$out"
if (( $# == 0 )); then set -- baseline delay loss combined; fi
for mode in "$@"; do
    status=0
    unshare -n bash scripts/isolated_experiment.sh "$out/$mode" "$binary" "$mode" || status=$?
    printf '%s\n' "$status" > "$out/$mode.status"
done
