#!/bin/sh
# Run in the dbt project. Preserve failures while recording their partial results.
set -eu
out=${1:?provide the assessment directory}
stage=${2:?choose build, retry or rebuild}
shift 2
case "$stage" in
  build|rebuild) command=build ;;
  retry) command=retry ;;
  *) echo 'Expected build, retry or rebuild' >&2; exit 2 ;;
esac
[ -f "$out/state.json" ] || { echo 'Run assess first' >&2; exit 2; }
script=$(dirname "$0")/report.py
target=${DBT_TARGET_PATH:-target}
results="$target/run_results.json"
previous=
if [ -f "$results" ]; then previous=$(cksum < "$results"); fi
rc=0
dbt "$command" "$@" || rc=$?
if [ ! -f "$results" ] || [ "$previous" = "$(cksum < "$results")" ]; then
  echo 'dbt did not write fresh results; report unchanged.' >&2
  if [ "$rc" -ne 0 ]; then exit "$rc"; fi
  exit 2
fi
uv run --script "$script" --out "$out" record "$target" --stage "$stage" || {
  echo 'No valid checkpoint. Check the artifacts before the next command.' >&2
  exit 2
}
exit "$rc"
