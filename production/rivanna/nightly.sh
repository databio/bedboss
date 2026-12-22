#!/usr/bin/env bash
# Fill in the statistics of new BED files in BEDbase. Mobot, the lab's nightly
# job runner on Rivanna, runs this from its own checkout (mobot/jobs.d/
# bedbase-fill-stats.json and mobot/MONITORING.md in databio/lab.databio.org).
#
# Extra options go to `bedboss fill-stats nightly`:
#   bash production/rivanna/nightly.sh --no-save    # calculate, save nothing
set -uo pipefail # never use set -x here: it would print the password

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENVS="$HOME/envs/bedboss-fill-stats"
STATS=/project/shefflab/brickyard/results_pipeline/bedbase_stats
REFERENCES="$STATS/references"
STATE="$STATS/nightly" # not in the checkout, which Mobot wipes every night
BED_CACHE=/project/shefflab/brickyard/datasets_downloaded/bbcache/bedfiles # only read
STARTED="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
ENV_NOTE=""

unset PYTHONPATH # Rivanna sets it, and it would leak into the environment

# Runs however the script ends, so a missing login is reported too
report() {
  rc=$?
  "$ENVS/current/bin/python" "$HERE/job_status.py" --state "$STATE" \
    --started-at "$STARTED" --exit-code "$rc" --note "$ENV_NOTE" || rc=1
  exit "$rc"
}
trap report EXIT

/usr/bin/timeout 20m bash "$HERE/setup_env.sh" ||
  ENV_NOTE="new version failed to build, ran the last good one"

set -a
# shellcheck source=/dev/null
source "$HOME/.mobot-bedbase.env"
set +a
: "${BEDBASE_STATS_DB_HOST:?}" "${BEDBASE_STATS_DB_USER:?}" "${BEDBASE_STATS_DB_PASSWORD:?}"

/usr/bin/timeout --kill-after=5m 200m "$ENVS/current/bin/bedboss" fill-stats nightly \
  --bedbase-config "$HERE/fill_stats_config.yaml" --references "$REFERENCES" \
  --bed-cache "$BED_CACHE" --state "$STATE" --limit 10000 --workers 2 "$@"
