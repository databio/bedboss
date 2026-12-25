#!/usr/bin/env bash
#SBATCH --job-name=bigbed-backfill
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=16
#SBATCH --mem=32G
#SBATCH --time=24:00:00
#SBATCH --partition=standard
#SBATCH --account=shefflab
#SBATCH --output=bigbed-backfill-%j.log
#
# One-time bigBed backfill on a single node, one process, many cores.
# All three phases run in sequence; only --workers is parallel.
#
# The database sees at most one connection at a time: a short read in `list`,
# then a batched write in `save`. The long parallel `run` never connects.
#
# Edit the paths/account above and the settings below, then:
#   sbatch submit_slurm.sh
# Resubmitting is safe: `run` resumes, `save` is idempotent. Drop --limit to
# process the whole backlog.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Edit these defaults, or override any of them on the sbatch command line
# (e.g. BEDBASE_CONFIG=/my/config.yaml sbatch submit_slurm.sh).
BEDBASE_CONFIG=${BEDBASE_CONFIG:-/path/to/config.yaml}
BED_CACHE=${BED_CACHE:-/project/shefflab/brickyard/datasets_downloaded/bbcache/bedfiles}
OUT=${OUT:-/project/shefflab/brickyard/results_pipeline/bigbed_backfill}
LIMIT=${LIMIT:-}   # empty = whole backlog; set e.g. LIMIT=1000 for a trial
WORKERS=${SLURM_CPUS_PER_TASK:-16}

unset PYTHONPATH  # Rivanna sets it; keep it out of the environment

# Database credentials for `list`/`save` and S3 credentials for `run`.
# Put them in this file (readable only by you), e.g. ~/.bigbed-backfill.env:
#   export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
#   export BEDBASE_S3_ENDPOINT_URL=... BEDBASE_S3_BUCKET=bedbase
#   export POSTGRES_HOST=... POSTGRES_USER=... POSTGRES_PASSWORD=...
set -a
# shellcheck source=/dev/null
source "$HOME/.bigbed-backfill.env"
set +a

echo "list (one database connection)"
python "$HERE/bigbed_backfill.py" list \
  --bedbase-config "$BEDBASE_CONFIG" \
  --output "$OUT/ids.tsv" ${LIMIT:+--limit "$LIMIT"}

echo "run on $WORKERS workers (no database connection; S3 creds from config if unset)"
python "$HERE/bigbed_backfill.py" run \
  --ids "$OUT/ids.tsv" \
  --bed-cache "$BED_CACHE" \
  --out "$OUT" --workers "$WORKERS" \
  --bedbase-config "$BEDBASE_CONFIG"

echo "save (one database connection)"
python "$HERE/bigbed_backfill.py" save \
  --bedbase-config "$BEDBASE_CONFIG" \
  --results "$OUT"

echo "Backfill job finished."
