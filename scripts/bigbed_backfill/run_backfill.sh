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
# Run the whole bigBed backfill (list -> run -> save) with everything passed as
# arguments. Works two ways from the same file:
#
#   # directly (local or an interactive node)
#   bash run_backfill.sh --config /path/config.yaml \
#       --bed-cache ~/.bbcache/bedfiles --out ./run --workers 8 --limit 50
#
#   # as a SLURM job (one node, --cpus-per-task cores)
#   sbatch --cpus-per-task=32 run_backfill.sh --config /path/config.yaml \
#       --bed-cache /project/shefflab/.../bbcache/bedfiles \
#       --out /scratch/$USER/bigbed_backfill
#
# The database sees at most one connection at a time (list reads, save writes);
# the parallel build never connects. Re-running is safe: run resumes, save is
# idempotent.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

usage() {
  cat >&2 <<EOF
Usage: run_backfill.sh --config FILE --bed-cache DIR --out DIR [options]

Required:
  --config FILE      bedbase config.yaml (database: + s3: blocks)
  --bed-cache DIR    BBClient cache of .bed.gz files (<id[0]>/<id[1]>/<id>.bed.gz)
  --out DIR          folder for ids, results, failures and the built bigBeds

Options:
  --workers N        parallel build processes (default: \$SLURM_CPUS_PER_TASK or 8)
  --limit N          process only the newest N missing files (default: all)
  --env FILE         file to 'source' first for credentials (AWS_*, POSTGRES_*)
  --python PATH      python to use (default: python)
  -h, --help         show this and exit
EOF
}

CONFIG="" BED_CACHE="" OUT="" LIMIT="" ENV_FILE=""
WORKERS="${SLURM_CPUS_PER_TASK:-8}"
PY="python"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --config)    CONFIG="$2"; shift 2;;
    --bed-cache) BED_CACHE="$2"; shift 2;;
    --out)       OUT="$2"; shift 2;;
    --workers)   WORKERS="$2"; shift 2;;
    --limit)     LIMIT="$2"; shift 2;;
    --env)       ENV_FILE="$2"; shift 2;;
    --python)    PY="$2"; shift 2;;
    -h|--help)   usage; exit 0;;
    *) echo "Unknown argument: $1" >&2; usage; exit 1;;
  esac
done

[[ -n "$CONFIG" ]]    || { echo "Missing required --config" >&2; usage; exit 1; }
[[ -n "$BED_CACHE" ]] || { echo "Missing required --bed-cache" >&2; usage; exit 1; }
[[ -n "$OUT" ]]       || { echo "Missing required --out" >&2; usage; exit 1; }

unset PYTHONPATH  # Rivanna sets it; keep it out of the environment

# Credentials: an --env file if given, else whatever is already exported.
if [[ -n "$ENV_FILE" ]]; then
  set -a
  # shellcheck source=/dev/null
  source "$ENV_FILE"
  set +a
fi

echo "config=$CONFIG"
echo "bed-cache=$BED_CACHE"
echo "out=$OUT  workers=$WORKERS  limit=${LIMIT:-<all>}"
mkdir -p "$OUT"

echo "== list (one database connection) =="
"$PY" "$HERE/bigbed_backfill.py" list \
  --bedbase-config "$CONFIG" \
  --output "$OUT/ids.tsv" ${LIMIT:+--limit "$LIMIT"}

echo "== run on $WORKERS workers (no database connection) =="
"$PY" "$HERE/bigbed_backfill.py" run \
  --ids "$OUT/ids.tsv" \
  --bed-cache "$BED_CACHE" \
  --out "$OUT" --workers "$WORKERS" \
  --bedbase-config "$CONFIG"

echo "== save (one database connection) =="
"$PY" "$HERE/bigbed_backfill.py" save \
  --bedbase-config "$CONFIG" \
  --results "$OUT"

echo "Backfill finished."
