#!/usr/bin/env bash
# Local small-batch test of the bigBed backfill (20-40 files).
#
# Set the config path and S3 credentials below (or in the environment), then:
#   bash run_local.sh
#
# Runs all three phases against a small --limit so you can verify the result on
# S3 and in the database before scaling up to SLURM.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

BEDBASE_CONFIG="${BEDBASE_CONFIG:?set BEDBASE_CONFIG to your bedbase config.yaml}"
BED_CACHE="${BED_CACHE:-$HOME/.bbcache/bedfiles}"
OUT="${OUT:-$HERE/run}"
LIMIT="${LIMIT:-30}"
WORKERS="${WORKERS:-4}"

# S3 credentials for the upload. Export AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
# to override; otherwise `run` reads them from the config's s3: block below.

echo "1/3 list (one database connection)"
python "$HERE/bigbed_backfill.py" list \
  --bedbase-config "$BEDBASE_CONFIG" \
  --output "$OUT/ids.tsv" --limit "$LIMIT"

echo "2/3 run (no database connection; S3 creds auto-loaded from config if unset)"
python "$HERE/bigbed_backfill.py" run \
  --ids "$OUT/ids.tsv" \
  --bed-cache "$BED_CACHE" \
  --out "$OUT" --workers "$WORKERS" \
  --bedbase-config "$BEDBASE_CONFIG"

echo "3/3 save (one database connection)"
python "$HERE/bigbed_backfill.py" save \
  --bedbase-config "$BEDBASE_CONFIG" \
  --results "$OUT"

echo "Done. Verify the .bigBed objects on S3 and the files rows, then re-run"
echo "save once more: it should insert nothing (idempotent)."
