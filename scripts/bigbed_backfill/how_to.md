# How to run the bigBed backfill

Reviewed by a fresh agent (no hard bugs), with its findings applied. Key
hardening: `list`/`save` build the SQLAlchemy engine **directly from the
config's `database:` block** instead of via `BedBaseAgent` — so no
`create_all`/migrations run at startup (won't fail under an INSERT-only login),
no Qdrant client, and the pool is **hard-capped at 1 connection**. Verified:
compiles, correct `postgresql+psycopg` driver, passwords with special chars
handled, `pool_size=1, max_overflow=0`.

## Run it — local (small batch)

```bash
cd /Users/molfar/virginia/repos/bedboss/scripts/bigbed_backfill

python bigbed_backfill.py list --bedbase-config /path/to/config.yaml --output run/ids.tsv --limit 30
python bigbed_backfill.py run  --ids run/ids.tsv --bed-cache ~/.bbcache/bedfiles --out run --workers 4 \
    --bedbase-config /path/to/config.yaml
python bigbed_backfill.py save --bedbase-config /path/to/config.yaml --results run
```

Or: `BEDBASE_CONFIG=/path/to/config.yaml bash run_local.sh`

**S3 credentials:** pass `--bedbase-config` to `run` and it reads them from the
config's `s3:` block, setting the S3 environment variables only if they aren't
already exported (so `export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=…` always
wins). `run` fails fast with a clear message if no credentials can be found,
before building anything.

## Run it — SLURM (one node, many cores)

Put creds in `~/.bigbed-backfill.env`, edit the paths/account at the top of
`submit_slurm.sh`, then:

```bash
cd /Users/molfar/virginia/repos/bedboss/scripts/bigbed_backfill
sbatch submit_slurm.sh
```

Runs `list → run → save` in sequence, `--workers = $SLURM_CPUS_PER_TASK`.
Resubmitting is safe (run resumes, save is idempotent).

**One thing you provide:** the DB login needs `SELECT` on `bed`, `bed_metadata`;
`SELECT,INSERT` on `files`; `USAGE` on `files_id_seq` (exact SQL in `README.md`).
DB connections never exceed 1 at a time regardless of `--workers`.

Verify after the local run: `.bigBed` objects on S3, `save` reports
`(inserted): 30`, re-running `save` inserts nothing.
