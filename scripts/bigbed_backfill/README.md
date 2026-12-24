# bigBed backfill (one-time)

Build and upload the bigBed files that are missing for BED files already in
BEDbase, then record one `files` row each. bigBed only — nothing else about the
records is touched.

It runs in three phases so the database is barely used:

| phase  | what it does                                  | db connections |
|--------|-----------------------------------------------|----------------|
| `list` | find the ids that have no bigBed              | **1** (short read) |
| `run`  | build each bigBed + upload to S3, in parallel | **0** |
| `save` | insert the `files` rows, in gentle batches    | **1** (batched write) |

Only `list` and `save` connect, one connection each, and never at the same
time. The parallel `run` phase — where all the time goes — never connects:
chrom sizes come from the local `genome_seqcol.json` cache, BED files from the
local BBClient cache, and the upload goes straight to S3 with a boto3 client.
So however many `--workers` you use, the database never sees more than one
connection from this job.

## 1. Local test first (20–40 files)

```bash
cd scripts/bigbed_backfill

# a) list a handful of missing ids           (one db connection)
python bigbed_backfill.py list \
    --bedbase-config /path/to/config.yaml \
    --output run/ids.tsv --limit 30

# b) build + upload them                      (no db connection)
python bigbed_backfill.py run \
    --ids run/ids.tsv \
    --bed-cache ~/.bbcache/bedfiles \
    --out run --workers 4 \
    --bedbase-config /path/to/config.yaml

# c) write the rows                           (one db connection)
python bigbed_backfill.py save \
    --bedbase-config /path/to/config.yaml \
    --results run
```

**S3 credentials for `run`:** passing `--bedbase-config` makes `run` read the
`s3:` block (expanding `$VAR` placeholders) and set the S3 environment variables
— but only ones that are not already exported, so an exported value always wins:

```bash
export AWS_ACCESS_KEY_ID=...  AWS_SECRET_ACCESS_KEY=...   # optional override
export BEDBASE_S3_ENDPOINT_URL=https://...                # optional, non-AWS S3
export BEDBASE_S3_BUCKET=bedbase                          # optional
```

`run` checks credentials once at the start and stops with a clear message if
none can be found, before building anything. Reading the config here never opens
a database connection.

Verify before scaling up:

- the `.bigBed` objects exist in S3 under `files/<id[0]>/<id[1]>/<id>.bigBed`;
- `save` reports `(inserted): 30` and re-running `save` reports `30` as
  `already present` and inserts nothing;
- `python bigbed_backfill.py list ... --limit 30` now returns different ids
  (the 30 dropped out);
- a spot-check in the database shows `processed`, `indexed`, classification and
  statistics unchanged.

`run` is resumable — re-running with the same `--out` skips ids that already
have a result line, so a killed job just continues. Run **one process per
`--out` folder**; concurrent processes sharing a folder would not partition the
work.

A file is built against its own stored genome digest (falling back to the
canonical digest of its alias); a file that resolves to no chrom sizes is logged
as a failure, not forced. As with the normal pipeline, this trusts the stored
digest to match the BED's chromosome naming — spot-check a few bigBeds in a
genome browser after the first real run.

## 2. One SLURM node, multiple cores

`submit_slurm.sh` runs all three phases in one job on one node, using every
allocated core for the parallel build. Edit the paths and account at the top,
then:

```bash
sbatch submit_slurm.sh
```

Drop `--limit` from the `list` call in the job script to process the whole
backlog. It is safe to resubmit: `run` resumes and `save` is idempotent.

## Minimal database login

The job's database login needs only:

```sql
GRANT CONNECT ON DATABASE bedbase TO bigbed_backfill;
GRANT USAGE ON SCHEMA public TO bigbed_backfill;
GRANT SELECT ON bed, bed_metadata TO bigbed_backfill;   -- list; bbconf reads bed_metadata at startup
GRANT SELECT, INSERT ON files TO bigbed_backfill;        -- list checks, save inserts
GRANT USAGE ON SEQUENCE files_id_seq TO bigbed_backfill; -- files.id is auto-increment
ALTER ROLE bigbed_backfill LOGIN CONNECTION LIMIT 2;     -- the job needs only one
```

Give the connection details to bbconf through the config's `database:` block
(env vars are fine). `save` refuses to run if `PGOPTIONS` forces read-only;
`list` and bbconf startup run read-only on purpose.

## Files

- `bigbed_backfill.py` — the `list` / `run` / `save` commands.
- `submit_slurm.sh` — one-node SLURM job running all three phases.
- `run_local.sh` — the local small-batch test above, as a script.
