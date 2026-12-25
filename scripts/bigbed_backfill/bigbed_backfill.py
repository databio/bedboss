"""
One-time backfill of missing bigBed files for BEDbase, bigBed only.

Many BED files in BEDbase have statistics but no bigBed. Building a bigBed is
cheap: read the (already cached) BED file, build it against the file's reference
genome, upload it to S3, and record one row in the ``files`` table. This script
does that for the backlog, in the same three-phase shape as ``bedboss
fill-stats`` so the database is touched as little as possible:

    list   read the ids that have no bigBed     (ONE db connection, seconds)
    run    build + upload to S3, in parallel     (NO db connections)
    save   insert the files rows, in batches     (ONE db connection)

The database connection budget is the whole reason for the split. The only
phases that connect are ``list`` (a short read) and ``save`` (a gentle batched
write); each holds a single connection and they never overlap. The parallel
``run`` phase — where all the time goes — never connects to the database:

  * chrom sizes come from the local ``genome_seqcol.json`` cache (no db, and no
    network once it is warm),
  * BED files come from the local BBClient cache (``--bed-cache``),
  * the bigBed is uploaded straight to S3 with a boto3 client built from
    credentials in the environment or the config's ``s3:`` block — not through
    bbconf, so no database engine is created in the workers.

``run`` is resumable: ids that already have a result line are skipped, so a
killed job just continues. ``save`` is idempotent: ids that already have a
bigBed row are skipped, and it never touches ``processed``, ``indexed``,
classification, or statistics — only an INSERT into ``files``.

Typical use (small local test first, then one SLURM node):

    python bigbed_backfill.py list --bedbase-config config.yaml \\
        --output run/ids.tsv --limit 30
    python bigbed_backfill.py run --ids run/ids.tsv \\
        --bed-cache ~/.bbcache/bedfiles --out run --workers 4
    python bigbed_backfill.py save --bedbase-config config.yaml --results run

See README.md for the SLURM job and the minimal database grants.
"""

import json
import logging
import multiprocessing
import os
import socket
import time
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from concurrent.futures.process import BrokenProcessPool
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Iterator, Optional

import typer

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
_LOGGER = logging.getLogger("bigbed_backfill")

# S3 layout of a file object, matching bbconf's upload_files_s3:
#   files/<id[0]>/<id[1]>/<basename>
S3_FILE_FOLDER = "files"
BIGBED_NAME = "bigbed_file"  # the files.name that get_missing_files looks for

BED_FILE_EXT = ".bed.gz"  # BBClient cache layout: <cache>/<id[0]>/<id[1]>/<id>.bed.gz
BED_FILE_URL = "https://api.bedbase.org/v1/objects/bed.{id}.bed_file/access/http/bytes"
DOWNLOAD_TRIES = 3

READ_ONLY = "-c default_transaction_read_only=on"


app = typer.Typer(
    pretty_exceptions_short=False,
    pretty_exceptions_show_locals=False,
    add_completion=False,
    help="One-time bigBed backfill: list, run (build + upload), save.",
)


# --------------------------------------------------------------------------- #
# list: read the ids that have no bigBed (one database connection)
# --------------------------------------------------------------------------- #


@app.command("list", help="Write the ids of files that have no bigBed (reads the db).")
def list_command(
    bedbase_config: Path = typer.Option(
        ..., exists=True, help="Path to the bedbase config file"
    ),
    output: Path = typer.Option(..., help="File to write: id<TAB>digest<TAB>alias"),
    limit: Optional[int] = typer.Option(None, min=1, help="List at most this many"),
):
    engine = open_engine(bedbase_config, read_only=True)
    count = list_missing(engine, output, limit)
    print(f"Wrote {count:,} ids to {output}")


def open_engine(bedbase_config: str | Path, read_only: bool):
    """
    Build a SQLAlchemy engine straight from the config's ``database:`` block.

    Deliberately does *not* go through ``bbconf.BedBaseAgent``: constructing the
    agent runs ``create_all``/migrations at startup, which would fail under a
    read-only session or an INSERT-only login if any table were missing, and it
    also spins up a Qdrant client this job does not need. A plain engine touches
    only the tables this script queries.

    The pool is capped at a single connection (``pool_size=1, max_overflow=0``),
    so this engine can never open more than one connection — the whole point of
    the three-phase split. ``read_only`` sets the Postgres transaction default so
    ``list`` cannot write by accident; ``save`` passes ``False``.
    """
    from bbconf.bulk import limit_statements
    from sqlalchemy import create_engine
    from sqlalchemy.engine import URL

    db = _database_settings(Path(bedbase_config))
    url = URL.create(
        drivername=f"{db['dialect']}+{db['driver']}",
        username=db["user"],
        password=db["password"],
        host=db["host"],
        port=int(db["port"]),
        database=db["database"],
    )
    limit_statements()
    connect_args = {}
    if read_only:
        # Options given here hide PGOPTIONS, so they must include it
        connect_args["options"] = f"{os.environ['PGOPTIONS']} {READ_ONLY}"
    return create_engine(
        url, pool_size=1, max_overflow=0, pool_pre_ping=True, connect_args=connect_args
    )


def _database_settings(bedbase_config: Path) -> dict:
    """Read and env-expand the ``database:`` block of the bedbase config."""
    import yaml

    raw = yaml.safe_load(bedbase_config.read_text(encoding="utf-8")) or {}
    block = raw.get("database") or {}
    if not block.get("host") or not block.get("user"):
        raise ValueError(f"{bedbase_config} has no database.host/user")

    def expand(value, default=None):
        if value is None:
            return default
        return os.path.expandvars(value) if isinstance(value, str) else value

    return {
        "host": expand(block.get("host")),
        "port": expand(block.get("port"), 5432),
        "user": expand(block.get("user")),
        "password": expand(block.get("password"), ""),
        "database": expand(block.get("database"), "bedbase"),
        "dialect": expand(block.get("dialect"), "postgresql"),
        "driver": expand(block.get("driver"), "psycopg"),
    }


def list_missing(engine, output: Path, limit: int | None = None) -> int:
    """
    Write ``id<TAB>genome_digest<TAB>genome_alias`` for files that have no bigBed.

    A file lacks a bigBed when it has no ``files`` row named ``bigbed_file`` (the
    same test ``bbconf.get_missing_files`` uses). The genome digest and alias are
    written too, so ``run`` can build against the file's own reference genome
    without touching the database again. The digest/alias may be empty; ``run``
    skips a file it cannot resolve to chrom sizes.

    Returns the number of ids written.
    """
    from bbconf.db_utils import Bed, Files
    from sqlalchemy import select
    from sqlalchemy.orm import aliased

    bigbed = aliased(Files)
    subquery = select(bigbed).where(bigbed.name == BIGBED_NAME).subquery()
    query = (
        select(Bed.id, Bed.genome_digest, Bed.genome_alias)
        .outerjoin(subquery, Bed.id == subquery.c.bedfile_id)
        .where(subquery.c.bedfile_id.is_(None))
        .order_by(Bed.submission_date.desc(), Bed.id)
    )
    if limit:
        query = query.limit(limit)

    output.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    with engine.connect() as conn, open(output, "w", encoding="utf-8") as f:
        for bed_id, digest, alias in conn.execute(query):
            f.write(f"{bed_id}\t{digest or ''}\t{alias or ''}\n")
            written += 1
    return written


# --------------------------------------------------------------------------- #
# run: build the bigBed and upload it to S3, in parallel (no database)
# --------------------------------------------------------------------------- #


@app.command(
    "run",
    help="Build and upload the bigBed of each listed file. No database. "
    "Re-run with the same --out to continue where it stopped.",
)
def run_command(
    ids: Path = typer.Option(
        ..., exists=True, help="File from `list`: id<TAB>digest<TAB>alias"
    ),
    out: Path = typer.Option(..., help="Folder for results, failures and bigBeds"),
    bed_cache: Optional[Path] = typer.Option(
        None,
        exists=True,
        help="BBClient cache: <id[0]>/<id[1]>/<id>.bed.gz. Only read; a missing "
        "file is downloaded to --out and deleted after use",
    ),
    workers: int = typer.Option(1, min=1, help="Number of worker processes"),
    bedbase_config: Optional[Path] = typer.Option(
        None,
        exists=True,
        help="Read S3 settings from this config's s3: block (env vars expanded). "
        "If omitted, S3 settings come from the environment (see README).",
    ),
    keep_bigbed: bool = typer.Option(
        False, help="Keep each local .bigBed after upload (default: delete)"
    ),
):
    summary = run(ids, out, bed_cache, workers, s3_settings(bedbase_config), keep_bigbed)
    print(json.dumps(summary))


def run(
    ids: Path,
    out: Path,
    bed_cache: Path | None,
    workers: int,
    s3: dict,
    keep_bigbed: bool = False,
) -> dict:
    """
    Build and upload the bigBed of every listed file. Returns counts and timing.

    Every call writes its own ``results-<tag>.jsonl`` and ``failures-<tag>.jsonl``
    in ``out``, so re-running continues where it stopped: ids that already have a
    result line are skipped. (Run one process per ``out`` folder; concurrent
    processes would not partition the work.)
    """
    started = time.monotonic()
    listed = read_ids(ids)
    out.mkdir(parents=True, exist_ok=True)
    done = {row["id"] for row in read_jsonl(out.glob("results-*.jsonl"))}
    todo = [item for item in listed if item[0] not in done]
    _LOGGER.info(f"{len(listed):,} files listed, {len(todo):,} to build")

    counts = Counter()
    if todo:
        # Fail fast if S3 is unusable, before building anything we cannot upload.
        _require_s3_credentials(s3)

        # Warm the local seqcol cache once in the parent, so the workers only read
        # it from disk and never all download it at once. No database is involved.
        from bedboss.refgenome_validator.refgenie_chrom_sizes import get_chrom_sizes

        _LOGGER.info("Loading genome chrom sizes (local cache or one-time download)...")
        get_chrom_sizes()

        tag = _run_tag()
        downloads = out / f"downloads-{tag}"
        bigbeds = out / "bigbed_files"
        try:
            with (
                open(out / f"results-{tag}.jsonl", "a", encoding="utf-8") as results_file,
                open(out / f"failures-{tag}.jsonl", "a", encoding="utf-8") as failures_file,
            ):
                for row in _build_all(
                    todo, bed_cache, downloads, bigbeds, s3, keep_bigbed, workers
                ):
                    is_failure = "error" in row
                    f = failures_file if is_failure else results_file
                    f.write(json.dumps(row) + "\n")
                    f.flush()
                    counts["failed" if is_failure else "built"] += 1
                    if counts.total() % 500 == 0:
                        _LOGGER.info(f"{counts.total():,} of {len(todo):,} files done")
        finally:
            if downloads.exists():  # leftovers from workers that died mid-download
                for leftover in downloads.iterdir():
                    leftover.unlink()
                downloads.rmdir()

    return {
        "listed": len(listed),
        "already_done": len(listed) - len(todo),
        "built": counts["built"],
        "failed": counts["failed"],
        "seconds": round(time.monotonic() - started, 1),
    }


def _build_all(
    todo: list[tuple[str, str, str]],
    bed_cache: Path | None,
    downloads: Path,
    bigbeds: Path,
    s3: dict,
    keep_bigbed: bool,
    workers: int,
) -> Iterator[dict]:
    """Yield one result or failure per file. Survives the death of a worker."""
    queue = iter(todo)
    remaining = len(todo)
    while remaining:
        pending = {}
        finished = 0
        # Processes, not threads: building a bigBed holds Python's lock
        with ProcessPoolExecutor(
            workers,
            mp_context=multiprocessing.get_context("spawn"),
            initializer=_init_worker,
            initargs=(bed_cache, downloads, bigbeds, s3, keep_bigbed),
        ) as pool:
            try:
                while True:
                    while len(pending) < 2 * workers:
                        item = next(queue, None)
                        if item is None:
                            break
                        pending[pool.submit(_build_one, *item)] = item
                    if not pending:
                        break
                    ready, _ = wait(pending, return_when=FIRST_COMPLETED)
                    for future in ready:
                        row = future.result()
                        del pending[future]
                        finished += 1
                        remaining -= 1
                        yield row
            except BrokenProcessPool:
                _LOGGER.error(f"A worker died with {len(pending)} files in progress")
        for bed_id, digest, alias in pending.values():  # empty unless a worker died
            remaining -= 1
            yield _failure(bed_id, "a worker process died")
        if pending and not finished:
            raise RuntimeError("Workers die before they finish a single file")


_worker: dict = {}


def _init_worker(
    bed_cache: Path | None, downloads: Path, bigbeds: Path, s3: dict, keep_bigbed: bool
) -> None:
    import boto3

    client = boto3.client(
        "s3",
        endpoint_url=s3.get("endpoint_url") or None,
        aws_access_key_id=s3.get("aws_access_key_id") or None,
        aws_secret_access_key=s3.get("aws_secret_access_key") or None,
    )
    _worker.update(
        bed_cache=bed_cache,
        downloads=downloads,
        bigbeds=bigbeds,
        bucket=s3["bucket"],
        s3=client,
        keep_bigbed=keep_bigbed,
    )


def _build_one(bed_id: str, digest: str, alias: str) -> dict:
    """Build the bigBed for one file, upload it to S3, and describe the row to save."""
    from bedboss.bedmaker.bedmaker import make_bigbed
    from bedboss.const import CANONICAL_GENOME_DIGESTS
    from bedboss.exceptions import BedBossException

    started = time.monotonic()
    out_path = None
    try:
        # Prefer the file's own (predicted) digest; fall back to the canonical
        # digest of its alias. Either must resolve to chrom sizes in the seqcol
        # cache, else the file is skipped (logged as a failure, not built).
        candidates = [d for d in (digest, CANONICAL_GENOME_DIGESTS.get(alias)) if d]
        if not candidates:
            return _failure(bed_id, f"no reference genome (digest='', alias='{alias}')")

        bed_path, source = _bed_path(bed_id)
        folder = _worker["bigbeds"] / bed_id[0] / bed_id[1]
        folder.mkdir(parents=True, exist_ok=True)
        out_path = folder / f"{bed_id}.bigBed"

        built = None
        last_error = ""
        for candidate in candidates:
            try:
                make_bigbed(str(bed_path), str(out_path), candidate)
                built = candidate
                break
            except BedBossException as err:  # no chrom sizes for this digest, or build failed
                last_error = str(err)
        if built is None:
            return _failure(bed_id, f"could not build bigBed: {last_error}")

        s3_path = f"{S3_FILE_FOLDER}/{bed_id[0]}/{bed_id[1]}/{bed_id}.bigBed"
        size = out_path.stat().st_size
        _worker["s3"].upload_file(str(out_path), _worker["bucket"], s3_path)

        return {
            "id": bed_id,
            "name": BIGBED_NAME,
            "path": s3_path,
            "size": size,
            "digest": built,
            "source": source,
            "seconds": round(time.monotonic() - started, 4),
        }
    except KeyboardInterrupt:
        raise
    except BaseException as err:  # includes Rust panics from to_bigbed
        return _failure(bed_id, f"{type(err).__name__}: {err}")
    finally:
        if out_path is not None and out_path.exists() and not _worker["keep_bigbed"]:
            out_path.unlink()
        _cleanup_download(bed_id)


def _bed_path(bed_id: str) -> tuple[Path, str]:
    """Return the local BED path and 'cache' or 'download'; downloads if needed."""
    cached = _cached_path(_worker["bed_cache"], bed_id)
    if cached is not None and cached.is_file():
        return cached, "cache"
    path = _worker["downloads"] / f"{bed_id}{BED_FILE_EXT}"
    _download(bed_id, path)
    return path, "download"


def _cleanup_download(bed_id: str) -> None:
    path = _worker["downloads"] / f"{bed_id}{BED_FILE_EXT}"
    path.unlink(missing_ok=True)


def _cached_path(bed_cache: Path | None, bed_id: str) -> Path | None:
    if bed_cache is None:
        return None
    return bed_cache / bed_id[0] / bed_id[1] / f"{bed_id}{BED_FILE_EXT}"


def _download(bed_id: str, path: Path) -> None:
    """Download a BED file from BEDbase. Network and server errors are retried."""
    import requests

    path.parent.mkdir(parents=True, exist_ok=True)
    for attempt in range(1, DOWNLOAD_TRIES + 1):
        try:
            with requests.get(
                BED_FILE_URL.format(id=bed_id), stream=True, timeout=60
            ) as response:
                response.raise_for_status()
                with open(path, "wb") as f:
                    for chunk in response.iter_content(1024 * 1024):
                        f.write(chunk)
            return
        except requests.RequestException as err:
            status = getattr(err.response, "status_code", None)
            if attempt == DOWNLOAD_TRIES or (status is not None and status < 500):
                raise
            time.sleep(5 * attempt)


def _failure(bed_id: str, error: str) -> dict:
    return {
        "id": bed_id,
        "date": datetime.now(timezone.utc).date().isoformat(),
        "error": error[:500],
    }


def s3_settings(bedbase_config: Path | None) -> dict:
    """
    Resolve S3 endpoint, bucket and credentials for the workers — environment first.

    If a bedbase config is given, its ``s3:`` block fills in each S3 environment
    variable that is not already set (see :func:`apply_s3_env_from_config`), so an
    already-exported value always wins. Settings are then read back from the
    environment, which the spawned workers inherit. Never touches the database.
    """
    if bedbase_config is not None:
        apply_s3_env_from_config(bedbase_config)
    return {
        "endpoint_url": os.environ.get("BEDBASE_S3_ENDPOINT_URL")
        or os.environ.get("AWS_ENDPOINT_URL"),
        "bucket": os.environ.get("BEDBASE_S3_BUCKET", "bedbase"),
        "aws_access_key_id": os.environ.get("AWS_ACCESS_KEY_ID"),
        "aws_secret_access_key": os.environ.get("AWS_SECRET_ACCESS_KEY"),
    }


def apply_s3_env_from_config(bedbase_config: Path) -> None:
    """
    Set the S3 environment variables from the config's ``s3:`` block.

    Each variable is set only if it is not already present in the environment, so
    an exported value always takes precedence; ``$VAR`` placeholders in the config
    are expanded. The variables land in this process's environment, which the
    spawned workers inherit and boto3 reads from. Runs once, when ``run`` starts.
    """
    import yaml

    raw = yaml.safe_load(Path(bedbase_config).read_text(encoding="utf-8")) or {}
    block = raw.get("s3") or {}

    def expand(value):
        return os.path.expandvars(value) if isinstance(value, str) else value

    # bbconf accepts either spelling of the key names
    mapping = {
        "AWS_ACCESS_KEY_ID": block.get("aws_access_key_id") or block.get("aws_access_key"),
        "AWS_SECRET_ACCESS_KEY": block.get("aws_secret_access_key")
        or block.get("aws_secret"),
        "BEDBASE_S3_ENDPOINT_URL": block.get("endpoint_url"),
        "BEDBASE_S3_BUCKET": block.get("bucket"),
    }
    for var, raw_value in mapping.items():
        value = expand(raw_value)
        if value and not os.environ.get(var):
            os.environ[var] = str(value)


def _require_s3_credentials(s3: dict) -> None:
    """
    Stop before building anything if no S3 credentials can be found.

    Uses boto3's own credential resolution (explicit keys, then env, shared
    config, or an instance role), so this passes whenever an upload could — and
    fails fast with a clear message when it could not, instead of building
    hundreds of bigBeds that then fail to upload. No network call.
    """
    import boto3

    creds = boto3.Session(
        aws_access_key_id=s3.get("aws_access_key_id") or None,
        aws_secret_access_key=s3.get("aws_secret_access_key") or None,
    ).get_credentials()
    if creds is None:
        raise RuntimeError(
            "No S3 credentials found. Export AWS_ACCESS_KEY_ID / "
            "AWS_SECRET_ACCESS_KEY, or pass --bedbase-config so they are read "
            "from its s3: block."
        )
    _LOGGER.info(
        f"S3 target: bucket={s3['bucket']!r}, "
        f"endpoint={s3.get('endpoint_url') or 'default AWS'}"
    )


# --------------------------------------------------------------------------- #
# save: insert the files rows, in gentle batches (one database connection)
# --------------------------------------------------------------------------- #


@app.command(
    "save",
    help="Insert the bigBed rows built by `run` into the files table. Idempotent; "
    "touches no flags, classification or statistics.",
)
def save_command(
    bedbase_config: Path = typer.Option(
        ..., exists=True, help="Path to the bedbase config file"
    ),
    results: Path = typer.Option(..., exists=True, help="The --out folder of `run`"),
    dry_run: bool = typer.Option(False, help="Only show what would be inserted"),
):
    if not dry_run:
        refuse_if_locked()
    engine = open_engine(bedbase_config, read_only=dry_run)
    counts = save(engine, results, dry_run)
    for group, count in counts.items():
        print(f"{group}: {count:,}")


def refuse_if_locked() -> None:
    """Stop if the shell asks for read-only database sessions (save must write)."""
    if "default_transaction_read_only=on" in os.environ.get("PGOPTIONS", ""):
        raise RuntimeError("PGOPTIONS says read-only. Unset it to save.")


def save(engine, results: Path, dry_run: bool = False) -> Counter:
    """
    Insert one ``files`` row (``name='bigbed_file'``) per result built by ``run``.

    The engine's pool is capped at one connection, so only one is ever live:
    each batch first opens a connection to see which ids already have a bigBed
    row, closes it, then opens one write transaction for the rest. Inserts use
    ``ON CONFLICT DO NOTHING`` as a backstop, so re-running changes nothing. No
    other column or table is touched — in particular ``processed`` and
    ``indexed`` are left exactly as they were.
    """
    from bbconf.bulk import gentle_batches
    from bbconf.db_utils import Files
    from sqlalchemy import select
    from sqlalchemy.dialects.postgresql import insert as pg_insert

    table = Files.__table__
    rows = {row["id"]: row for row in read_jsonl(results.glob("results-*.jsonl"))}
    order = sorted(rows)
    counts = Counter({"results": len(order)})

    for ids in gentle_batches(order):
        with engine.connect() as conn:
            existing = set(
                conn.scalars(
                    select(table.c.bedfile_id).where(
                        table.c.name == BIGBED_NAME, table.c.bedfile_id.in_(ids)
                    )
                )
            )
        fresh = [i for i in ids if i not in existing]
        counts["already present"] += len(existing)
        if dry_run or not fresh:
            continue
        values = [
            {
                "name": BIGBED_NAME,
                "type": "file",
                "path": rows[i]["path"],
                "size": rows[i]["size"],
                "bedfile_id": i,
            }
            for i in fresh
        ]
        # One multi-row VALUES insert (not executemany). SQLAlchemy closes the cursor
        # of an insert at once, and rowcount is then -1 unless it is asked to keep it.
        statement = (
            pg_insert(table)
            .values(values)
            .on_conflict_do_nothing(index_elements=["name", "bedfile_id"])
            .execution_options(preserve_rowcount=True)
        )
        with engine.begin() as conn:
            inserted = conn.execute(statement).rowcount
        counts["(inserted)"] += inserted
    return counts


# --------------------------------------------------------------------------- #
# Small shared helpers (mirrors bedboss/scripts/fill_stats.py)
# --------------------------------------------------------------------------- #


def read_ids(path: Path) -> list[tuple[str, str, str]]:
    """Read ``id<TAB>digest<TAB>alias`` lines. Order is kept, repeats dropped."""
    seen: set[str] = set()
    items: list[tuple[str, str, str]] = []
    with open(path, encoding="utf-8") as f:
        for number, line in enumerate(f, 1):
            if not line.strip():
                continue
            fields = line.rstrip("\n").split("\t")
            while len(fields) < 3:
                fields.append("")
            bed_id = fields[0]
            if not bed_id or bed_id in seen:
                continue
            seen.add(bed_id)
            items.append((bed_id, fields[1], fields[2]))
    return items


def read_jsonl(paths: Iterable[Path]) -> Iterator[dict]:
    """Read JSONL files. A last line cut off by a crash is ignored."""
    for path in sorted(paths):
        with open(path, encoding="utf-8") as f:
            for number, line in enumerate(f, 1):
                if not line.endswith("\n"):
                    _LOGGER.warning(f"{path}: ignored the unfinished line {number}")
                    break
                yield json.loads(line)


def _run_tag() -> str:
    parts = [
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S"),
        socket.gethostname().split(".")[0],
        str(os.getpid()),
    ]
    parts += [
        os.environ[name]
        for name in ("SLURM_JOB_ID", "SLURM_ARRAY_TASK_ID")
        if name in os.environ
    ]
    return "-".join(parts)


if __name__ == "__main__":
    app()
