"""
Bulk snapshot of the bedbase catalog, plus its ``bedboss snapshot`` CLI sub-app.

A snapshot is six Parquet files, one gzipped TSV file and a JSON manifest:

- ``metadata``, ``bedsets``, ``bedset_membership``, ``stats`` and ``genomes``
  come from Postgres and share one database snapshot. ``stats`` also lists the
  reference genomes that each BED file fits, by tier, best fit first;
  ``genomes`` maps the names in those lists to genome digests.
- ``embeddings`` (region2vec) comes from Qdrant. It is read just after the
  Postgres snapshot closes, then limited to the ids that run's metadata file
  marks ``file_indexed``.
- ``metadata_tsv`` is the finished ``metadata`` file, written again as text.

Two-phase flow with a clean bedboss/bbconf boundary:

- **Phase 1 (bedboss, always runs).** Connect to the database *through bbconf*
  (``BedBaseAgent(...).config.db_engine.engine``) and do all the querying,
  streaming, and Parquet/manifest processing here. Whole tables of interest are
  selected and joined (``bed`` LEFT JOIN ``bed_metadata``, plus ``bedsets``,
  ``bedfile_bedset_relation`` and ``bed_stats``); the export column set and the
  Parquet schema are derived from the bbconf ORM models' columns, so they cannot
  drift. Rows are streamed to zstd Parquet through server-side cursors and never
  fully materialized in memory. ``genome_ref_stats`` (~40 rows per BED file) is
  read in the same way and grouped into tier lists here, not in Postgres. Each
  scan is gated against a pre-scan ``count`` taken in the same
  ``REPEATABLE READ`` snapshot. The embeddings are then scrolled out of Qdrant
  and gated against the metadata file's ``file_indexed`` column.

- **Phase 2 (bbconf, only with ``publish=True``).** After phase 1 succeeds, the
  built artifacts are handed to ``agent.snapshot.add(...)`` as
  ``BedSnapshotArtifact`` models — a single bbconf call that uploads every file
  to S3 (under the fixed ``snapshot/`` prefix) *and* records it in the
  ``bed_snapshots`` table. bedboss never touches boto3 or the ORM directly.
  The same files are then uploaded to ``snapshot/latest/``, under names without
  a date that never change. Those copies are not in ``bed_snapshots``.

Heavy imports (pyarrow, sqlalchemy, the bbconf agent) are deferred into the
functions that need them so importing this module for its CLI app stays cheap.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import logging
import time
from pathlib import Path

import typer

from bedboss.const import PKG_NAME

_LOGGER = logging.getLogger(PKG_NAME)

# Bump when the exported column set or types change in a breaking way. Adding a
# new file does not change it.
SCHEMA_VERSION = 1

# Rows fetched per server-side cursor round trip / written per Parquet batch.
DEFAULT_BATCH_SIZE = 20_000

# genome_ref_stats has ~40 rows per BED file (~25 million in all), so it is
# fetched in bigger batches, to make fewer round trips.
GENOME_FIT_BATCH_SIZE = 200_000

# One list column per tier in the stats file. Tier 4 (poor fit) is not exported.
TIER_COLUMNS = ("tier1_genomes", "tier2_genomes", "tier3_genomes")

# Same address bbconf uses (BedAgentBedSet.get_bedset_pep). It does not go
# through the API, so a download costs the database nothing.
BED_URL = "https://data2.bedbase.org/files/{0}/{1}/{id}.bed.gz"

# The newest files, under names that never change (see latest_name).
LATEST_PREFIX = "snapshot/latest"


# --------------------------------------------------------------------------- #
# CLI sub-app: ``bedboss snapshot ...`` (registered in bedboss/cli.py).
# --------------------------------------------------------------------------- #

snapshot_app = typer.Typer(
    pretty_exceptions_short=False,
    pretty_exceptions_show_locals=False,
    help="Create and manage bulk snapshots of the bedbase catalog.",
)


@snapshot_app.command(
    "new",
    help="Build a new bulk snapshot: six Parquet files (metadata, bedsets, "
    "bedset_membership, stats, genomes, embeddings), the metadata again as "
    "gzipped TSV, and a manifest. Optionally publish it to S3 and the database, "
    "with a copy under snapshot/latest/, where the file names never change. "
    "Embeddings are read from Qdrant, just after the Postgres snapshot that the "
    "other files share.",
)
def snapshot_new(
    bedbase_config: str = typer.Option(
        ...,
        help="Path to the bedbase config file",
        exists=True,
        file_okay=True,
        readable=True,
    ),
    outfolder: str = typer.Option(
        "exports", help="Local directory for the built artifacts"
    ),
    batch_size: int = typer.Option(
        DEFAULT_BATCH_SIZE,
        help="Rows per server-side fetch / Parquet write batch "
        "(the genome fit scan and embeddings use their own)",
    ),
    fail_threshold: float = typer.Option(
        0.01, help="Abort without publishing if this fraction of rows is missing"
    ),
    publish: bool = typer.Option(
        False, help="Upload artifacts to S3 and record rows in bed_snapshots"
    ),
):
    run_snapshot(
        bedbase_config=bedbase_config,
        output_dir=outfolder,
        batch_size=batch_size,
        fail_threshold=fail_threshold,
        publish=publish,
    )


@snapshot_app.command("list", help="List bulk metadata snapshots, newest first.")
def snapshot_list(
    config: str = typer.Option(..., help="Path to the bedbase config file"),
    file_type: str = typer.Option(None, help="Filter by file type"),
    limit: int = typer.Option(100, help="Maximum number of rows to return"),
    offset: int = typer.Option(0, help="Number of rows to skip"),
):
    from bbconf import BedBaseAgent

    bbagent = BedBaseAgent(config, init_ml=False)
    result = bbagent.snapshot.list(file_type=file_type, limit=limit, offset=offset)
    print(f"Total snapshots: {result.count}")
    for row in result.results:
        print(
            f"{row.creation_date}  {row.file_type:18}  "
            f"rows={row.record_count}  cksum={(row.checksum or '')[:12]}  "
            f"{row.file_path}"
        )


@snapshot_app.command("delete", help="Delete a snapshot index row by id.")
def snapshot_delete(
    id: int = typer.Option(..., help="Snapshot row id"),
    config: str = typer.Option(..., help="Path to the bedbase config file"),
    remove_s3: bool = typer.Option(
        True, help="Also delete the underlying S3 object"
    ),
):
    from bbconf import BedBaseAgent

    bbagent = BedBaseAgent(config, init_ml=False)
    bbagent.snapshot.delete(id, remove_s3=remove_s3)
    print(f"Snapshot {id} deleted from the bedbase database")


@snapshot_app.command(
    "delete-by-checksum", help="Delete snapshot index row(s) by checksum."
)
def snapshot_delete_by_checksum(
    checksum: str = typer.Option(..., help="SHA256 checksum of the snapshot file"),
    config: str = typer.Option(..., help="Path to the bedbase config file"),
    remove_s3: bool = typer.Option(
        True, help="Also delete the underlying S3 object(s)"
    ),
):
    from bbconf import BedBaseAgent

    bbagent = BedBaseAgent(config, init_ml=False)
    bbagent.snapshot.delete_by_checksum(checksum, remove_s3=remove_s3)
    print(f"Snapshot(s) with checksum {checksum} deleted from the bedbase database")


# --------------------------------------------------------------------------- #
# Column plans derived from the bbconf ORM models (no hand-listed columns).
# --------------------------------------------------------------------------- #


class ColumnPlan:
    """
    An ordered set of SQLAlchemy columns plus the matching Parquet schema.

    Built from whole ORM tables so the SELECT projection and the Parquet schema
    are derived from one source and stay tied to the bbconf models.
    """

    def __init__(self, columns: list, from_clause=None):
        import pyarrow as pa

        self.columns = columns
        self.from_clause = from_clause
        self.names = [c.name for c in columns]
        self._pa_types = [_pa_type(c) for c in columns]
        # Indices of JSON columns, whose values are serialized to a string.
        self.json_idx = {i for i, c in enumerate(columns) if _is_json(c)}
        self.schema = pa.schema(list(zip(self.names, self._pa_types)))

    def select(self):
        """A ``SELECT`` of exactly these columns (over the joined FROM, if any)."""
        from sqlalchemy import select

        stmt = select(*self.columns)
        if self.from_clause is not None:
            stmt = stmt.select_from(self.from_clause)
        return stmt

    def count_from(self):
        """The table these columns' first entry belongs to, for ``count(*)``."""
        return self.columns[0].table


def _is_json(column) -> bool:
    """True for JSON/JSONB columns.

    Checked by type class, not ``python_type``: SQLAlchemy 2.1 reports
    ``object`` instead of ``dict`` for JSON, which silently skipped
    serialization and crashed pyarrow on the first dict value.
    """
    from sqlalchemy.types import JSON

    return isinstance(column.type, JSON)


def _python_type(column):
    try:
        return column.type.python_type
    except (NotImplementedError, AttributeError):
        return str


def _pa_type(column):
    """Map a SQLAlchemy column's Python type onto a pyarrow type."""
    import pyarrow as pa

    if _is_json(column):
        # JSON/JSONB -> serialized string.
        return pa.string()
    pytype = _python_type(column)
    if pytype is bool:
        return pa.bool_()
    if pytype is int:
        return pa.int64()
    if pytype is float:
        return pa.float64()
    if pytype is datetime.datetime:
        return pa.timestamp("us", tz="UTC")
    if pytype is list:
        return pa.list_(pa.string())
    return pa.string()


def metadata_plan() -> ColumnPlan:
    """``bed`` LEFT JOIN ``bed_metadata`` — all columns of both tables.

    The duplicate join key ``bed_metadata.id`` (equal to ``bed.id``) is dropped.
    """
    from bbconf.db_utils import Bed, BedMetadata

    bed_cols = list(Bed.__table__.columns)
    meta_cols = [c for c in BedMetadata.__table__.columns if c.name != "id"]
    from_clause = Bed.__table__.outerjoin(
        BedMetadata.__table__, Bed.__table__.c.id == BedMetadata.__table__.c.id
    )
    return ColumnPlan(bed_cols + meta_cols, from_clause=from_clause)


def bedsets_plan() -> ColumnPlan:
    from bbconf.db_utils import BedSets

    return ColumnPlan(list(BedSets.__table__.columns))


def membership_plan() -> ColumnPlan:
    from bbconf.db_utils import BedFileBedSetRelation

    return ColumnPlan(list(BedFileBedSetRelation.__table__.columns))


def stats_plan() -> ColumnPlan:
    """Every scalar column of ``bed_stats``.

    ``distributions`` (JSON) is left out: it is large, and selecting it would
    make Postgres read its out-of-row storage.
    """
    from bbconf.db_utils import BedStats

    return ColumnPlan([c for c in BedStats.__table__.columns if not _is_json(c)])


def tier_scan_plan() -> ColumnPlan:
    """The columns of ``genome_ref_stats`` that ``TierLists`` needs, unjoined."""
    from bbconf.db_utils import GenomeRefStats

    fit = GenomeRefStats.__table__.c
    return ColumnPlan(
        [
            fit.bed_id,
            fit.genome_digest,
            fit.tier_ranking,
            fit.xs,
            fit.oobr,
            fit.sequence_fit,
        ]
    )


# --------------------------------------------------------------------------- #
# Pure helpers (no DB, no network).
# --------------------------------------------------------------------------- #


def _coerce_row(row, json_idx: set) -> tuple:
    """Turn a result row into a value tuple, serializing JSON columns."""
    values = list(row)
    for i in json_idx:
        if values[i] is not None:
            values[i] = json.dumps(values[i])
    return tuple(values)


def rows_to_table(rows, schema):
    """Convert a batch of row tuples (in schema column order) to a pyarrow Table."""
    import pyarrow as pa

    if rows:
        columns = list(zip(*rows))
    else:
        columns = [[] for _ in range(len(schema))]
    arrays = [
        pa.array(list(col), type=schema.field(i).type)
        for i, col in enumerate(columns)
    ]
    return pa.table(arrays, schema=schema)


def check_completeness(rows_written: int, expected_count: int, threshold: float):
    """
    Refuse to publish a partial artifact.

    Raises if the fraction of rows missing versus the pre-scan ``count`` exceeds
    ``threshold``. Extra rows (concurrent ingest) never trip it.
    """
    if expected_count <= 0:
        return
    shortfall = (expected_count - rows_written) / expected_count
    if shortfall > threshold:
        raise RuntimeError(
            f"Wrote {rows_written} rows but expected ~{expected_count} "
            f"(short by {shortfall:.2%} > {threshold:.2%}). "
            f"Refusing to publish a partial artifact."
        )


def sha256_file(path, chunk: int = 1 << 20) -> str:
    """Streaming SHA256 of a file."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def file_entry(path) -> dict:
    """Manifest entry describing a written file: name, bytes, sha256."""
    path = Path(path)
    return {
        "name": path.name,
        "bytes": path.stat().st_size,
        "sha256": sha256_file(path),
    }


def file_record(path, file_type: str, record_count: int | None) -> dict:
    """The record of a written file that the manifest and publishing use."""
    entry = file_entry(path)
    return {
        "path": str(path),
        "name": entry["name"],
        "file_type": file_type,
        "record_count": record_count,
        "file_size": entry["bytes"],
        "checksum": entry["sha256"],
    }


def write_parquet_batches(
    path, schema, batch_iter, use_dictionary: bool = True
) -> int:
    """
    Stream batches (lists of row tuples) into a zstd Parquet file.

    Returns the number of rows actually written (the value the manifest and the
    integrity gate must use).
    """
    import pyarrow.parquet as pq

    rows_written = 0
    writer = pq.ParquetWriter(
        str(path), schema, compression="zstd", use_dictionary=use_dictionary
    )
    try:
        for batch in batch_iter:
            if not batch:
                continue
            writer.write_table(rows_to_table(batch, schema))
            rows_written += len(batch)
    finally:
        writer.close()
    return rows_written


def bed_url(bed_id: str) -> str:
    """The download address of a BED file."""
    return BED_URL.format(bed_id[0], bed_id[1], id=bed_id)


def add_bed_url(batches):
    """Append the download address to batches of metadata rows, whose first column is id."""
    for batch in batches:
        yield [row + (bed_url(row[0]),) for row in batch]


def _tsv_column(col):
    """Lists become comma-joined text. Tabs, line breaks and double quotes are
    replaced, so a value can never shift a column."""
    import pyarrow as pa
    import pyarrow.compute as pc

    if pa.types.is_list(col.type):
        col = pc.binary_join(col, ",")
    if pa.types.is_string(col.type):
        col = pc.replace_substring_regex(col, r"[\t\r\n]+", " ")
        col = pc.replace_substring(col, '"', "'")
    return col


def write_metadata_tsv(parquet_path, tsv_path) -> int:
    """Write the metadata Parquet file again as gzipped TSV. Reads no database.

    Returns the number of rows written.
    """
    import gzip

    import pyarrow as pa
    import pyarrow.csv as pcsv
    import pyarrow.parquet as pq

    source = pq.ParquetFile(parquet_path)
    # pyarrow would quote the header, so write that line by hand
    options = pcsv.WriteOptions(
        include_header=False, delimiter="\t", quoting_style="none"
    )
    rows = 0
    with gzip.open(tsv_path, "wb", compresslevel=6) as out:
        out.write(("\t".join(source.schema_arrow.names) + "\n").encode())
        for batch in source.iter_batches(batch_size=DEFAULT_BATCH_SIZE):
            columns = [_tsv_column(c) for c in batch.columns]
            pcsv.write_csv(pa.table(columns, names=batch.schema.names), out, options)
            rows += batch.num_rows
    return rows


def latest_name(name: str, date_str: str) -> str:
    """The file name without its date: the fixed name under snapshot/latest/."""
    return name.replace(f"_{date_str}", "")


# --------------------------------------------------------------------------- #
# Database streaming (server-side cursors; sequential, unordered scans).
# --------------------------------------------------------------------------- #


def stream_plan(conn, plan: ColumnPlan, batch: int):
    """Yield lists of coerced row tuples from a streamed, unordered scan."""
    from bbconf.bulk import wait_until_calm

    result = conn.execute(plan.select().execution_options(yield_per=batch))
    for partition in result.partitions():
        wait_until_calm()
        yield [_coerce_row(row, plan.json_idx) for row in partition]


def count_rows(conn, plan: ColumnPlan) -> int:
    from sqlalchemy import func, select

    return conn.execute(
        select(func.count()).select_from(plan.count_from())
    ).scalar_one()


def log_scan_cost(conn, file_type: str, plan: ColumnPlan) -> None:
    """Log the scanned table's heap size and the query plan (nothing is run)."""
    from sqlalchemy import func, select

    table = plan.count_from()
    size = conn.execute(select(func.pg_relation_size(table.name))).scalar_one()
    sql = str(plan.select().compile(dialect=conn.dialect))
    explain = conn.exec_driver_sql(f"EXPLAIN DECLARE c CURSOR FOR {sql}")
    _LOGGER.info(
        f"{file_type}: {table.name} heap is {size / 1e6:.1f} MB; plan:\n"
        + "\n".join(f"  {line}" for line in explain.scalars())
    )


class TierLists:
    """
    The reference genomes that each BED file fits, by tier, best fit first.

    ``genome_ref_stats`` has ~25 million rows, and a file's rows can be anywhere
    in the scan. So rows are kept as numpy columns (31 bytes each, not Python
    tuples) and sorted once at the end.

    The order is the one ``refgenome_validator`` ranks genomes by: ``xs``,
    ``oobr``, ``sequence_fit``, all descending, null as 0. Ties go by name.
    """

    def __init__(self, genomes: list[tuple[str, str]]):
        """``genomes`` is ``(name, digest)`` pairs sorted by name."""
        self._pairs = genomes
        self.names = [name for name, _ in genomes]
        self._genome_code = {digest: i for i, (_, digest) in enumerate(genomes)}
        self._bed_code: dict[str, int] = {}
        self._batches: list[tuple] = []

    def add(self, rows: list) -> None:
        """Add a batch of rows, with the columns of ``tier_scan_plan``."""
        import numpy as np

        bed_ids, digests, tiers, *scores = zip(*rows)
        codes = self._bed_code
        bed = np.array([codes.setdefault(b, len(codes)) for b in bed_ids], np.int32)
        genome = np.array([self._genome_code[d] for d in digests], np.int16)
        tier = np.array(tiers, np.int8)
        if tier.min() < 1 or tier.max() > 4:
            raise RuntimeError("genome_ref_stats has a tier_ranking outside 1 to 4.")
        # None becomes nan, then 0
        scores = [np.nan_to_num(np.array(s, np.float64)) for s in scores]
        self._batches.append((bed, genome, tier, *scores))

    def finish(self) -> None:
        """Sort the rows. Call once, after the last ``add``."""
        import numpy as np

        self._listed = np.zeros(len(self._bed_code), bool)
        self.used_genomes: list[tuple[str, str]] = []
        if not self._batches:
            return
        columns = list(zip(*self._batches))
        self._batches = []
        # concatenate and free one column at a time
        bed, genome, tier, xs, oobr, sequence_fit = (
            np.concatenate(columns.pop(0)) for _ in range(6)
        )
        self.used_genomes = [self._pairs[g] for g in np.unique(genome).tolist()]
        for score in (xs, oobr, sequence_fit):
            np.negative(score, out=score)  # descending
        # one group for each file and tier
        group = bed * 8 + tier
        del bed, tier
        # the last key is the first to sort by; genome codes are in name order
        order = np.lexsort((genome, sequence_fit, oobr, xs, group))
        del xs, oobr, sequence_fit
        self._genomes = genome[order]
        group = group[order]
        del order
        # rows of (file, tier) are _bounds[file, tier] to _bounds[file, tier + 1]
        n_beds = len(self._bed_code)
        starts = np.arange(n_beds * 8, dtype=group.dtype)
        self._bounds = np.searchsorted(group, starts).reshape(n_beds, 8)

    def lists(self, bed_id: str) -> tuple:
        """Genome names for tiers 1, 2 and 3.

        A tier with no genome is an empty list. All three are None if the file
        has no rows at all, which means it was not compared, or fits no genome.
        """
        code = self._bed_code.get(bed_id)
        if code is None:
            return (None, None, None)
        self._listed[code] = True
        bounds = self._bounds[code].tolist()
        return tuple(
            [
                self.names[g]
                for g in self._genomes[bounds[tier] : bounds[tier + 1]].tolist()
            ]
            for tier in (1, 2, 3)
        )

    def check_all_listed(self, threshold: float) -> None:
        """Raise if too many files with rows were never asked for."""
        total = len(self._listed)
        missing = total - int(self._listed.sum())
        _LOGGER.info(
            f"  {missing} of {total} files with genome fit rows have no bed_stats "
            f"row, so their genome fit is not exported"
        )
        if total and missing / total > threshold:
            raise RuntimeError(
                f"{missing} of {total} files with genome fit rows have no bed_stats "
                f"row (more than {threshold:.2%}). Refusing to publish."
            )


def check_genomes(rows: list) -> list[tuple[str, str]]:
    """``(name, digest)`` pairs sorted by name; raise if a name can't identify one."""
    if any(not name for name, _ in rows):
        raise RuntimeError("reference_genomes has a genome with no alias.")
    names = [name for name, _ in rows]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        raise RuntimeError(f"reference_genomes repeats these aliases: {repeated}")
    return sorted((name, digest) for name, digest in rows)


def read_tier_lists(conn, genomes: list, fail_threshold: float) -> TierLists:
    """Scan ``genome_ref_stats`` once, unordered, and group it here."""
    plan = tier_scan_plan()
    log_scan_cost(conn, "genome fit", plan)

    start = time.monotonic()
    expected = count_rows(conn, plan)
    counted = time.monotonic()
    _LOGGER.info(
        f"Reading genome fit: ~{expected} rows (count took {counted - start:.1f} s)"
    )
    tiers = TierLists(genomes)
    rows_read = 0
    for batch in stream_plan(conn, plan, GENOME_FIT_BATCH_SIZE):
        tiers.add(batch)
        rows_read += len(batch)
    scanned = time.monotonic()
    check_completeness(rows_read, expected, fail_threshold)
    tiers.finish()
    _LOGGER.info(
        f"  read {rows_read} rows in {scanned - counted:.1f} s, "
        f"sorted in {time.monotonic() - scanned:.1f} s"
    )
    return tiers


def stats_schema(plan: ColumnPlan):
    """The ``bed_stats`` columns plus the tier list columns."""
    import pyarrow as pa

    schema = plan.schema
    for name in TIER_COLUMNS:
        schema = schema.append(pa.field(name, pa.list_(pa.string())))
    return schema


def add_tier_lists(batches, tiers: TierLists):
    """Append the tier lists to batches of stats rows, whose first column is id."""
    for batch in batches:
        yield [row + tiers.lists(row[0]) for row in batch]


def build_exports(
    conn,
    out_dir: Path,
    date_str: str,
    batch_size: int,
    fail_threshold: float,
) -> list[dict]:
    """
    Write the five Parquet files that come from Postgres, gating each scan
    against its pre-scan count. The sixth file, embeddings, comes from Qdrant,
    outside this snapshot: see ``build_embeddings``.

    Returns a list of per-file records: path, name, file_type, record_count,
    file_size, checksum. All reads happen in the caller's REPEATABLE READ
    transaction.
    """
    import pyarrow as pa
    from bbconf.db_utils import ReferenceGenome
    from sqlalchemy import select

    genomes = check_genomes(
        conn.execute(select(ReferenceGenome.alias, ReferenceGenome.digest)).all()
    )
    # Each is one unordered scan. Never add ORDER BY or GROUP BY, and never join
    # bed_stats or genome_ref_stats to bed: ORDER BY hung this export in August
    # 2026.
    exports = [
        ("metadata", metadata_plan()),
        ("bedsets", bedsets_plan()),
        ("bedset_membership", membership_plan()),
        ("stats", stats_plan()),
    ]

    records = []
    for file_type, plan in exports:
        schema = plan.schema
        tiers = None
        if file_type == "stats":
            tiers = read_tier_lists(conn, genomes, fail_threshold)
            used_genomes = tiers.used_genomes
            schema = stats_schema(plan)
        elif file_type == "metadata":
            schema = schema.append(pa.field("bed_url", pa.string()))

        log_scan_cost(conn, file_type, plan)

        start = time.monotonic()
        expected = count_rows(conn, plan)
        counted = time.monotonic()
        fname = f"bedbase_{file_type}_{date_str}.parquet"
        path = out_dir / fname
        _LOGGER.info(
            f"Exporting {file_type}: ~{expected} rows -> {fname} "
            f"(count took {counted - start:.1f} s)"
        )

        batches = stream_plan(conn, plan, batch_size)
        if tiers is not None:
            batches = add_tier_lists(batches, tiers)
        elif file_type == "metadata":
            batches = add_bed_url(batches)
        rows_written = write_parquet_batches(path, schema, batches)
        scan_time = time.monotonic() - counted
        check_completeness(rows_written, expected, fail_threshold)
        if tiers is not None:
            tiers.check_all_listed(fail_threshold)

        record = file_record(path, file_type, rows_written)
        records.append(record)
        _LOGGER.info(
            f"  wrote {rows_written} rows in {scan_time:.1f} s, "
            f"{record['file_size'] / 1e6:.1f} MB, sha256={record['checksum'][:12]}…"
        )

    # Only genomes with a fit row: reference_genomes has hundreds that no file was
    # compared with, many with just a digest as their name.
    path = out_dir / f"bedbase_genomes_{date_str}.parquet"
    schema = pa.schema([("genome", pa.string()), ("digest", pa.string())])
    rows_written = write_parquet_batches(path, schema, [used_genomes])
    records.append(file_record(path, "genomes", rows_written))
    _LOGGER.info(
        f"Exported genomes: {rows_written} of {len(genomes)} have fit rows -> {path.name}"
    )
    return records


# --------------------------------------------------------------------------- #
# Region2vec embeddings (Qdrant, outside the Postgres snapshot).
# --------------------------------------------------------------------------- #


def check_qdrant(agent) -> int:
    """Fail early if the embeddings collection can't be read; return its dimension."""
    client = agent.config.qdrant_client
    if client is None:
        raise RuntimeError(
            "bbconf could not create a Qdrant client, so embeddings cannot be "
            "exported. Check the qdrant host and API key in the bedbase config."
        )
    info = client.get_collection(agent.config.config.qdrant.file_collection)
    return info.config.params.vectors.size


def scroll_embeddings(client, collection: str, page_size: int = 2000):
    """Yield one list of ``(id, vector)`` per page; ids have no dashes."""
    attempts = 3
    offset = None
    while True:
        for attempt in range(1, attempts + 1):
            try:
                points, next_offset = client.scroll(
                    collection_name=collection,
                    limit=page_size,
                    offset=offset,
                    with_payload=False,
                    with_vectors=True,
                )
                break
            except Exception as err:
                if attempt == attempts:
                    raise
                _LOGGER.warning(
                    f"Qdrant scroll failed at offset {offset} "
                    f"(attempt {attempt} of {attempts}): {err}"
                )
                time.sleep(5 * attempt)
        yield [(str(point.id).replace("-", ""), point.vector) for point in points]
        if next_offset is None:
            return
        offset = next_offset


def build_embeddings(
    client,
    collection: str,
    model: str,
    dimension: int,
    metadata_path,
    out_dir: Path,
    date_str: str,
    fail_threshold: float,
) -> dict:
    """
    Write the embeddings Parquet file: one row per BED file with an embedding.

    Only ids that this run's metadata file marks ``file_indexed`` are written.
    Qdrant also holds leftover vectors of other files: some are from genomes the
    model was not trained on, and some are all zeros.

    Returns the same per-file record as ``build_exports``, plus ``extra``, which
    goes into the manifest entry.
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    metadata = pq.read_table(metadata_path, columns=["id", "file_indexed"])
    known_ids = set(metadata["id"].to_pylist())
    indexed_ids = set(metadata.filter(pc.field("file_indexed"))["id"].to_pylist())
    if not indexed_ids:
        # check_completeness passes when it expects zero rows
        raise RuntimeError("No BED file in the metadata export has file_indexed=true.")

    schema = pa.schema(
        [("id", pa.string()), ("embedding", pa.list_(pa.float32()))],
        metadata={"model": model, "dimension": str(dimension)},
    )
    path = Path(out_dir) / f"bedbase_embeddings_{date_str}.parquet"
    written_ids: set[str] = set()
    dropped = 0

    def indexed_batches():
        nonlocal dropped
        for page in scroll_embeddings(client, collection):
            batch = []
            for bed_id, vector in page:
                if bed_id not in indexed_ids:
                    dropped += 1
                    continue
                if bed_id in written_ids:
                    raise RuntimeError(f"Qdrant returned {bed_id} more than once.")
                if len(vector) != dimension:
                    raise RuntimeError(
                        f"The embedding of {bed_id} has {len(vector)} numbers, "
                        f"expected {dimension}."
                    )
                written_ids.add(bed_id)
                batch.append((bed_id, vector))
            yield batch

    _LOGGER.info(
        f"Exporting embeddings: ~{len(indexed_ids)} rows from Qdrant collection "
        f"'{collection}' -> {path.name}"
    )
    start = time.monotonic()
    # Dictionary encoding makes float vectors larger, not smaller.
    rows_written = write_parquet_batches(
        path, schema, indexed_batches(), use_dictionary=False
    )
    scroll_time = time.monotonic() - start
    _LOGGER.info(f"  dropped {dropped} points not marked file_indexed")
    check_completeness(rows_written, len(indexed_ids), fail_threshold)

    record = file_record(path, "embeddings", rows_written)
    record["extra"] = {
        "model": model,
        "dimension": dimension,
        "files_without_embedding": len(known_ids - written_ids),
    }
    _LOGGER.info(
        f"  wrote {rows_written} rows in {scroll_time:.1f} s, "
        f"{record['file_size'] / 1e6:.1f} MB, sha256={record['checksum'][:12]}…"
    )
    return record


# --------------------------------------------------------------------------- #
# Manifest.
# --------------------------------------------------------------------------- #


def write_manifest(
    out_dir: Path,
    date_str: str,
    records: list[dict],
    started: str,
    ended: str,
    source_db: str,
) -> dict:
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "build_started": started,
        "build_ended": ended,
        "source_database": source_db,
        "files": [
            {
                "name": r["name"],
                "file_type": r["file_type"],
                "rows": r["record_count"],
                "bytes": r["file_size"],
                "sha256": r["checksum"],
                **r.get("extra", {}),
            }
            for r in records
        ],
    }
    path = out_dir / f"manifest_{date_str}.json"
    path.write_text(json.dumps(manifest, indent=2))
    return file_record(path, "manifest", None)


# --------------------------------------------------------------------------- #
# Orchestration.
# --------------------------------------------------------------------------- #


def run_snapshot(
    bedbase_config: str,
    output_dir: str | Path = "exports",
    batch_size: int = DEFAULT_BATCH_SIZE,
    fail_threshold: float = 0.01,
    publish: bool = False,
) -> None:
    """
    Build a bulk snapshot (six Parquet files, one TSV file and a manifest),
    optionally publishing it. If any file fails, nothing is published.

    Args:
        bedbase_config: Path to the bedbase config file.
        output_dir: Local directory for the built artifacts.
        batch_size: Rows per server-side fetch / Parquet write batch
            (the genome fit scan and embeddings use their own).
        fail_threshold: Abort without publishing if this fraction of rows is
            missing versus the pre-scan count, or this fraction of the
            ``file_indexed`` BED files has no embedding.
        publish: If True, upload the artifacts to S3 and record them in the
            ``bed_snapshots`` table (both done inside bbconf), then replace the
            copies under ``snapshot/latest/``.
    """
    from bbconf.bbagent import BedBaseAgent
    from bbconf.models.base_models import BedSnapshotArtifact
    from sqlalchemy import text

    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    now = datetime.datetime.now(datetime.timezone.utc)
    date_str = now.strftime("%Y_%m_%d")
    started = now.isoformat()

    # Connect through bbconf; querying/processing stays here in bedboss.
    agent = BedBaseAgent(bedbase_config, init_ml=False)
    source_db = agent.config.config.database.database

    # Before the long scans, so a Qdrant outage fails within seconds.
    dimension = check_qdrant(agent)

    # One REPEATABLE READ transaction: counts and the full scans share a
    # consistent snapshot.
    with agent.config.db_engine.engine.connect().execution_options(
        isolation_level="REPEATABLE READ"
    ) as conn:
        # These are the longest reads we have, so this job asks for more time.
        conn.execute(text("SET statement_timeout = '30min'"))
        # For a cursor, Postgres expects that only the first rows are wanted, and
        # joins bed and bed_metadata by 930,000 random reads. This export reads
        # every row: tell it so, and it reads both tables from start to end.
        conn.execute(text("SET cursor_tuple_fraction = 1"))
        records = build_exports(conn, out_dir, date_str, batch_size, fail_threshold)

    # After the connection closes, so the transaction is not held open meanwhile.
    metadata_path = next(r["path"] for r in records if r["file_type"] == "metadata")
    tsv_path = out_dir / f"bedbase_metadata_{date_str}.tsv.gz"
    start = time.monotonic()
    rows = write_metadata_tsv(metadata_path, tsv_path)
    records.append(file_record(tsv_path, "metadata_tsv", rows))
    _LOGGER.info(
        f"Wrote {tsv_path.name}: {rows} rows in {time.monotonic() - start:.1f} s, "
        f"{records[-1]['file_size'] / 1e6:.1f} MB"
    )
    records.append(
        build_embeddings(
            client=agent.config.qdrant_client,
            collection=agent.config.config.qdrant.file_collection,
            model=agent.config.config.path.region2vec,
            dimension=dimension,
            metadata_path=metadata_path,
            out_dir=out_dir,
            date_str=date_str,
            fail_threshold=fail_threshold,
        )
    )

    ended = datetime.datetime.now(datetime.timezone.utc).isoformat()
    manifest_record = write_manifest(
        out_dir, date_str, records, started, ended, source_db
    )
    _LOGGER.info(f"Manifest: {manifest_record['path']}")

    if not publish:
        _LOGGER.info(
            "publish=False; artifacts left on disk, nothing uploaded or recorded."
        )
        return

    # Phase 2: hand off to bbconf, which does the S3 upload AND the SQL insert.
    artifacts = [
        BedSnapshotArtifact(
            path=r["path"],
            file_type=r["file_type"],
            record_count=r["record_count"],
            file_size=r["file_size"],
            checksum=r["checksum"],
            schema_version=SCHEMA_VERSION,
        )
        for r in records + [manifest_record]
    ]
    result = agent.snapshot.add(artifacts, creation_date=now)

    http_prefix = None
    if agent.config.config.access_methods and agent.config.config.access_methods.http:
        http_prefix = agent.config.config.access_methods.http.prefix
    for row in result.results:
        url = f"{http_prefix}{row.file_path}" if http_prefix else row.file_path
        _LOGGER.info(f"Published {url}")

    # The same files under names that never change. This comes after the dated
    # files are recorded, so a failed publish leaves last month's in place. The
    # manifest is last: it says which build "latest" is.
    for r in records + [manifest_record]:
        key = f"{LATEST_PREFIX}/{latest_name(r['name'], date_str)}"
        agent.config.upload_s3(r["path"], s3_path=key)
        _LOGGER.info(f"Updated {key}")
