"""
Fill in missing statistics of BED files in BEDbase: ``bedboss fill-stats``.

Uploads in lite mode store only the region count and the mean width. These
commands add GC content, TSS distance and genomic partitions with gtars:

- ``prep`` fetches a genome's assets from refgenie and builds its reference files.
- ``list`` finds the files that lack the statistics (reads the database).
- ``run`` calculates them and writes result files (no database).
- ``save`` writes the results to the database.
- ``nightly`` does all of it for the newest files.
- ``blank`` clears statistics that were calculated against the wrong genome,
  and ``restore`` puts them back.

Heavy imports (gtars, sqlalchemy, the bbconf agent) are deferred into the
functions that need them, so importing this module for its CLI app stays cheap.
"""

import csv
import json
import logging
import math
import multiprocessing
import os
import signal
import socket
import sys
import time
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from concurrent.futures.process import BrokenProcessPool
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Iterator, Optional

import typer

from bedboss.const import PKG_NAME

_LOGGER = logging.getLogger(PKG_NAME)

REFERENCE_GENOMES = ("hg38", "hg19", "mm10")
# In place of a genome name: a file that fits no reference. It gets only the
# numbers for the plots that need no reference.
NO_REFERENCE = "-"
DEFAULT_GENOMES = ",".join((*REFERENCE_GENOMES, NO_REFERENCE))
GENOMES_HELP = (
    f"Genomes, separated by commas; {NO_REFERENCE} for files without a reference"
)

# A file that fails on this many different dates is known bad and is not tried
# again. Dates, not tries, so that one night of network trouble hides nothing.
KNOWN_BAD_DATES = 3

# BEDbase calls files on these references hg38, because their names say GRCh38 or
# look like it. The sequences are from other genomes, so statistics against hg38
# would be wrong. Remove this when the labels are fixed.
WRONGLY_HG38_DIGESTS = {
    "vRjC5qM1Tc-fFjJo0TGRw4CVjFhmLG0f": "hg18",  # GRCh38-igenomes-build36-3-ncbi
    "wdpZbFN0pd92H2VeKZBAp3riQN4nJXkK": "hg19",  # GRCh38-igenomes-build37-1-ncbi
    "Dx_M8skbJqROkfXhhQRtWejcCyewRbdL": "hg19",  # GRCh38-igenomes-build37-2-ncbi
    "JL56x8L1q1Fs_-jHvZxBG01Vitac-CmO": "mm10",  # GRCm38.p6-fasta-genomic-GCA-ncbi
}

# BEDbase has human and mouse references only. A file whose listed species holds
# none of these words is from another genome than its stored name says, so
# statistics against that name are meaningless. "virus" is here because viral
# sequences are often mapped in a human or mouse context, and "synthetic
# construct" because it does not name a species. Remove this when the genome names
# are fixed.
SPECIES_WORDS = (
    "homo",
    "human",
    "mus musculus",
    "mouse",
    "virus",
    "synthetic construct",
)
MOUSE_SPECIES = ("mus musculus", "mus")  # the whole name, in lower case
HUMAN_GENOMES = ("hg38", "hg19")
MOUSE_GENOMES = ("mm10",)

BED_FILE_URL = "https://api.bedbase.org/v1/objects/bed.{id}.bed_file/access/http/bytes"
DOWNLOAD_TRIES = 3

SEQCOL_URL = "https://api.refgenie.org/seqcol"

# Saving 100,000 files uses about 10% of the disk allowance that AWS gives the
# database (EBSByteBalance%). When that is used up, every app on it is slow.
MAX_SAVE = 100_000
# Characters of JSON. Normal is under 30,000; one file with 66 million stopped the
# database from answering the website.
MAX_PLOT_NUMBERS = 100_000

READ_ONLY = "-c default_transaction_read_only=on"


# --------------------------------------------------------------------------- #
# CLI sub-app: ``bedboss fill-stats ...`` (registered in bedboss/cli.py).
# --------------------------------------------------------------------------- #

fill_stats_app = typer.Typer(
    pretty_exceptions_short=False,
    pretty_exceptions_show_locals=False,
    help="Fill in missing statistics (GC content, TSS distance, partitions) and the "
    "numbers for the plots, with gtars.",
)


@fill_stats_app.command(
    "prep",
    help="Fetch a genome's reference assets (FASTA, and a GTF if available) from "
    "refgenie and build the statistics reference files. No local paths needed.",
)
def prep_command(
    genome: str = typer.Option(None, help="Genome alias in refgenie, e.g. hg38"),
    digest: str = typer.Option(
        None, help="Seqcol digest of the genome (instead of --genome)"
    ),
    gtf: bool = typer.Option(
        True,
        "--gtf/--no-gtf",
        help="Also fetch a GTF for TSS distance and partitions, if refgenie has one",
    ),
):
    from bedboss.bedstat.refgenie_refs import pull_and_prepare

    if not (genome or digest):
        raise typer.BadParameter("Give --genome or --digest")
    folder = pull_and_prepare(genome, digest, want_gtf=gtf)
    print(f"Wrote {folder}" if folder else "refgenie has no FASTA for that genome")


@fill_stats_app.command(
    "list",
    help="List BED files that have no full statistics, newest first. "
    "Only reads the database.",
)
def list_command(
    bedbase_config: Path = typer.Option(
        ..., exists=True, help="Path to the bedbase config file"
    ),
    output: Path = typer.Option(..., help="File to write: id<TAB>genome"),
    genomes: str = typer.Option(DEFAULT_GENOMES, help=GENOMES_HELP),
    include_complete: bool = typer.Option(
        False, help="Also list files that already have the statistics"
    ),
    failures: Optional[Path] = typer.Option(
        None,
        exists=True,
        help=f"Failures file; skip ids that failed on {KNOWN_BAD_DATES} dates",
    ),
    limit: Optional[int] = typer.Option(None, min=1, help="List at most this many"),
):
    engine = open_engine(bedbase_config)
    files = [failures] if failures else []
    counts = list_files(
        engine,
        output,
        genomes.split(","),
        include_complete,
        known_bad_ids(files),
        limit,
        known_bad_ids(files, NO_REFERENCE),
    )
    for genome, count in counts.items():
        print(f"{genome}: {count:,}")
    print(f"Wrote {counts.total():,} ids to {output}")


@fill_stats_app.command(
    "run",
    help="Calculate the statistics of the listed files. Does not use the database. "
    "Run it again with the same --out to continue where it stopped.",
)
def run_command(
    ids: Path = typer.Option(..., exists=True, help="File from `list`: id<TAB>genome"),
    bed_cache: Optional[Path] = typer.Option(
        None,
        exists=True,
        help="Folder with <id[0]>/<id[1]>/<id>.bed.gz. It is only read; missing "
        "files are downloaded to --out and deleted after use",
    ),
    out: Path = typer.Option(..., help="Folder for the results and failures files"),
    workers: int = typer.Option(1, min=1, help="Number of worker processes"),
):
    summary = run(ids, None, bed_cache, out, workers)
    print(json.dumps(summary))


@fill_stats_app.command(
    "save",
    help="Write the results of `run` to the database. Files that already have "
    "statistics are left alone. Saving twice changes nothing.",
)
def save_command(
    bedbase_config: Path = typer.Option(
        ..., exists=True, help="Path to the bedbase config file"
    ),
    results: Path = typer.Option(..., exists=True, help="The --out folder of `run`"),
    dry_run: bool = typer.Option(False, help="Only show what would be saved"),
    replace: bool = typer.Option(
        False, help="Also overwrite statistics that are already stored"
    ),
    after: str = typer.Option(
        "",
        help=f"Continue after this id. One run saves at most {MAX_SAVE:,} files, "
        "and prints the id to continue after",
    ),
):
    from bbconf.bulk import DatabaseBusy

    if not dry_run:
        refuse_if_locked()
    engine = open_engine(bedbase_config)
    try:
        counts, last = save(engine, results, dry_run, replace, after)
    except DatabaseBusy as err:
        print(err)
        print(_how_to_continue(err.last))
        raise typer.Exit(1)
    for group, count in counts.items():
        print(f"{group}: {count:,}")
    if last:
        print(_how_to_continue(last))


def _how_to_continue(last: str | None) -> str:
    again = f"with --after {last}" if last else "again"
    return (
        "Check the disk allowance first (docs/how-to/how-to-save-statistics.md), "
        f"then run the same command {again}"
    )


@fill_stats_app.command(
    "blank",
    help="Clear the GC content, TSS distance and partitions of files whose "
    "listed species does not fit their genome name. The region count and the "
    "mean width are kept. `restore` undoes it.",
)
def blank_command(
    bedbase_config: Path = typer.Option(
        ..., exists=True, help="Path to the bedbase config file"
    ),
    backup: Path = typer.Option(
        ..., help="CSV file for the old values, for `restore`. Must not exist."
    ),
    genomes: str = typer.Option(DEFAULT_GENOMES, help=GENOMES_HELP),
    dry_run: bool = typer.Option(
        False, help="Write the backup and count, but change nothing"
    ),
):
    if not dry_run:
        refuse_if_locked()
    engine = open_engine(bedbase_config)
    counts = blank(engine, backup, genomes.split(","), dry_run)
    for group, count in counts.items():
        print(f"{group}: {count:,}")
    print(f"Old values written to {backup}")


@fill_stats_app.command(
    "restore",
    help="Put back the statistics that `blank` cleared. A file that has "
    "statistics again is left alone.",
)
def restore_command(
    bedbase_config: Path = typer.Option(
        ..., exists=True, help="Path to the bedbase config file"
    ),
    backup: Path = typer.Option(
        ..., exists=True, help="The CSV file that `blank` wrote"
    ),
    dry_run: bool = typer.Option(False, help="Only show what would be restored"),
):
    if not dry_run:
        refuse_if_locked()
    engine = open_engine(bedbase_config)
    counts = restore(engine, backup, dry_run)
    for group, count in counts.items():
        print(f"{group}: {count:,}")


@fill_stats_app.command(
    "nightly", help="List, run and save the newest files without statistics."
)
def nightly_command(
    bedbase_config: Path = typer.Option(
        ..., exists=True, help="Path to the bedbase config file"
    ),
    bed_cache: Optional[Path] = typer.Option(
        None, exists=True, help="Folder with <id[0]>/<id[1]>/<id>.bed.gz; only read"
    ),
    state: Path = typer.Option(..., help="Folder for the history and failures"),
    genomes: str = typer.Option(DEFAULT_GENOMES, help=GENOMES_HELP),
    limit: int = typer.Option(10_000, min=1, help="Try at most this many files"),
    workers: int = typer.Option(1, min=1, help="Number of worker processes"),
    save_results: bool = typer.Option(
        True, "--save/--no-save", help="Write the results to the database"
    ),
):
    if save_results:
        refuse_if_locked()
    # Without this, a time limit would end the run with no line in the history
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    record = nightly(
        lambda: open_engine(bedbase_config),
        None,
        bed_cache,
        state,
        genomes.split(","),
        limit,
        workers,
        save_results,
    )
    print(json.dumps(record))
    raise typer.Exit(record["exit_code"])


# --------------------------------------------------------------------------- #
# Database
# --------------------------------------------------------------------------- #


def refuse_if_locked() -> None:
    """Stop if the user's shell asks for read-only database sessions."""
    if "default_transaction_read_only=on" in os.environ.get("PGOPTIONS", ""):
        raise RuntimeError("PGOPTIONS says read-only. Unset it to save.")


def open_engine(bedbase_config: str | Path):
    """
    Connect to the database through bbconf, in a read-only session.

    BedBaseAgent creates missing tables when it starts; the setting makes
    Postgres refuse that, and every other write.

    Args:
        bedbase_config: Path to the bedbase config file.

    Returns:
        SQLAlchemy engine.
    """
    from bbconf import BedBaseAgent
    from bbconf.bulk import limit_statements

    limit_statements()
    # Add to what the user set; replacing it lost their time limit
    if READ_ONLY not in os.environ["PGOPTIONS"]:
        os.environ["PGOPTIONS"] += f" {READ_ONLY}"

    return BedBaseAgent(str(bedbase_config), init_ml=False).config.db_engine.engine


def _species_mismatch():
    """
    SQL condition: the listed species does not fit the stored genome name.

    ``LIKE``, not a regular expression, so that the same condition runs on the
    SQLite database the tests use. Correlated on ``Bed``, so that it can be
    added to a query that does not join ``bed_metadata``. A file with no
    metadata row does not match, so it stays in scope.
    """
    from bbconf.db_utils import Bed, BedMetadata
    from sqlalchemy import and_, func, or_, select

    name = BedMetadata.species_name
    is_mouse = func.lower(name).in_(MOUSE_SPECIES)
    fits = or_(is_mouse, *(name.ilike(f"%{word}%") for word in SPECIES_WORDS))
    return (
        select(1)
        .where(
            BedMetadata.id == Bed.id,
            or_(
                # Another species altogether, e.g. a pig file called mm10
                and_(name.is_not(None), name != "", ~fits),
                # Human and mouse are both known, so they tell on each other
                and_(Bed.genome_alias.in_(HUMAN_GENOMES), is_mouse),
                and_(Bed.genome_alias.in_(MOUSE_GENOMES), name.ilike("homo sapiens")),
            ),
        )
        .exists()
    )


def _in_scope(genomes: Iterable[str]):
    """SQL condition: files of these genomes, unless the genome label is wrong."""
    from bbconf.db_utils import Bed
    from sqlalchemy import and_, or_

    return and_(
        Bed.genome_alias.in_(list(genomes)),
        or_(
            Bed.genome_digest.is_(None),
            Bed.genome_digest.not_in(list(WRONGLY_HG38_DIGESTS)),
        ),
        ~_species_mismatch(),
    )


def _no_plot_numbers():
    """SQL condition: no numbers for the plots are stored."""
    from bbconf.db_utils import BedStats
    from sqlalchemy import String, and_, cast, or_

    numbers = BedStats.distributions
    return or_(
        numbers.is_(None),
        # An upload can store a JSON null. Look only where one can be, because
        # Postgres has to unpack the whole value to see it.
        and_(BedStats.gc_content.is_(None), cast(numbers, String) == "null"),
    )


def list_files(
    engine,
    output: Path,
    genomes: list[str],
    include_complete: bool = False,
    skip: set[str] = frozenset(),
    limit: int | None = None,
    skip_always: set[str] = frozenset(),
) -> Counter:
    """
    Write the ids of files without full statistics or plot numbers, newest first.

    A file lacks the statistics if its GC content is null, because ``run`` always
    fills that column. A null TSS distance can be a true answer. ``Bed.processed``
    is not used: it is wrong for thousands of files.

    Files that fit no reference genome come last, with NO_REFERENCE as their
    genome, if ``genomes`` has it.

    Args:
        engine: SQLAlchemy engine.
        output: File to write: id<TAB>genome.
        genomes: Values of Bed.genome_alias to include.
        include_complete: Also list files that have the statistics.
        skip: Ids that failed against their reference genome. They are listed
            with NO_REFERENCE.
        limit: List at most this many files.
        skip_always: Ids to leave out.

    Returns:
        Number of files listed, by genome.
    """
    from bbconf.db_utils import Bed, BedStats
    from sqlalchemy import false, func, or_, select

    in_scope = _in_scope(genomes)
    query = (
        select(Bed.id, Bed.genome_alias)
        .join(BedStats, BedStats.id == Bed.id)
        .where(in_scope)
        .order_by(Bed.submission_date.desc(), Bed.id)
    )
    # Coalesce, because a comparison with a missing genome name is not false but null
    no_reference = (
        select(Bed.id)
        .join(BedStats, BedStats.id == Bed.id)
        .where(
            or_(
                ~func.coalesce(_in_scope(REFERENCE_GENOMES), false()),
                Bed.id.in_(skip),
            )
        )
        .order_by(Bed.submission_date.desc(), Bed.id)
    )
    if not include_complete:
        query = query.where(or_(BedStats.gc_content.is_(None), _no_plot_numbers()))
        no_reference = no_reference.where(_no_plot_numbers())
    if limit:
        # Enough rows even if every skipped id is among the newest
        query = query.limit(limit + len(skip))
        no_reference = no_reference.limit(limit + len(skip_always))

    counts = Counter()
    with engine.connect() as conn, open(output, "w", encoding="utf-8") as f:
        # Not streamed: for a cursor, Postgres picks a plan that takes many minutes
        # when only a few files are missing
        rows = conn.execute(query)
        for bed_id, genome in rows:
            if bed_id in skip:
                continue
            f.write(f"{bed_id}\t{genome}\n")
            counts[genome] += 1
            if limit and counts.total() >= limit:
                break
        rows.close()
        if NO_REFERENCE in genomes:
            for bed_id in conn.scalars(no_reference).all():
                if limit and counts.total() >= limit:
                    break
                if bed_id not in skip_always:
                    f.write(f"{bed_id}\t{NO_REFERENCE}\n")
                    counts[NO_REFERENCE] += 1

        # Neither group is listed, so at least say how many there are
        no_row = conn.scalar(
            select(func.count())
            .select_from(Bed)
            .outerjoin(BedStats, BedStats.id == Bed.id)
            .where(in_scope, BedStats.id.is_(None))
        )
        partial = conn.scalar(
            select(func.count())
            .select_from(Bed)
            .join(BedStats, BedStats.id == Bed.id)
            .where(
                in_scope,
                BedStats.gc_content.is_not(None),
                BedStats.intergenic_frequency.is_(None),
            )
        )
        wrong_label = conn.scalar(
            select(func.count())
            .select_from(Bed)
            .where(Bed.genome_digest.in_(list(WRONGLY_HG38_DIGESTS)))
        )
        # Not the files the line above counts, so the two do not overlap
        wrong_species = conn.scalar(
            select(func.count())
            .select_from(Bed)
            .where(
                Bed.genome_alias.in_(genomes),
                or_(
                    Bed.genome_digest.is_(None),
                    Bed.genome_digest.not_in(list(WRONGLY_HG38_DIGESTS)),
                ),
                _species_mismatch(),
            )
        )
    print(f"No reference: {wrong_label:,} files with a wrong genome label")
    print(
        f"No reference: {wrong_species:,} files whose species does not fit the genome"
    )
    print(f"Not listed: {no_row:,} files with no bed_stats row")
    print(f"Not listed: {partial:,} files with GC content but no partitions")
    return counts


def missing_ids(engine, genomes: Iterable[str] = DEFAULT_GENOMES.split(",")) -> set:
    """Ids of all files in these genomes without full statistics."""
    from bbconf.db_utils import Bed, BedStats
    from sqlalchemy import select

    query = (
        select(Bed.id)
        .join(BedStats, BedStats.id == Bed.id)
        .where(_in_scope(genomes), BedStats.gc_content.is_(None))
    )
    with engine.connect() as conn:
        return set(conn.scalars(query))


def save(
    engine,
    results: Path,
    dry_run: bool = False,
    replace: bool = False,
    after: str = "",
) -> tuple[Counter, str | None]:
    """
    Write the results of ``run`` to the bed_stats table.

    Only SAVED_COLUMNS are written, always all of them together, so that no row
    mixes numbers from two methods, and the numbers for the plots. Those go to
    ``distributions``; other keys in that column are kept. The ids that were
    changed are written to ``saved-<time>.txt`` in the results folder, for an undo.

    A row that already has exactly these numbers, but not these plot numbers, gets
    only the plot numbers, also without ``replace``. So does a file without a
    reference. Files whose species does not fit the genome never get numbers that
    were calculated with a reference, so that ``blank`` lasts. Files with more than
    MAX_PLOT_NUMBERS are left out.

    The files are saved in the order of their ids, at most MAX_SAVE in one call.

    Args:
        engine: SQLAlchemy engine.
        results: The output folder of ``run``.
        dry_run: Only count, and write nothing.
        replace: Also update rows that already have statistics.
        after: Only save files whose id comes after this one.

    Returns:
        Number of files in each group, and the id to continue after, or None if
        no files are left.

    Raises:
        DatabaseBusy: bedbase.org stayed slow. Its ``last`` is the id to continue
            after, or None if nothing was saved.
    """
    from bbconf.bulk import gentle_batches
    from bbconf.db_utils import Bed, BedStats
    from sqlalchemy import bindparam, select, update

    from bedboss.bedstat.gtars_stats import SAVED_COLUMNS

    table = BedStats.__table__
    stmt = (
        update(table)
        .where(table.c.id == bindparam("bed_id"))
        .values({c: bindparam(f"new_{c}") for c in (*SAVED_COLUMNS, "distributions")})
    )
    plots_stmt = (
        update(table)
        .where(table.c.id == bindparam("bed_id"))
        .values(distributions=bindparam("new_distributions"))
    )
    stored_columns = [table.c[c] for c in ("id", *SAVED_COLUMNS, "distributions")]

    calculated = {row["id"]: row for row in read_jsonl(results.glob("results-*.jsonl"))}
    writer = engine.execution_options(postgresql_readonly=False)
    now = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    counts = Counter()
    examples = []
    left = [bed_id for bed_id in sorted(calculated) if bed_id > after]
    order, left = left[:MAX_SAVE], left[MAX_SAVE:]
    for ids in gentle_batches(
        order, chars=lambda bed_id: len(json.dumps(calculated[bed_id]["plots"]))
    ):
        with engine.connect() as conn:
            query = select(*stored_columns).where(table.c.id.in_(ids))
            stored = {row.id: row._mapping for row in conn.execute(query)}
            query = select(Bed.id).where(Bed.id.in_(ids), _species_mismatch())
            wrong_species = set(conn.scalars(query))
        to_write, only_plots, mismatches = [], [], []
        for bed_id in ids:
            row = calculated[bed_id]
            group = _save_group(row, stored.get(bed_id), SAVED_COLUMNS)
            if bed_id in wrong_species and row["genome"] != NO_REFERENCE:
                group = "species does not fit"
            counts[group] += 1
            if group == "count differs":
                mismatches.append(row)
            elif group == "fill" or (group == "has statistics" and replace):
                to_write.append(row)
            elif group == "add plot numbers":
                only_plots.append(row)
            if bed_id in stored and not math.isclose(
                row["mean_region_width"],
                stored[bed_id]["mean_region_width"] or 0,
                rel_tol=1e-4,
                abs_tol=0.01,
            ):
                counts["(mean width differs)"] += 1
        if dry_run:
            examples += to_write[: 5 - len(examples)]
            continue

        with open(results / f"failures-save-{now}.jsonl", "a", encoding="utf-8") as f:
            for row in mismatches:
                error = "number of regions differs from the stored one"
                f.write(json.dumps(_failure(row["id"], row["genome"], error)) + "\n")
        with writer.begin() as conn:
            for statement, rows, columns, name in (
                (stmt, to_write, SAVED_COLUMNS, "saved"),
                (plots_stmt, only_plots, (), "saved-plots"),
            ):
                if not rows:
                    continue
                values = [
                    _database_values(row, columns)
                    | {"new_distributions": _with_plots(row, stored.get(row["id"]))}
                    for row in rows
                ]
                changed = conn.execute(statement, values).rowcount
                if changed != len(rows):  # the exception rolls the batch back
                    raise RuntimeError(f"{changed} rows changed, expected {len(rows)}")
                # Before the commit, so that no saved id can be missing from the file
                with open(results / f"{name}-{now}.txt", "a", encoding="utf-8") as f:
                    f.writelines(f"{row['id']}\n" for row in rows)
        counts["(written)"] += len(to_write)
        counts["(plot numbers written)"] += len(only_plots)
        # With this id, a save that somebody stopped can be continued
        _LOGGER.info(f"Finished the files up to {ids[-1]}")
    for row in examples:
        print(json.dumps(_database_values(row, SAVED_COLUMNS)))
    if left:
        counts["(left for the next run)"] = len(left)
    return counts, order[-1] if left else None


def _with_plots(row: dict, stored: dict | None) -> dict:
    """The stored distributions, with the plot numbers of this result."""
    return ((stored and stored["distributions"]) or {}) | row["plots"]


def _save_group(row: dict, stored: dict | None, columns: Iterable[str]) -> str:
    if stored is None:
        return "no row"
    if stored["number_of_regions"] not in (None, row["number_of_regions"]):
        return "count differs"
    if len(json.dumps(row["plots"])) > MAX_PLOT_NUMBERS:
        return "plot numbers too big"
    has_plots = _with_plots(row, stored) == stored["distributions"]
    if row["genome"] == NO_REFERENCE:
        if stored["gc_content"] is not None and stored["distributions"]:
            return "has better plot numbers"
        return "same" if has_plots else "add plot numbers"
    if stored["gc_content"] is None:
        return "fill"
    new = _database_values(row, columns)
    if all(stored[c] == new[f"new_{c}"] for c in columns):
        return "same" if has_plots else "add plot numbers"
    return "has statistics"


def _database_values(row: dict, columns: Iterable[str]) -> dict:
    """Parameters of the update statement."""
    from bedboss.bedstat.gtars_stats import rounded

    values = rounded({column: row[column] for column in columns})
    return {"bed_id": row["id"]} | {f"new_{c}": v for c, v in values.items()}


# --------------------------------------------------------------------------- #
# Blanking statistics that cannot be right
# --------------------------------------------------------------------------- #


def _blank_query(genomes: Iterable[str]):
    """Rows whose statistics were calculated against the wrong genome."""
    from bbconf.db_utils import Bed, BedStats
    from sqlalchemy import select

    from bedboss.bedstat.gtars_stats import STAT_COLUMNS

    table = BedStats.__table__
    return (
        select(table.c.id, *(table.c[c] for c in STAT_COLUMNS))
        .join(Bed, Bed.id == table.c.id)
        .where(
            Bed.genome_alias.in_(list(genomes)),
            _species_mismatch(),
            table.c.gc_content.is_not(None),
        )
        .order_by(table.c.id)
    )


def blank(
    engine, backup: Path, genomes: Iterable[str], dry_run: bool = False
) -> Counter:
    """
    Clear the genome-dependent statistics of files whose species does not fit.

    The region count and the mean width are kept: they come from the BED file
    itself and are right whatever the genome is. The old values are written to
    ``backup`` as CSV before anything changes; ``restore`` puts them back. The
    plot numbers are cleared too. They are not in the backup: the next ``nightly``
    calculates them again.

    Args:
        engine: SQLAlchemy engine.
        backup: CSV file to write. It must not exist.
        genomes: Values of Bed.genome_alias to include.
        dry_run: Write the backup and count, but change nothing.

    Returns:
        Number of files found and blanked.
    """
    from bbconf.bulk import gentle_batches
    from bbconf.db_utils import BedStats
    from sqlalchemy import null, update

    from bedboss.bedstat.gtars_stats import STAT_COLUMNS

    if backup.exists():
        raise FileExistsError(f"{backup} exists; pick a name that does not")
    table = BedStats.__table__
    with engine.connect() as conn:
        rows = [dict(row._mapping) for row in conn.execute(_blank_query(genomes))]
    with open(backup, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, ["id", *STAT_COLUMNS])
        writer.writeheader()
        writer.writerows(rows)

    counts = Counter({"found": len(rows)})
    if dry_run or not rows:
        return counts
    ids = [row["id"] for row in rows]
    writer_engine = engine.execution_options(postgresql_readonly=False)
    for batch in gentle_batches(ids):
        with writer_engine.begin() as conn:
            changed = conn.execute(
                update(table)
                .where(table.c.id.in_(batch))
                .values(dict.fromkeys(STAT_COLUMNS) | {"distributions": null()})
            ).rowcount
            if changed != len(batch):  # the exception rolls the batch back
                raise RuntimeError(f"{changed} rows changed, expected {len(batch)}")
        counts["(blanked)"] += len(batch)
    return counts


def restore(engine, backup: Path, dry_run: bool = False) -> Counter:
    """
    Put back the statistics that ``blank`` cleared.

    A file that has statistics again is left alone, so that a restore cannot
    overwrite newer numbers.

    Args:
        engine: SQLAlchemy engine.
        backup: The CSV file ``blank`` wrote.
        dry_run: Only count, and change nothing.

    Returns:
        Number of files in each group.
    """
    from bbconf.bulk import gentle_batches
    from bbconf.db_utils import BedStats
    from sqlalchemy import bindparam, select, update

    from bedboss.bedstat.gtars_stats import STAT_COLUMNS

    table = BedStats.__table__
    with open(backup, encoding="utf-8", newline="") as f:
        saved = {
            row["id"]: {
                c: (float(row[c]) if row[c] != "" else None) for c in STAT_COLUMNS
            }
            for row in csv.DictReader(f)
        }
    stmt = (
        update(table)
        .where(table.c.id == bindparam("bed_id"), table.c.gc_content.is_(None))
        .values({c: bindparam(f"new_{c}") for c in STAT_COLUMNS})
    )
    counts = Counter()
    writer_engine = engine.execution_options(postgresql_readonly=False)
    for ids in gentle_batches(sorted(saved)):
        with engine.connect() as conn:
            query = select(table.c.id).where(
                table.c.id.in_(ids), table.c.gc_content.is_not(None)
            )
            has_stats = set(conn.scalars(query))
        to_write = [bed_id for bed_id in ids if bed_id not in has_stats]
        counts["has statistics"] += len(has_stats)
        counts["restore"] += len(to_write)
        if dry_run or not to_write:
            continue
        with writer_engine.begin() as conn:
            changed = conn.execute(
                stmt,
                [
                    {"bed_id": bed_id}
                    | {f"new_{c}": v for c, v in saved[bed_id].items()}
                    for bed_id in to_write
                ],
            ).rowcount
            if changed != len(to_write):  # the exception rolls the batch back
                raise RuntimeError(f"{changed} rows changed, expected {len(to_write)}")
        counts["(restored)"] += len(to_write)
    return counts


# --------------------------------------------------------------------------- #
# Nightly run
# --------------------------------------------------------------------------- #


def nightly(
    connect,
    references: Path | None,
    bed_cache: Path | None,
    state: Path,
    genomes: list[str],
    limit: int,
    workers: int,
    save_results: bool,
) -> dict:
    """
    List, run and save the newest files without statistics.

    One line is added to ``history.jsonl`` in the state folder, also when the
    run crashes. A number that is not known is null.

    Args:
        connect: Function that returns a SQLAlchemy engine.
        references: Reference-folder base; None uses the refgenie-built cache.
        bed_cache: Folder with BED files, or None.
        state: Folder for the history, the failures and one folder per night.
        genomes: Values of Bed.genome_alias to include.
        limit: Try at most this many files.
        workers: Number of worker processes.
        save_results: Write the results to the database.

    Returns:
        The line added to the history.
    """
    started = datetime.now(timezone.utc)
    night = state / "nights" / started.strftime("%Y%m%dT%H%M%S")
    night.mkdir(parents=True)
    failures = state / "failures.jsonl"
    failures.touch()
    keys = "tried computed written new_failures known_bad still_missing error".split()
    record = {
        "started_at": started.isoformat(timespec="seconds"),
        "finished_at": None,
        "exit_code": 1,
        "saved": save_results,
        **dict.fromkeys(keys),
    }
    try:
        engine = connect()
        failed_before = {row["id"] for row in read_jsonl([failures])}
        listed = list_files(
            engine,
            night / "ids.tsv",
            genomes,
            skip=known_bad_ids([failures]),
            limit=limit,
            skip_always=known_bad_ids([failures], NO_REFERENCE),
        )
        record["tried"] = listed.total()

        summary = run(night / "ids.tsv", references, bed_cache, night, workers)
        record["computed"] = summary["calculated"]
        try:
            if save_results:
                saved, _ = save(engine, night)
                record["written"] = saved["(written)"] + saved["(plot numbers written)"]
        finally:
            tonight = list(read_jsonl(night.glob("failures-*.jsonl")))
            with open(failures, "a", encoding="utf-8") as f:
                f.writelines(json.dumps(row) + "\n" for row in tonight)
        record["new_failures"] = len({row["id"] for row in tonight} - failed_before)

        missing = missing_ids(engine, genomes)
        record["still_missing"] = len(missing)
        record["known_bad"] = len(known_bad_ids([failures]) & missing)
        mostly_failed = listed.total() >= 5 and len(tonight) > listed.total() / 2
        record["exit_code"] = int(mostly_failed)
    except BaseException as err:
        _LOGGER.exception("The nightly run stopped")
        record["error"] = f"{type(err).__name__}: {err}"[:500]
        if isinstance(err, SystemExit) and err.code:
            record["exit_code"] = err.code
    finally:
        record["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        with open(state / "history.jsonl", "a", encoding="utf-8") as f:
            f.write(json.dumps(record) + "\n")
    return record


# --------------------------------------------------------------------------- #
# Calculation
# --------------------------------------------------------------------------- #


def run(
    ids: Path,
    references: Path | None,
    bed_cache: Path | None,
    out: Path,
    workers: int = 1,
) -> dict:
    """
    Calculate the statistics of the listed files.

    Every call writes its own results and failures files in ``out``, so many
    SLURM tasks can share the folder. Ids with a result in ``out`` are skipped.

    Args:
        ids: File with id<TAB>genome lines.
        references: Reference-folder base; None uses the refgenie-built cache.
        bed_cache: Folder with BED files, or None to download all of them.
        out: Folder for the results and failures files.
        workers: Number of worker processes.

    Returns:
        Counts and the time taken.
    """
    from bedboss.bedstat.gtars_stats import load_references
    from bedboss.bedstat.refgenie_refs import STATS_REFS_CACHE

    if references is None:
        references = STATS_REFS_CACHE
    started = time.monotonic()
    listed = read_ids(ids)
    out.mkdir(parents=True, exist_ok=True)
    done = {row["id"] for row in read_jsonl(out.glob("results-*.jsonl"))}
    failed = {row["id"] for row in read_jsonl(out.glob("failures-*.jsonl"))}
    todo = [item for item in listed.items() if item[0] not in done]
    todo.sort(key=lambda item: item[0] in failed)  # new ids first; the sort is stable
    _LOGGER.info(f"{len(listed):,} files listed, {len(todo):,} to calculate")

    # A bad reference folder stops the run here, not once per file
    for genome in sorted({genome for _, genome in todo} - {NO_REFERENCE}):
        load_references(references, genome)

    tag = _run_tag()
    downloads = out / f"downloads-{tag}"
    counts = Counter()
    with (
        open(out / f"results-{tag}.jsonl", "a", encoding="utf-8") as results_file,
        open(out / f"failures-{tag}.jsonl", "a", encoding="utf-8") as failures_file,
    ):
        for row in _calculate_all(todo, references, bed_cache, downloads, workers):
            is_failure = "error" in row
            file = failures_file if is_failure else results_file
            file.write(json.dumps(row) + "\n")
            file.flush()
            counts["failed" if is_failure else "calculated"] += 1
            if counts.total() % 1000 == 0:
                _LOGGER.info(f"{counts.total():,} of {len(todo):,} files done")
    if downloads.exists():
        for leftover in downloads.iterdir():  # from workers that died
            leftover.unlink()
        downloads.rmdir()

    return {
        "listed": len(listed),
        "already_done": len(listed) - len(todo),
        "calculated": counts["calculated"],
        "failed": counts["failed"],
        "seconds": round(time.monotonic() - started, 1),
    }


def _calculate_all(
    todo: list[tuple[str, str]],
    references: Path,
    bed_cache: Path | None,
    downloads: Path,
    workers: int,
) -> Iterator[dict]:
    """Yield one result or failure per file. Survives the death of a worker."""
    queue = iter(todo)
    remaining = len(todo)
    while remaining:
        pending = {}
        finished = 0
        # Processes, not threads: the gtars calls hold Python's lock
        with ProcessPoolExecutor(
            workers,
            mp_context=multiprocessing.get_context("spawn"),
            initializer=_init_worker,
            initargs=(references, bed_cache, downloads),
        ) as pool:
            try:
                while True:
                    while len(pending) < 2 * workers:
                        item = next(queue, None)
                        if item is None:
                            break
                        pending[pool.submit(_calculate_one, *item)] = item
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
        # Empty unless a worker died. Any of these files may be the cause.
        for bed_id, genome in pending.values():
            remaining -= 1
            yield _failure(bed_id, genome, "a worker process died")
        if pending and not finished:
            raise RuntimeError("Workers die before they finish a single file")


_worker: dict = {}


def _init_worker(references: Path, bed_cache: Path | None, downloads: Path) -> None:
    _worker.update(
        references=references, bed_cache=bed_cache, downloads=downloads, open={}
    )


def _calculate_one(bed_id: str, genome: str) -> dict:
    from bedboss.bedstat.gtars_stats import calculate_stats, load_references

    try:
        refs = None
        if genome != NO_REFERENCE:
            if genome not in _worker["open"]:
                _worker["open"][genome] = load_references(_worker["references"], genome)
            refs = _worker["open"][genome]
        started = time.monotonic()

        stats = None
        source = "cache"
        cached = _cached_path(_worker["bed_cache"], bed_id)
        if cached is not None and cached.is_file():
            try:
                stats = calculate_stats(cached, refs)
            except ValueError:
                raise
            except BaseException as err:  # a damaged copy: try a fresh one
                _LOGGER.warning(f"{bed_id}: can't use the cached copy ({err})")
        if stats is None:
            source = "download"
            path = _worker["downloads"] / f"{bed_id}.bed.gz"
            try:
                _download(bed_id, path)
                stats = calculate_stats(path, refs)
            finally:
                path.unlink(missing_ok=True)
        return {
            "id": bed_id,
            "genome": genome,
            **stats,
            "source": source,
            "seconds": round(time.monotonic() - started, 4),
        }
    except KeyboardInterrupt:
        raise
    except BaseException as err:  # Rust panics are not normal exceptions
        return _failure(bed_id, genome, f"{type(err).__name__}: {err}")


def _failure(bed_id: str, genome: str, error: str) -> dict:
    return {
        "id": bed_id,
        "genome": genome,
        "date": datetime.now(timezone.utc).date().isoformat(),
        "error": error[:500],
    }


def _cached_path(bed_cache: Path | None, bed_id: str) -> Path | None:
    if bed_cache is None:
        return None
    return bed_cache / bed_id[0] / bed_id[1] / f"{bed_id}.bed.gz"


def _download(bed_id: str, path: Path) -> None:
    """Download a BED file from BEDbase. Network and server errors are retried."""
    import requests

    path.parent.mkdir(exist_ok=True)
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


def fetch_sequence_collections() -> Iterator[dict]:
    """Yield the sequences by name of each collection that refgenie has."""
    import requests

    from bedboss.bedstat.gtars_stats import Sequence

    def get(path):
        response = requests.get(f"{SEQCOL_URL}/{path}", timeout=60)
        response.raise_for_status()
        return response.json()

    listing = get("list/collection?page_size=1000")
    if len(listing["results"]) != listing["pagination"]["total"]:
        raise RuntimeError("refgenie did not list all of its sequence collections")
    for digest in listing["results"]:
        collection = get(f"collection/{digest}?level=2")
        digests = (d.removeprefix("SQ.") for d in collection["sequences"])
        sequences = map(Sequence, digests, collection["lengths"])
        yield dict(zip(collection["names"], sequences, strict=True))


# --------------------------------------------------------------------------- #
# Files
# --------------------------------------------------------------------------- #


def read_ids(path: Path) -> dict[str, str]:
    """Read id<TAB>genome lines. The order is kept and repeats are dropped."""
    ids = {}
    with open(path, encoding="utf-8") as f:
        for number, line in enumerate(f, 1):
            if not line.strip():
                continue
            fields = line.split()
            if len(fields) != 2:
                raise ValueError(f"{path}, line {number}: expected id<TAB>genome")
            ids.setdefault(fields[0], fields[1])
    return ids


def read_jsonl(paths: Iterable[Path]) -> Iterator[dict]:
    """Read JSONL files. A last line that was cut off by a crash is ignored."""
    for path in sorted(paths):
        with open(path, encoding="utf-8") as f:
            for number, line in enumerate(f, 1):
                if not line.endswith("\n"):
                    _LOGGER.warning(f"{path}: ignored the unfinished line {number}")
                    break
                yield json.loads(line)


def known_bad_ids(failure_files: Iterable[Path], genome: str | None = None) -> set[str]:
    """
    Ids that failed on KNOWN_BAD_DATES or more different dates.

    Args:
        failure_files: Files with one failure per line.
        genome: NO_REFERENCE for the files that fail even without a reference.
            By default, those that fail against their reference genome.
    """
    dates: dict[str, set[str]] = {}
    for row in read_jsonl(failure_files):
        if (row.get("genome") == NO_REFERENCE) == (genome == NO_REFERENCE):
            dates.setdefault(row["id"], set()).add(row["date"])
    return {bed_id for bed_id, days in dates.items() if len(days) >= KNOWN_BAD_DATES}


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
