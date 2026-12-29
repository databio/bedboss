"""Statistics of one BED file, for uploads. Calculated with gtars."""

import logging
from functools import lru_cache
from pathlib import Path

from bedboss.bedstat.gtars_stats import (
    SAVED_COLUMNS,
    References,
    calculate_stats,
    rounded,
)
from bedboss.bedstat.refgenie_refs import resolve_references

_LOGGER = logging.getLogger("bedboss")


@lru_cache(maxsize=None)
def _open_refgenie(genome: str | None, digest: str | None) -> References | None:
    return resolve_references(genome, digest)


def bedstat(
    bedfile: str | Path,
    genome: str | None,
    genome_digest: str | None = None,
) -> dict:
    """
    Calculate the statistics of one BED file, and the numbers for its plots.

    GC content, TSS distance and genomic partitions need the reference files of
    the genome. They are taken from the local refgenie store automatically: GC
    content when refgenie has the genome's FASTA, TSS distance and partitions
    when it also has a GTF. A file whose genome refgenie does not have, or that
    has most of its regions outside its labelled genome, gets the other numbers.

    Args:
        bedfile: Path to the BED file.
        genome: Genome name, e.g. hg38.
        genome_digest: Seqcol digest of the genome, if known. Used for the exact
            refgenie lookup.

    Returns:
        Values for the columns of the bed_stats table.
    """
    try:
        refs = _open_refgenie(genome, genome_digest)
    except Exception as err:
        # Resolving references must never fail the upload; degrade to fewer stats.
        _LOGGER.warning(
            f"Could not resolve references for '{genome}': {err}; "
            "GC content, TSS distance and genomic partitions are left out."
        )
        refs = None

    try:
        stats = calculate_stats(bedfile, refs)
    except ValueError as err:
        if refs is None:
            raise
        _LOGGER.warning(f"{bedfile} does not fit {genome}: {err}")
        stats = calculate_stats(bedfile, None)
    values = rounded({c: stats[c] for c in SAVED_COLUMNS if c in stats})
    return values | {"distributions": stats["plots"]}
