"""Statistics of one BED file, for uploads. Calculated with gtars."""

import logging
from functools import lru_cache
from pathlib import Path

from bedboss.bedstat.gtars_stats import (
    SAVED_COLUMNS,
    References,
    calculate_stats,
    load_references,
    rounded,
)

_LOGGER = logging.getLogger("bedboss")


@lru_cache(maxsize=None)
def _open_once(references: str, genome: str) -> References:
    return load_references(references, genome)


def bedstat(
    bedfile: str | Path, genome: str | None, references: str | Path | None = None
) -> dict:
    """
    Calculate the statistics of one BED file, and the numbers for its plots.

    GC content, TSS distance and genomic partitions need the reference files of
    the genome. A file without them gets the other numbers. The same goes for a
    file with most of its regions outside the genome it is labelled with.

    Args:
        bedfile: Path to the BED file.
        genome: Genome name, e.g. hg38.
        references: Folder made by `bedboss fill-stats prep`, with one subfolder
            per genome.

    Returns:
        Values for the columns of the bed_stats table.
    """
    refs = None
    if references is None:
        _LOGGER.warning(
            "No folder with reference files (--references): GC content, TSS distance "
            "and genomic partitions are left out. `bedboss fill-stats` can add them."
        )
    elif genome and (Path(references) / genome).is_dir():
        refs = _open_once(str(references), genome)
    else:
        _LOGGER.info(f"No reference files for genome '{genome}' in {references}")

    try:
        stats = calculate_stats(bedfile, refs)
    except ValueError as err:
        if refs is None:
            raise
        _LOGGER.warning(f"{bedfile} does not fit {genome}: {err}")
        stats = calculate_stats(bedfile, None)
    values = rounded({c: stats[c] for c in SAVED_COLUMNS if c in stats})
    return values | {"distributions": stats["plots"]}
