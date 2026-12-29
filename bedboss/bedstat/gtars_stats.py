"""
Full BED file statistics with gtars: GC content, TSS distance and partitions.

The reference files for a genome are opened once per process (``load_references``)
and used for every BED file after that. No R and no external program is needed.

Chromosome names are never compared directly with ours. A file may call the same
sequence ``chr1``, ``1`` or ``NC_000001.11``. ``prepare_references`` makes a table
of the names that other sequence collections use for our sequences, and names in
BED files and GTFs are looked up in it. See ``match_names``.

The map from gtars partition names to database columns is by Sam Park (PR #153).
"""

import base64
import gzip
import hashlib
import json
import os
import re
import shutil
import struct
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from typing import NamedTuple

import numpy as np
from gtars.genomic_distributions import (
    calc_gc_content,
    calc_partitions,
    median_abs_distance,
)
from gtars.models import (
    BinaryGenomeAssembly,
    GenomicDistAnnotation,
    RegionSet,
    TssIndex,
)

from bedboss.bedqc import refuse_impossible_regions
from bedboss.bedstat.plot_numbers import plot_numbers

# Upstream of the TSS. The same sizes as the old R statistics
# (GenomicDistributions::genomePartitionList).
CORE_PROMOTER_BP = 100
PROXIMAL_PROMOTER_BP = 2000

FASTA_NAME = "genome.fab"
GTF_NAME = "genes.gtf.gz"
NAMES_NAME = "names.tsv"
MANIFEST_NAME = "manifest.json"
# The FASTA gives GC content; the GTF (optional) gives TSS distance and
# partitions. A reference folder may hold only the FASTA-derived files, so the
# manifest (written last) marks a complete build and the GTF is optional.
REQUIRED_FILES = (FASTA_NAME, NAMES_NAME, MANIFEST_NAME)

# With fewer regions than this on known sequences, the file is not from this
# genome, or its names are unknown to us. Its numbers would be mostly false zeros.
MIN_SHARE_ON_REFERENCE = 0.5

GC_HISTOGRAM_BINS = 50

PROTEIN_CODING = re.compile(r'gene_(bio)?type "protein_coding"').search

# From this length on, sequences of equal length count as the same chromosome
MIN_LENGTH_TO_MATCH = 10_000_000


class Sequence(NamedTuple):
    """One sequence of a genome: refget digest (sha512t24u) and length."""

    digest: str
    length: int


PARTITION_COLUMNS = {
    "promoterCore": "promotercore",
    "promoterProx": "promoterprox",
    "threeUTR": "threeutr",
    "fiveUTR": "fiveutr",
    "exon": "exon",
    "intron": "intron",
    "intergenic": "intergenic",
}

STAT_COLUMNS = ("gc_content", "median_tss_dist") + tuple(
    f"{name}_{kind}"
    for name in PARTITION_COLUMNS.values()
    for kind in ("frequency", "percentage")
)

# What `fill-stats save` writes. The count and the width are here because uploads
# can store a wrong width, or neither.
SAVED_COLUMNS = ("number_of_regions", "mean_region_width") + STAT_COLUMNS


@dataclass
class References:
    """The open reference files of one genome."""

    genome: str
    names: dict[str, str]  # any known name of a sequence -> our name
    chrom_sizes: dict[str, int]  # main chromosomes only
    fasta: object
    partitions: object | None  # None when no GTF: no partitions
    tss: dict[str, object] | None  # one index of gene starts per strand, or None


def load_references(references: str | Path, genome: str) -> References:
    """
    Open the reference files that ``prepare_references`` made for a genome.

    Args:
        references: Folder with one subfolder per genome.
        genome: Genome name, e.g. hg38.

    Returns:
        The open reference files.
    """
    folder = Path(references) / genome
    for name in REQUIRED_FILES:
        if not (folder / name).is_file():
            raise FileNotFoundError(f"{folder / name} is missing.")
    return _open_references(folder, genome)


def _open_references(folder: Path, genome: str) -> References:
    # The GTF is optional: with it come TSS distance and partitions, without it
    # only GC content.
    partitions = None
    tss = None
    if (folder / GTF_NAME).is_file():
        annotation = GenomicDistAnnotation.from_gtf(str(folder / GTF_NAME))
        partitions = annotation.partition_list(CORE_PROMOTER_BP, PROXIMAL_PROMOTER_BP)
        # gtars leaves out a partition that the GTF has no features for
        found = {*partitions.partition_names(), "intergenic"}
        if found != set(PARTITION_COLUMNS):
            raise ValueError(
                f"{folder / GTF_NAME} gives only these partitions: {found}"
            )
        tss = _index_gene_starts(folder / GTF_NAME)
    with open(folder / NAMES_NAME, encoding="utf-8") as f:
        names = dict(line.rstrip("\n").split("\t") for line in f)
    return References(
        genome=genome,
        names=names,
        # chr1_KI270706v1_random and the like are not main chromosomes
        chrom_sizes={
            name: length
            for name, length in read_fab_lengths(folder / FASTA_NAME).items()
            if "_" not in name
        },
        fasta=BinaryGenomeAssembly(str(folder / FASTA_NAME)),
        partitions=partitions,
        tss=tss,
    )


def calculate_stats(bed_path: str | Path, refs: References | None) -> dict:
    """
    Calculate the statistics of one BED file. Statistics are not rounded.

    Args:
        bed_path: BED file, plain or gzipped.
        refs: Open reference files of the file's genome. None if its genome is
            unknown or has no reference.

    Returns:
        Region count, mean width, and ``plots``: the numbers for the plots. With
        a reference also the number of regions on one of its sequences, and every
        column in STAT_COLUMNS.

    Raises:
        QualityException: If a region starts after its end or is impossibly wide.
    """
    regions = RegionSet(str(bed_path))
    total = len(regions)
    if total == 0:
        raise ValueError("the file has no regions")
    refuse_impossible_regions(regions)
    if refs is None:
        return {
            "number_of_regions": total,
            "mean_region_width": sum(regions.widths()) / total,
            "plots": plot_numbers(regions),
        }
    regions = _with_our_names(regions, refs.names)

    gc = calc_gc_content(regions, refs.fasta, ignore_unk_chroms=True)
    if len(gc) < MIN_SHARE_ON_REFERENCE * total:
        raise ValueError(
            f"only {len(gc)} of {total} regions are on a known {refs.genome} sequence"
        )

    # TSS distance needs the GTF-derived gene-start index; without a GTF it is
    # left out (distances empty -> median None, histogram empty).
    distances = tss_distances(regions, refs.tss) if refs.tss else []
    stats = {
        "number_of_regions": total,
        # RegionSet.mean_region_width() overflows above 4.3 billion bases
        "mean_region_width": sum(regions.widths()) / total,
        "regions_on_reference": len(gc),
        "gc_content": sum(gc) / len(gc),
        "median_tss_dist": median_abs_distance(distances) if distances else None,
        "plots": {"gc_histogram": gc_histogram(gc)}
        | plot_numbers(
            regions,
            refs.chrom_sizes,
            refs.partitions,
            distances if refs.tss is not None else None,
        ),
    }

    # Partitions need the GTF too; without it those columns are left unset.
    if refs.partitions is not None:
        partitions = calc_partitions(regions, refs.partitions)
        counts = dict(zip(partitions["partition"], partitions["count"]))
        for name, column in PARTITION_COLUMNS.items():
            stats[f"{column}_frequency"] = counts[name]
            stats[f"{column}_percentage"] = counts[name] / partitions["total"]
    return stats


def rounded(stats: dict) -> dict:
    """Round statistics for the database. The only place that rounds numbers."""
    values = {}
    for column, value in stats.items():
        if column == "gc_content" or column.endswith("_percentage"):
            value = round(value, 4)
        elif column == "mean_region_width":
            value = round(value, 2)  # as gtars does for uploads
        values[column] = value
    return values


def tss_distances(regions: RegionSet, tss: dict[str, object]) -> list[float]:
    """
    Distance of each region's middle to the nearest gene start.

    Negative is upstream: before the start, in the direction the gene is read.
    gtars does not know that direction, and its sign is that of start - region.
    Regions on a sequence without genes are left out.
    """
    sides = [
        np.asarray(index.feature_distances(regions), dtype=np.float64)
        * (-1 if strand == "+" else 1)
        for strand, index in tss.items()
    ]
    # None became NaN
    distances = sides[0]
    for other in sides[1:]:
        closer = np.isnan(distances) | (np.abs(other) < np.abs(distances))
        distances = np.where(closer, other, distances)
    return distances[~np.isnan(distances)].tolist()


def gc_histogram(gc: list[float]) -> list[int]:
    """Number of regions per GC slot of 0.02. The last slot includes 1.0."""
    counts = [0] * GC_HISTOGRAM_BINS
    for value in gc:
        # Without the tiny extra, 0.58 would land one slot too low
        slot = int(value * GC_HISTOGRAM_BINS + 1e-9)
        counts[min(slot, GC_HISTOGRAM_BINS - 1)] += 1
    return counts


def _index_gene_starts(gtf: Path) -> dict[str, object]:
    """
    Index the starts of the protein-coding genes, apart for each strand.

    Overlapping genes on one strand are merged first, as gtars does for its own
    index, so the distances are the same as those of ``annotation.tss_index()``.
    """
    genes: dict[str, list[tuple[str, int, int]]] = {}
    with _open_maybe_gzip(gtf) as f:
        for line in f:
            fields = line.decode().split("\t")
            if len(fields) == 9 and fields[2] == "gene" and PROTEIN_CODING(fields[8]):
                place = (fields[0], int(fields[3]) - 1, int(fields[4]))
                genes.setdefault(fields[6], []).append(place)
    indexes = {}
    for strand, places in genes.items():
        merged = list(RegionSet.from_vectors(*map(list, zip(*places))).reduce())
        # The first base that is read, counted from 0
        starts = [gene.end - 1 if strand == "-" else gene.start for gene in merged]
        indexes[strand] = TssIndex.from_regionset(
            RegionSet.from_vectors(
                [gene.chr for gene in merged], starts, [start + 1 for start in starts]
            )
        )
    return indexes


def _with_our_names(regions: RegionSet, names: dict[str, str]) -> RegionSet:
    """Rename the sequences of a region set to our names. Unknown ones stay."""
    used = regions.get_max_end_per_chr()
    if all(names.get(name, name) == name for name in used):
        return regions
    chroms, starts, ends = [], [], []
    for region in regions:
        chroms.append(names.get(region.chr, region.chr))
        starts.append(region.start)
        ends.append(region.end)
    return RegionSet.from_vectors(chroms, starts, ends)


def match_names(
    ours: dict[str, Sequence], collections: Iterable[dict[str, Sequence]]
) -> dict[str, str]:
    """
    Find every name that is used for one of our sequences.

    Two sequences are the same if their digests are equal. Copies of one genome
    can also differ in a few masked or ambiguous letters: UCSC and Ensembl do on
    chromosome 3 of hg19. So a chromosome without a digest match is matched by
    its length, if no other sequence in either collection has that length.

    Args:
        ours: Our sequences, by name.
        collections: Other sequence collections, of any genome.

    Returns:
        Our name, by any known name. Our own names point to themselves.
    """
    by_digest: dict[str, list[str]] = {}
    for name, sequence in ours.items():
        by_digest.setdefault(sequence.digest, []).append(name)
    our_lengths = _names_by_unique_length(ours)

    found: dict[str, set[str]] = {}
    for collection in collections:
        lengths = _names_by_unique_length(collection)
        for name, sequence in collection.items():
            fits = by_digest.get(sequence.digest, [])
            if not fits and lengths.get(sequence.length) == name:
                same_length = our_lengths.get(sequence.length)
                fits = [same_length] if same_length else []
            found.setdefault(name, set()).update(fits)
    # A name that fits two of our sequences says nothing
    names = {name: fits.pop() for name, fits in found.items() if len(fits) == 1}
    return names | {name: name for name in ours}


def _names_by_unique_length(collection: dict[str, Sequence]) -> dict[int, str]:
    count = Counter(sequence.length for sequence in collection.values())
    return {
        sequence.length: name
        for name, sequence in collection.items()
        if sequence.length >= MIN_LENGTH_TO_MATCH and count[sequence.length] == 1
    }


def prepare_references(
    genome: str,
    fasta: str | Path,
    gtf: str | Path | None,
    references: str | Path,
    collections: Iterable[dict[str, Sequence]],
) -> Path:
    """
    Build the reference files for one genome in ``<references>/<genome>/``.

    Args:
        genome: Genome name, e.g. hg38.
        fasta: Genome sequence, plain or gzipped. Not a hard-masked one, which
            would lower the GC content.
        gtf: Gene annotation, plain or gzipped, or None. Without it, only the
            GC-content reference is built (no TSS distance, no partitions).
        references: Folder with one subfolder per genome.
        collections: Other sequence collections, to learn other names from.

    Returns:
        The folder of this genome.
    """
    folder = Path(references) / genome
    work = Path(references) / f".{genome}.{os.getpid()}.tmp"
    shutil.rmtree(work, ignore_errors=True)  # a crashed run with this PID may leave one
    work.mkdir(parents=True)
    try:
        sequences = write_fab(fasta, work / FASTA_NAME)
        names = match_names(sequences, collections)
        with open(work / NAMES_NAME, "w", encoding="utf-8") as f:
            f.writelines(f"{name}\t{ours}\n" for name, ours in sorted(names.items()))
        genes = skipped = None
        if gtf is not None:
            genes, skipped = _write_gtf(gtf, work / GTF_NAME, names)
            if not genes:  # gtars accepts a GTF without genes, and gives false numbers
                raise ValueError(f"{gtf} has no genes on the sequences of {fasta}")
        _open_references(work, genome)

        manifest = {
            "genome": genome,
            "created": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "fasta": {"path": str(fasta), "sha256": _sha256(fasta)},
            "gtf": (
                {"path": str(gtf), "sha256": _sha256(gtf)} if gtf is not None else None
            ),
            "sequences": len(sequences),
            "names": len(names),
            "genes": genes,
            "genes_on_unknown_sequences": skipped,
            "core_promoter_bp": CORE_PROMOTER_BP,
            "proximal_promoter_bp": PROXIMAL_PROMOTER_BP,
            "gtars": version("gtars"),
        }
        (work / MANIFEST_NAME).write_text(json.dumps(manifest, indent=2) + "\n")

        folder.mkdir(exist_ok=True)
        # Settle the GTF (move the new one, or drop a stale one from an earlier
        # build) before the manifest, and move the manifest last: load_references
        # uses the manifest as the marker that the folder is complete, so a crash
        # must never leave a manifest-complete folder missing its GTF.
        if gtf is not None:
            os.replace(work / GTF_NAME, folder / GTF_NAME)
        else:
            (folder / GTF_NAME).unlink(missing_ok=True)
        os.replace(work / FASTA_NAME, folder / FASTA_NAME)
        os.replace(work / NAMES_NAME, folder / NAMES_NAME)
        os.replace(work / MANIFEST_NAME, folder / MANIFEST_NAME)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return folder


def write_fab(fasta: str | Path, output: Path) -> dict[str, Sequence]:
    """
    Write a genome in the gtars ``.fab`` format, which gtars can read from disk
    without loading it. The gtars Python package has no writer for it.

    Args:
        fasta: Genome sequence, plain or gzipped.
        output: File to write.

    Returns:
        The sequences, by name.
    """
    lengths: dict[str, int] = {}
    hashes = {}
    body = output.with_suffix(".body")
    name = None
    with _open_maybe_gzip(fasta) as src, open(body, "wb") as dst:
        for line in src:
            if line.startswith(b">"):
                name = line[1:].split()[0].decode()
                if name in lengths:
                    raise ValueError(f"{fasta} has two sequences named {name}")
                lengths[name] = 0
                hashes[name] = hashlib.sha512()
            elif name is not None:
                bases = line.rstrip()
                lengths[name] += dst.write(bases)
                hashes[name].update(bases.upper())
    if not lengths:
        raise ValueError(f"{fasta} has no sequences")

    # Magic, version and count; then name length, name, start and length of each
    start = 9 + sum(2 + len(n.encode()) + 16 for n in lengths)
    with open(output, "wb") as dst:
        dst.write(b"GFAB" + struct.pack("<BI", 1, len(lengths)))
        for name, length in lengths.items():
            raw = name.encode()
            dst.write(struct.pack("<H", len(raw)) + raw)
            dst.write(struct.pack("<QQ", start, length))
            start += length
        with open(body, "rb") as src:
            shutil.copyfileobj(src, dst, 16 * 1024 * 1024)
    body.unlink()
    return {
        name: Sequence(
            base64.urlsafe_b64encode(hashes[name].digest()[:24]).decode(), length
        )
        for name, length in lengths.items()
    }


def read_fab_lengths(fab: str | Path) -> dict[str, int]:
    """The length of every sequence in a file that ``write_fab`` made."""
    lengths = {}
    with open(fab, "rb") as src:
        magic, _, count = struct.unpack("<4sBI", src.read(9))
        if magic != b"GFAB":
            raise ValueError(f"{fab} is not a .fab file")
        for _ in range(count):
            (size,) = struct.unpack("<H", src.read(2))
            name = src.read(size).decode()
            _, lengths[name] = struct.unpack("<QQ", src.read(16))
    return lengths


def _write_gtf(gtf: str | Path, output: Path, names: dict[str, str]) -> tuple[int, int]:
    """
    Copy a GTF with our sequence names. Lines on unknown sequences are left out.

    Returns:
        Number of genes written, and number of genes left out.
    """
    table = {name.encode(): ours.encode() for name, ours in names.items()}
    genes = [0, 0]
    with _open_maybe_gzip(gtf) as src, gzip.open(output, "wb") as dst:
        for line in src:
            if line.startswith(b"#") or not line.strip():
                continue
            name, rest = line.split(b"\t", 1)
            known = name in table
            genes[not known] += rest.split(b"\t", 2)[1] == b"gene"
            if known:
                dst.write(table[name] + b"\t" + rest)
    return genes[0], genes[1]


def _open_maybe_gzip(path: str | Path):
    with open(path, "rb") as f:
        zipped = f.read(2) == b"\x1f\x8b"
    return gzip.open(path, "rb") if zipped else open(path, "rb")


def _sha256(path: str | Path) -> str:
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()
