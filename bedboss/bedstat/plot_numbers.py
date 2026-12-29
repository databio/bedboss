"""
The numbers behind the plots of a BED file: a few KB, however large the file is.

The website draws its plots from these, so nobody has to download a BED file to
see them. The format is by Sam Park (PR #153): bedbase-ui draws it, and bbconf
averages it over the files of a BEDset.
"""

import math
from collections import Counter

import numpy as np
from gtars.genomic_distributions import calc_expected_partitions
from gtars.models import RegionSet

# Bins on the longest chromosome. Shorter ones get fewer, of the same width.
POSITION_BINS = 100
WIDTH_BINS = 50
CURVE_POINTS = 128
CURVE_SAMPLES = 5000
TSS_BINS = 100
TSS_RANGE = 100_000
# A genome can have thousands of small sequences. Keep those with the most regions.
MAX_SEQUENCES = 50


def plot_numbers(
    regions: RegionSet,
    chrom_sizes: dict[str, int] | None = None,
    partitions: object = None,
    tss_distances: list[float] | None = None,
) -> dict:
    """
    Calculate the numbers for the plots of one BED file.

    Without the last three arguments, only the plots that need no reference
    genome are included.

    Args:
        regions: The regions, with our chromosome names.
        chrom_sizes: Lengths of the main chromosomes of the reference genome.
        partitions: Its gtars partition list.
        tss_distances: Signed distance of each region to the nearest TSS.

    Returns:
        What to add to ``bed_stats.distributions``.
    """
    counts = Counter(
        {
            name: stats.number_of_regions
            for name, stats in regions.chromosome_statistics().items()
        }
    )
    # By name when they tie, so that the same file always gives the same numbers
    most_first = sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    shown = dict(most_first[:MAX_SEQUENCES])
    numbers = {
        "sequences": len(counts),
        "chromosome_stats": {
            name: {"chromosome": name, "number_of_regions": count}
            for name, count in shown.items()
        },
        "widths": width_histogram(regions.widths()),
        "neighbor_distances": log_density(regions.neighbor_distances()),
    }
    if chrom_sizes is None:
        # The bins depend on the last region of the file, so they must not be
        # averaged over files. bbconf averages everything called region_distribution.
        numbers["bin_width"] = _bin_width(regions.get_max_end_per_chr())
        numbers["region_distribution_own_bins"] = position_counts(regions, shown)
        return {"distributions": numbers}

    numbers["bin_width"] = _bin_width(chrom_sizes)
    numbers["region_distribution"] = position_counts(regions, shown, chrom_sizes)
    # TSS distances and partitions come from the GTF; without it they are left out.
    if tss_distances is not None:
        numbers["tss_distances"] = tss_histogram(tss_distances)
    result = {"distributions": numbers}
    if partitions is not None:
        result["expected_partitions"] = {
            "rows": expected_partitions(regions, partitions, chrom_sizes)
        }
    return result


def width_histogram(widths: list[int]) -> dict:
    """Histogram up to the 99th percentile; ``overflow`` counts the wider regions."""
    values = np.sort(np.asarray(widths, dtype=np.int64))
    low, high = int(values[0]), int(values[int((len(values) - 1) * 0.99)])
    # Widths are whole numbers, so a bin is never narrower than 1 bp
    bins = min(WIDTH_BINS, high - low + 1)
    inside = values[values <= high]
    counts, _ = np.histogram(inside, bins=bins, range=(low, high + 1))
    return {
        "x_min": low,
        "x_max": high + 1,
        "bins": bins,
        "counts": counts.tolist(),
        "total": len(values),
        "overflow": len(values) - len(inside),
    }


def log_density(distances: list[float]) -> dict | None:
    """Smooth curve of log10 of the distances. Zero (touching regions) has no log."""
    values = np.asarray(distances, dtype=np.float64)
    values = np.sort(np.log10(values[values > 0]))
    n = len(values)
    if n < 2:
        return None
    # Silverman's rule
    spread = float(np.std(values))
    q1, q3 = np.percentile(values, [25, 75])
    if q3 > q1:
        spread = min(spread, float(q3 - q1) / 1.34)
    width = 0.9 * spread * n**-0.2
    # Never narrower than the space between two points, or a peak could fall
    # between them. The range is that of the values and 3 widths on both sides.
    span = float(values[-1] - values[0])
    width = max(width, span / (CURVE_POINTS - 7), 0.01)
    x = np.linspace(values[0] - 3 * width, values[-1] + 3 * width, CURVE_POINTS)
    # Evenly spaced picks from the sorted values keep the shape
    picks = np.linspace(0, n - 1, min(n, CURVE_SAMPLES)).astype(int)
    z = (x[:, None] - values[picks][None, :]) / width
    density = np.exp(-0.5 * z**2).mean(axis=1) / (width * math.sqrt(2 * math.pi))
    return {
        "x_min": round(float(x[0]), 4),
        "x_max": round(float(x[-1]), 4),
        "n": CURVE_POINTS,
        "densities": [round(d, 4) for d in density.tolist()],
    }


def _bin_width(lengths: dict[str, int]) -> int:
    """The bin width that gtars uses, in bp."""
    return max(1, max(lengths.values()) // POSITION_BINS)


def position_counts(
    regions: RegionSet,
    shown: dict[str, int],
    chrom_sizes: dict[str, int] | None = None,
) -> dict[str, list[int]]:
    """Number of regions in each bin along the chromosomes."""
    counts: dict[str, dict[int, int]] = {}
    for part in regions.distribution(POSITION_BINS, chrom_sizes):
        if part["chr"] in shown:
            counts.setdefault(part["chr"], {})[part["rid"]] = part["n"]
    result = {}
    for name, by_bin in counts.items():
        length = max(by_bin) + 1
        if chrom_sizes:
            # The same length for every file, so that files can be averaged. The
            # last bin of a chromosome is rarely a full one, but it counts.
            last = (chrom_sizes[name] - 1) // _bin_width(chrom_sizes)
            length = min(last + 1, POSITION_BINS)
        result[name] = [by_bin.get(i, 0) for i in range(length)]
    return result


def tss_histogram(distances: list[float]) -> dict | None:
    """Histogram from -100 kb (upstream) to +100 kb. ``total`` counts all distances."""
    if not distances:
        return None
    counts, _ = np.histogram(distances, bins=TSS_BINS, range=(-TSS_RANGE, TSS_RANGE))
    return {
        "x_min": -TSS_RANGE,
        "x_max": TSS_RANGE,
        "bins": TSS_BINS,
        "counts": counts.tolist(),
        "total": len(distances),
    }


def expected_partitions(
    regions: RegionSet, partitions: object, chrom_sizes: dict[str, int]
) -> list[dict]:
    """
    Observed and expected number of regions in each part of the genome.

    A part without any region is left out: its logarithm is not a number, which
    JSON can't store.
    """
    table = calc_expected_partitions(regions, partitions, chrom_sizes)
    return [
        {
            "partition": name,
            "observed": int(observed),
            "expected": round(expected, 1),
            "log10_oe": round(log10_oe, 4),
            "chi_sq_pval": float(f"{pvalue:.3g}"),
        }
        for name, observed, expected, log10_oe, pvalue in zip(
            table["partition"],
            table["observed"],
            table["expected"],
            table["log10OE"],
            table["pvalue"],
        )
        if math.isfinite(log10_oe) and math.isfinite(pvalue)
    ]
