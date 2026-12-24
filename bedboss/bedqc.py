from gtars.models import RegionSet

from bedboss.exceptions import QualityException


def refuse_swapped_regions(regions: RegionSet) -> None:
    """
    Raise if a region starts after its end. That is not a valid BED file.

    gtars reads the width of such a region as about 4.3 billion bp, which makes
    the statistics and plots of the whole file wrong.

    Args:
        regions: Regions of the file.

    Raises:
        QualityException: If there is such a region. The message has the first one.
    """
    if len(regions) == 0:
        return
    # Fast for a normal file, where no region is wider than its last position
    if max(regions.widths()) <= max(regions.get_max_end_per_chr().values()):
        return
    swapped = [r for r in regions if r.start > r.end]
    if swapped:
        first = swapped[0]
        raise QualityException(
            f"Invalid BED file: the start is after the end in {len(swapped)} of "
            f"{len(regions)} regions, first in {first.chr}:{first.start}-{first.end}."
        )
