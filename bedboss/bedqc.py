from gtars.models import RegionSet

from bedboss.const import MAX_REGION_WIDTH
from bedboss.exceptions import QualityException


def refuse_impossible_regions(regions: RegionSet) -> None:
    """
    Raise if a region starts after its end, or is wider than MAX_REGION_WIDTH.

    One such region makes the mean width and the plots of the whole file wrong.

    Args:
        regions: Regions of the file.

    Raises:
        QualityException: If there is such a region.
    """
    # gtars has no negative numbers: if the start is after the end, the width
    # wraps around to about 4.3 billion, so this finds those regions too
    widest = max(regions.widths(), default=0)
    if widest <= MAX_REGION_WIDTH:
        return
    swapped = [r for r in regions if r.start > r.end]
    if swapped:
        first = swapped[0]
        raise QualityException(
            f"Invalid BED file: the start is after the end in {len(swapped)} of "
            f"{len(regions)} regions, first in {first.chr}:{first.start}-{first.end}."
        )
    raise QualityException(
        f"A region is {widest:,} bp wide. The maximum is {MAX_REGION_WIDTH:,} bp."
    )
