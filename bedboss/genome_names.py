"""
Decide which genome name a BED file gets.

Three things can tell: the name it was submitted with, the species of its sample,
and its chromosomes. A file cannot be on an assembly if it uses a chromosome that
the assembly does not have, or has a region past the end of one. That often leaves
a single assembly of the species. When it leaves several, the submitted name picks
one of them.
"""

import re
from collections.abc import Iterable
from functools import cache

from bedboss.const import UNDEFINED_REFERENCE_GENOME

HUMAN = r"\bhomo\b|\bhuman\b"
MOUSE = r"\bmus\b|\bmouse\b"
# These do not say which animal or plant the genome is from
NO_SPECIES = r"virus|synthetic|metagenome|unidentified|undefined"

# Programs whose version number would look like a genome name
TOOLS = r"deeptools|bamcoverage|bowtie|macs"

# Name in BEDbase: (species, other ways to write it). Lower case. UCSC names,
# because BEDbase already uses them for human and mouse.
ASSEMBLIES = {
    "hg18": (HUMAN, r"ncbi[ _]?36"),
    "hg19": (HUMAN, r"grch37|hs37d5"),
    "hg38": (HUMAN, r"grch38"),
    "hs1": (HUMAN, r"(t2t[ _-]?)?chm13(?![ _-]?v?1)([ _-]?v?2(\.0)?)?"),
    "mm9": (MOUSE, r"grcm37|ncbim37"),
    "mm10": (MOUSE, r"grcm38"),
    "mm39": (MOUSE, r"grcm39"),
    "rn4": ("rattus", r"rgsc[ _]?v?3\.4"),
    "rn5": ("rattus", r"rnor[ _]?5(\.0)?"),
    "rn6": ("rattus", r"rnor[ _]?6(\.0(\.\d+)?)?"),
    "rn7": ("rattus", r"mratbn7(\.2)?"),
    "danrer6": ("danio rerio", r"zv8"),
    "danrer7": ("danio rerio", r"zv9"),
    "danrer10": ("danio rerio", r"grcz10|zv10"),
    "danrer11": ("danio rerio", r"grcz\.?11"),
    "susscr2": ("sus scrofa", r"s(us)?[ _]?scrofa[ _]?9\.2"),
    "susscr3": ("sus scrofa", r"s(us)?[ _]?scrofa[ _]?10\.2"),
    "susscr11": ("sus scrofa", r"s(us)?[ _]?scrofa[ _]?11(\.1)?|susscr11\.1"),
    "bostau4": ("bos taurus", r"btau[ _]?4\.0"),
    "bostau6": ("bos taurus", r"umd[ _]?3\.1"),
    "bostau7": ("bos taurus", r"btau[ _]?4\.6\.1"),
    "bostau8": ("bos taurus", r"umd[ _]?3\.1\.1"),
    "bostau9": ("bos taurus", r"ars-ucd1\.2|bt9"),
    "galgal3": ("gallus gallus", r"gg3|gal3"),
    "galgal4": ("gallus gallus", r"gg4|gal4|gallus[ _]gallus-4(\.0)?"),
    "galgal5": ("gallus gallus", r"gg5|gal5|gallus[ _]gallus-5(\.0)?"),
    "galgal6": ("gallus gallus", r"gg6|gal6|grcg6a"),
    "rhemac2": ("macaca mulatta", r"mmul[ _]?051212"),
    "rhemac3": ("macaca mulatta", r"rhemac3"),
    "rhemac8": ("macaca mulatta", r"mmul[ _]?8(\.0\.1)?"),
    "rhemac10": ("macaca mulatta", r"mmul[ _]?10"),
    "macfas5": ("macaca fascicularis", r"macaca[ _]fascicularis[ _]5\.0"),
    "macfas6": ("macaca fascicularis", r"mfa1912rksv2"),
    "caljac3": ("callithrix jacchus", r"caljac3\.2"),
    "caljac4": ("callithrix jacchus", r"caljac4"),
    "chlsab2": ("chlorocebus", r"chlsab1\.1"),
    "pantro2": ("pan troglodytes", r"pantro2"),
    "pantro3": ("pan troglodytes", r"pantro2\.1\.3"),
    "pantro4": ("pan troglodytes", r"pantro2\.1\.4"),
    "pantro5": ("pan troglodytes", r"pan[ _]tro[ _]3\.0"),
    "pantro6": ("pan troglodytes", r"clint[ _]ptrv2"),
    "nleu3": ("nomascus", r"nleu3\.0"),
    "canfam2": ("canis", r"broadd2"),
    "canfam3": ("canis", r"canfam[ _]?3\.1"),
    "canfam4": ("canis", r"uu_cfam_gsd_1\.0"),
    "mondom5": ("monodelphis", r"mondom5"),
    "orylat2": ("oryzias", r"orylat2"),
    "dm3": ("drosophila melanogaster", r"bdgp5|dmel[ _]?r5(\.\d+)?"),
    "dm6": ("drosophila melanogaster", r"bdgp6|dmel[ _]?r6(\.\d+)?"),
    "ce6": ("caenorhabditis elegans", r"ws190"),
    "ce10": ("caenorhabditis elegans", r"wbcel215"),
    "ce11": ("caenorhabditis elegans", r"wbcel235"),
    "saccer1": ("saccharomyces cerevisiae", r"saccer1"),
    "saccer2": ("saccharomyces cerevisiae", r"saccer2"),
    "saccer3": ("saccharomyces cerevisiae", r"r64(-\d-\d)?"),
    "tair9": ("arabidopsis", r"tair[ _]?9"),
    # Araport11 is an annotation of the TAIR10 sequence
    "tair10": ("arabidopsis", r"araport[ _]?11|tair[ _]?10(\.1)?"),
}
_PATTERNS = {
    # Submitters also write names without a space: "mm10galgal6"
    name: re.compile(rf"(?<![a-z])({name}|{aliases})(?!\.?\d)")
    for name, (_, aliases) in ASSEMBLIES.items()
}
# "r64" also occurs inside other names
_PATTERNS["saccer3"] = re.compile(
    r"(?<![a-z])saccer3(?!\d)|(?<![a-z0-9])r64(?!\d)",
)


def find_assemblies(text: str | None) -> list[str]:
    """
    List the assemblies that a submitted genome name mentions.

    Args:
        text: Genome name as submitted, e.g. ``mm10 (GRCm38)``.

    Returns:
        Their names in BEDbase, each once.
    """
    text = text.lower() if isinstance(text, str) else ""
    return [name for name, pattern in _PATTERNS.items() if pattern.search(text)]


def _is_from(name: str, species: str) -> bool:
    """Whether the assembly is one of this species (lower case)."""
    return bool(species) and bool(re.search(ASSEMBLIES[name][0], species))


def find_in_file_name(file_name: str | None, species: str | None) -> str | None:
    """
    Read the genome from a file name such as ``GSE1_H3K4me3_hg19_peaks.bed.gz``.

    Args:
        file_name: Name of the file.
        species: Species of the sample. Without it a name proves little: ``gal4``
            is a chicken genome and also a yeast protein.

    Returns:
        The assembly, or None if the name does not mention exactly one of the species.
    """
    file_name = file_name or ""
    species = (species or "").strip().lower()
    named = {
        *find_assemblies(file_name),
        *find_assemblies(re.sub(r"[_\-.]+", " ", file_name)),
    }
    named = [name for name in named if _is_from(name, species)]
    return named[0] if len(named) == 1 else None


@cache
def _assembly_sizes() -> dict[str, dict[str, int]]:
    """
    Chromosome lengths of the assemblies, by the names ``_chromosome`` gives.

    Empty: the bundled ``assembly_sizes.json`` was removed in favour of refgenie
    as the single source of reference-genome data. Without it there is no
    chromosome-fit cross-check here, so ``choose_genome`` names a file from its
    submitted name + species only; fit-based identification now comes from the
    reference-genome validator, which compares the file against every refgenie
    genome. See the TODO in ``refgenome_validator/const.py`` for the assemblies
    that still need adding to refgenie before they can be identified again.
    """
    return {}


def _chromosome(name: str) -> str:
    """One spelling for ``chr1`` and ``1``, and for ``chrM`` and ``MT``."""
    name = re.sub(r"^chr(?=.)", "", name.lower())
    if name in ("m", "mito", "mtdna", "mitochondrion_genome", "mitochondrial"):
        return "mt"
    return name


def fitting_assemblies(
    max_ends: dict[str, int],
    species: str | None = None,
    named: Iterable[str] = (),
) -> list[str]:
    """
    List the assemblies that a BED file can be on.

    Args:
        max_ends: Largest region end on each chromosome of the file.
        species: Species of the sample. Only its assemblies are tried, or all of
            them if it is not known.
        named: Assemblies to try as well, of any species.

    Returns:
        The assemblies that have all chromosomes of the file, without a region
        past the end of one. Names that no tried assembly has, such as
        ``chrUn_KI270742v1``, are left out of account.
    """
    species = (species or "").strip().lower()
    known = species and not re.search(NO_SPECIES, species)
    sizes = {
        name: lengths
        for name, lengths in _assembly_sizes().items()
        if not known or name in named or _is_from(name, species)
    }
    ends = {}
    for chromosome, end in max_ends.items():
        chromosome = _chromosome(chromosome)
        if any(chromosome in lengths for lengths in sizes.values()):
            ends[chromosome] = max(end, ends.get(chromosome, 0))
    if not ends:
        return []
    # Some programs widen regions a little past the end of a chromosome
    for margin in (0, 1000):
        fits = [
            name
            for name, lengths in sizes.items()
            if all(
                end <= lengths.get(c, -margin - 1) + margin for c, end in ends.items()
            )
        ]
        if fits:
            return fits
    return []


def is_other_species(species: str | None) -> bool:
    """
    Whether the species is known and is neither human nor mouse.

    Args:
        species: Species of the sample, e.g. ``Sus scrofa``.

    Returns:
        False if there is no species, or if it does not name an animal or plant.
    """
    species = (species or "").strip().lower()
    return bool(species) and not re.search(
        f"{HUMAN}|{MOUSE}|{NO_SPECIES}",
        species,
    )


def choose_genome(
    submitted: str | None,
    species: str | None = None,
    max_ends: dict[str, int] | None = None,
    study: Iterable[str] = (),
) -> str:
    """
    Decide the genome name of a file.

    The result can be passed in again as ``submitted`` and does not change.

    Args:
        submitted: Genome name as submitted.
        species: Species of the sample, if known.
        max_ends: Largest region end on each chromosome of the file. Without it,
            only the submitted name and the species count.
        study: Assemblies that the records of the whole study mention. One counts
            only if the file fits it, and if ``submitted`` does not decide.

    Returns:
        Genome name, or ``undefined`` if nothing tells it.
    """
    species = (species or "").strip().lower()
    other_species = is_other_species(species)
    named = find_assemblies(submitted)
    # "galgal6,susscr11,bostau9" describes a whole study; this sample is one of them
    named = [name for name in named if _is_from(name, species)] or named
    only = named[0] if len(named) == 1 else None

    # An assembly that is not in the list, or a digest. All have a digit, and a
    # longer text is a sentence about the methods.
    text = submitted.lower() if isinstance(submitted, str) else ""
    text = " ".join(text.split())  # GEO has no-break spaces
    unlisted = (
        not named
        and len(text) <= 40
        and re.search(r"\d", text)
        and not re.search(TOOLS, text)
    )

    if only and only not in _assembly_sizes():
        return only  # there is nothing to compare the file with
    fits = fitting_assemblies(max_ends, species, named) if max_ends else []
    if len(fits) == 1 and not (unlisted and other_species):
        return fits[0]
    if fits:
        for names in (named, study):
            possible = {name for name in names if name in fits}
            if len(possible) == 1:
                return possible.pop()
    elif only and not (other_species and ASSEMBLIES[only][0] in (HUMAN, MOUSE)):
        return only
    if unlisted and len(text) > 10:
        return text
    return UNDEFINED_REFERENCE_GENOME
