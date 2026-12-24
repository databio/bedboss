"""
Decide which genome name a BED file gets.

Three things can tell: the name it was submitted with, the species of its sample,
and the reference its chromosomes fit. BEDbase compares files with human and mouse
references only, and most animals and plants have a chr1 to chr5 that fits inside
the human ones, so a fit says little about a file of another species.
"""

import re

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
    "pantro3": ("pan troglodytes", r"pantro2\.1\.3"),
    "pantro4": ("pan troglodytes", r"pantro2\.1\.4"),
    "pantro5": ("pan troglodytes", r"pan[ _]tro[ _]3\.0"),
    "pantro6": ("pan troglodytes", r"clint[ _]ptrv2"),
    "nleu3": ("nomascus", r"nleu3\.0"),
    "canfam3": ("canis", r"canfam[ _]?3\.1"),
    "mondom5": ("monodelphis", r"mondom5"),
    "orylat2": ("oryzias", r"orylat2"),
    "dm3": ("drosophila melanogaster", r"bdgp5|dmel[ _]?r5(\.\d+)?"),
    "dm6": ("drosophila melanogaster", r"bdgp6|dmel[ _]?r6(\.\d+)?"),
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
    predicted: str | None = None,
) -> str:
    """
    Decide the genome name of a file.

    The result can be passed in again as ``submitted`` and does not change.

    Args:
        submitted: Genome name as submitted.
        species: Species of the sample, if known.
        predicted: Human or mouse genome that the file fits, from
            ``ReferenceValidator.predict``.

    Returns:
        Genome name, or ``undefined`` if nothing tells it.
    """
    species = (species or "").strip().lower()
    other_species = is_other_species(species)
    named = find_assemblies(submitted)
    # "galgal6,susscr11,bostau9" describes a whole study; this sample is one of them
    of_species = [n for n in named if species and re.search(ASSEMBLIES[n][0], species)]
    choice = of_species or named
    only = choice[0] if len(choice) == 1 else None

    if only and ASSEMBLIES[only][0] not in (HUMAN, MOUSE):
        # The references cannot confirm or refute it. Human and mouse samples are
        # the exception: they do have references.
        if other_species or not predicted:
            return only
    if predicted and (not other_species or predicted in named):
        return predicted
    if only and not other_species:
        return only
    if named:
        return UNDEFINED_REFERENCE_GENOME

    # An assembly that is not in the list, or a digest. All have a digit, and a
    # longer text is a sentence about the methods.
    submitted = submitted.lower() if isinstance(submitted, str) else ""
    submitted = " ".join(submitted.split())  # GEO has no-break spaces
    if 10 < len(submitted) <= 40 and re.search(r"\d", submitted):
        if not re.search(TOOLS, submitted):
            return submitted
    return UNDEFINED_REFERENCE_GENOME
