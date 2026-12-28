"""Which genome name a BED file gets. The submitted names are real ones from GEO."""

import pytest

from bedboss.genome_names import (
    choose_genome,
    find_in_file_name,
    fitting_assemblies,
)

# Largest region end per chromosome. Each fits the assemblies in its name, and no
# other of the species.
HG38 = {"chr1": 248_945_000, "chr9": 138_334_000, "chr18": 80_260_000}
HG19 = {"chr1": 249_239_000, "chr9": 141_071_000, "chr18": 78_010_000}
HG19_OR_HG38 = {"chr1": 248_000_000, "chr19": 58_600_000, "chr17": 81_000_000}
MM10 = {"1": 195_471_900, "X": 171_031_000, "GL456210.1": 100}
RN6 = {"chr1": 282_763_000, "chrX": 159_970_000}
CE10_OR_CE11 = {"I": 15_072_000, "X": 17_718_000}
PAST_EVERY_END = {"chr1": 500_000_000}


@pytest.mark.parametrize(
    "submitted, species, max_ends, expected",
    [
        # assembly_sizes.json was removed, so there is no chromosome-fit here any
        # more: choose_genome names a file from its submitted name + species
        # only. Cases that used to be decided by the fit (max_ends) now follow
        # the name. In the full pipeline, fit-based identification is done by the
        # reference-genome validator against every refgenie genome instead.

        # Human and mouse: named from the submitted name; max_ends no longer used
        ("hg19", "Homo sapiens", HG38, "hg19"),  # was "hg38" via fit
        ("hg19", "Homo sapiens", None, "hg19"),
        ("mm10 (GRCm38)", "Mus musculus", None, "mm10"),
        ("", "Homo sapiens", HG38, "undefined"),  # was "hg38" via fit
        ("", None, HG38, "undefined"),  # was "hg38" via fit
        ("GRCh37", None, None, "hg19"),
        ("mm39", "Mus", None, "mm39"),
        ("hg38, dm6 spike-in", "Homo sapiens", None, "hg38"),
        ("dm6", "Homo sapiens", HG38, "dm6"),  # was "hg38" via fit
        ("", "Mus musculus", MM10, "undefined"),  # was "mm10" via fit
        # A single submitted name is used; several names with nothing to
        # disambiguate them -> undefined
        ("hg19", "Homo sapiens", HG19_OR_HG38, "hg19"),
        ("hg19; hg18", "Homo sapiens", HG19_OR_HG38, "undefined"),  # was "hg19"
        ("", "Homo sapiens", HG19_OR_HG38, "undefined"),
        ("hg18", "Homo sapiens", HG19_OR_HG38, "hg18"),  # was "undefined"
        # Only the submitted name is used now
        ("hg19", "Homo sapiens", PAST_EVERY_END, "hg19"),
        ("", "Homo sapiens", PAST_EVERY_END, "undefined"),
        # There are no chromosome lengths for these
        ("t2t-chm13v2.0", "Homo sapiens", HG19, "hs1"),
        ("tair9", "Arabidopsis thaliana", {"Chr1": 30_400_000}, "tair9"),
        # Other species: named from the submitted name; chromosome fit and the
        # "a mouse name on a plant sample must lose" safeguard are gone
        ("", "Rattus norvegicus", RN6, "undefined"),  # was "rn6" via fit
        ("", "Zea mays", {"chr1": 300_000_000}, "undefined"),
        ("ce10", "Caenorhabditis elegans", CE10_OR_CE11, "ce10"),
        ("", "Caenorhabditis elegans", CE10_OR_CE11, "undefined"),
        ("rn6 own build 2.0", "Rattus norvegicus", RN6, "rn6"),
        ("grcr8 with changes", "Rattus norvegicus", RN6, "grcr8 with changes"),
        ("mm10", "Petunia x hybrida", None, "mm10"),  # was "undefined" (safeguard gone)
        ("hg19", "Pan troglodytes", HG19, "hg19"),
        ("rhemac10", "Chlorocebus pygerythrus", None, "rhemac10"),
        # No species, or one that does not name an animal or plant
        ("rn6", None, None, "rn6"),
        ("", "Human immunodeficiency virus 1", HG38, "undefined"),  # was "hg38" via fit
        ("", "synthetic construct", HG38, "undefined"),  # was "hg38" via fit
        # Several genomes: the species picks one
        ("galgal6,susscr11,bostau9", "Gallus gallus", None, "galgal6"),
        ("galgal6,susscr11,bostau9", "Sus scrofa", None, "susscr11"),
        ("galgal6,susscr11,bostau9", "Bos taurus", None, "bostau9"),
        ("mmul_8.0.1, rn6, mm10", "Macaca mulatta", MM10, "rhemac8"),
        ("mmul_8.0.1, rn6, mm10", "Macaca mulatta", None, "rhemac8"),
        (
            "pantro3 and rhemac2 (and hg19 for h_input)",
            "Pan troglodytes",
            None,
            "pantro3",
        ),
        ("mm10mondom5galgal5", "Gallus gallus", None, "galgal5"),
        ("hg19 for human, mm10 for mourse, rn6 for rat.", "Rattus", None, "rn6"),
        ("hg19; mm10", None, None, "undefined"),
        # Other ways to write a name
        ("zebrafish september 2014 (grcz10/danrer10)", "Danio rerio", None, "danrer10"),
        ("rnor 6.0", "Rattus norvegicus", None, "rn6"),
        ("rattus_norvegicus.rnor_6.0.89.chr", "Rattus norvegicus", None, "rn6"),
        ("grch37bostau7", "Bos taurus", None, "bostau7"),
        ("umd3.1", "Bos taurus", None, "bostau6"),
        ("umd 3.1.1", "Bos taurus", None, "bostau8"),
        ("susscr11.1", "Sus scrofa", None, "susscr11"),
        ("susscrofa11.1", "Sus scrofa", None, "susscr11"),
        ("araport 11", "Arabidopsis thaliana", None, "tair10"),
        ("dmel r6.01", "Drosophila melanogaster", None, "dm6"),
        # Not in the list
        ("sollycm82_v1.0", "Solanum lycopersicum", None, "sollycm82_v1.0"),
        ("osativa\xa0v.7 genome", "Oryza sativa", None, "osativa v.7 genome"),
        ("genome sources;", "Arabidopsis thaliana", None, "undefined"),
        (
            "bigwig files were generated using bamcoverage(v3.3.1); scores",
            "Macaca mulatta",
            None,
            "undefined",
        ),
        ("deeptools (v3.3.0)", "Rattus norvegicus", None, "undefined"),
        ("abc1", None, None, "undefined"),
        (None, None, None, "undefined"),
    ],
)
def test_choose_genome(submitted, species, max_ends, expected):
    genome = choose_genome(submitted, species, max_ends)
    assert genome == expected
    # The uploader and the pipeline both ask, one after the other
    assert choose_genome(genome, species, max_ends) == expected


def test_study_names_need_the_fit_that_was_removed():
    # ``study`` names only counted when the file fit one of them. With the
    # bundled chrom sizes gone there is no fit, so study names never apply and
    # only the submitted name is used.
    human = "Homo sapiens"
    assert choose_genome("", human, HG19_OR_HG38, ["hg38", "mm10"]) == "undefined"
    assert choose_genome("", human, HG19_OR_HG38, ["hg19", "hg38"]) == "undefined"
    assert choose_genome("hg19", human, HG19_OR_HG38, ["hg38"]) == "hg19"
    assert choose_genome("", human, HG19, ["hg38"]) == "undefined"
    assert choose_genome("", human, PAST_EVERY_END, ["hg38"]) == "undefined"


def test_fitting_assemblies_is_empty_without_bundled_sizes():
    # assembly_sizes.json was removed, so there are no lengths to fit against:
    # fitting_assemblies always returns []. Fit-based identification now comes
    # from the reference-genome validator (against every refgenie genome).
    human = "Homo sapiens"
    assert fitting_assemblies(HG19_OR_HG38, human) == []
    assert fitting_assemblies({"NC_000001.11": 100}, human) == []
    assert fitting_assemblies({"scaffold_7": 100}, human) == []


@pytest.mark.parametrize(
    "file_name, species, expected",
    [
        ("GSE1_H3K4me3_hg19_peaks.bed.gz", "Homo sapiens", "hg19"),
        ("GSM2_ATAC.GRCh38.p13.narrowPeak.gz", "Homo sapiens", "hg38"),
        ("GSE3_hg19_liftover_to_hg38.bed.gz", "Homo sapiens", None),
        ("GSE4_Gal4_ChIP.bed.gz", "Saccharomyces cerevisiae", None),
        ("GSE5_mm10_peaks.bed.gz", "", None),
        (None, "Homo sapiens", None),
    ],
)
def test_find_in_file_name(file_name, species, expected):
    assert find_in_file_name(file_name, species) == expected
