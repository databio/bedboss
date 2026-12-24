"""Which genome name a BED file gets. The submitted names are real ones from GEO."""

import pytest

from bedboss.genome_names import choose_genome


@pytest.mark.parametrize(
    "submitted, species, predicted, expected",
    [
        # Human and mouse: the fit decides, then the submitted name
        ("hg19", "Homo sapiens", "hg38", "hg38"),
        ("hg19", "Homo sapiens", None, "hg19"),
        ("mm10 (GRCm38)", "Mus musculus", None, "mm10"),
        ("", "Homo sapiens", "hg38", "hg38"),
        ("", None, "hg38", "hg38"),
        ("GRCh37", None, None, "hg19"),
        ("mm39", "Mus", None, "mm39"),
        ("hg38, dm6 spike-in", "Homo sapiens", None, "hg38"),
        ("dm6", "Homo sapiens", "hg38", "hg38"),
        # Other species: a fit to a human or mouse reference must not win
        ("tair10", "Arabidopsis thaliana", "hg18", "tair10"),
        ("rn6", "Rattus norvegicus", "mm10", "rn6"),
        ("", "Rattus norvegicus", "mm10", "undefined"),
        ("mm10", "Petunia x hybrida", None, "undefined"),
        ("hg19", "Pan troglodytes", "hg19", "hg19"),
        ("rhemac10", "Chlorocebus pygerythrus", None, "rhemac10"),
        # No species, or one that does not name an animal or plant
        ("rn6", None, None, "rn6"),
        ("", "Human immunodeficiency virus 1", "hg38", "hg38"),
        ("", "synthetic construct", "hg38", "hg38"),
        # Several genomes: the species picks one
        ("galgal6,susscr11,bostau9", "Gallus gallus", None, "galgal6"),
        ("galgal6,susscr11,bostau9", "Sus scrofa", None, "susscr11"),
        ("galgal6,susscr11,bostau9", "Bos taurus", None, "bostau9"),
        ("mmul_8.0.1, rn6, mm10", "Macaca mulatta", "mm10", "rhemac8"),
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
def test_choose_genome(submitted, species, predicted, expected):
    genome = choose_genome(submitted, species, predicted)
    assert genome == expected
    # The uploader and the pipeline both ask, one after the other
    assert choose_genome(genome, species, predicted) == expected
