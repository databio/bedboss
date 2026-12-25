"""Files of a whole GEO series have no genome; the records of its samples may."""

import pytest

from bedboss.bbuploader import utils


class FakeProject:
    def __init__(self, *records):
        self.samples = list(records)


class Record(dict):
    to_dict = dict.copy


@pytest.fixture
def geo(monkeypatch):
    def serve(*records):
        project = FakeProject(*(Record(r) for r in records))
        monkeypatch.setattr(utils.peprs.Project, "from_pephub", lambda path: project)

    return serve


def test_reads_the_stated_genomes(geo):
    geo(
        {"genome_build": "GRCh38/hg38"},
        {"sample_data_processing": "Aligned with bowtie2. Assembly: mm10\nPeaks: hg19"},
        {"genome_build": ""},
    )
    assert utils.find_series_assemblies("GSE1") == ["hg38", "mm10"]


def test_unreadable_records_do_not_stop_the_upload(monkeypatch):
    def fail(path):
        raise RuntimeError("404")

    monkeypatch.setattr(utils.peprs.Project, "from_pephub", fail)
    assert utils.find_series_assemblies("GSE1") == []
