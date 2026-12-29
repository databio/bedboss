"""Fill-stats: wrong numbers or lost files that nobody would notice. No server."""

import gzip
import json

import pytest
from bbconf import bulk
from bbconf.models.bed_models import BedStatsModel
from geniml.bbclient import BBClient
from sqlalchemy import JSON

from bedboss.bedmaker import bedmaker
from bedboss.bedstat import gtars_stats, plot_numbers
from bedboss.bedstat.bedstat import bedstat
from bedboss.exceptions import QualityException
from bedboss.scripts import fill_stats

# One gene on the + strand of chr1, 5000-7999 (1-based GTF: 5001-8000), with
# exons 5000-5500 and 7000-8000, whose outer ends are UTRs. chr2 has no genes.
GTF = "".join(
    f'chr1\ttest\t{feature}\t{start}\t{end}\t.\t+\t.\tgene_id "g1"; '
    'transcript_id "t1"; gene_name "G1"; gene_type "protein_coding"; '
    'transcript_type "protein_coding"; gene_biotype "protein_coding";\n'
    for feature, start, end in [
        ("gene", 5001, 8000),
        ("transcript", 5001, 8000),
        ("exon", 5001, 5500),
        ("exon", 7001, 8000),
        ("five_prime_utr", 5001, 5050),
        ("three_prime_utr", 7801, 8000),
    ]
)

# Midpoint distances to the TSS at 5000 are worked out from these positions
BED = [
    ("chr1", 4900, 4920),  # 100 bp or less upstream: core promoter
    ("chr1", 4840, 4860),  # 150 bp upstream: proximal, not core
    ("chr1", 5100, 5200),  # exon
    ("chr1", 6000, 6100),  # intron
    ("chr1", 7850, 7950),  # 3' UTR
    ("chr2", 100, 200),  # no genes here: intergenic, no TSS distance
]


@pytest.fixture(scope="module")
def references(tmp_path_factory):
    folder = tmp_path_factory.mktemp("refs")
    # chr1 is all A except 6000-6050, which is G; chr2 is all C
    chr1 = "A" * 6000 + "G" * 50 + "a" * 3950
    fasta = folder / "genome.fa.gz"
    with gzip.open(fasta, "wt") as f:
        for name, seq in (("chr1 extra words", chr1), ("chr2", "C" * 1000)):
            f.write(f">{name}\n")
            f.writelines(seq[i : i + 60] + "\n" for i in range(0, len(seq), 60))
    gtf = folder / "genes.gtf"
    gtf.write_text(GTF)
    ours = gtars_stats.write_fab(fasta, folder / "digests.fab")
    other = gtars_stats.Sequence("different", 1000)
    collections = [
        {"1": ours["chr1"], "2": ours["chr2"], "both": ours["chr1"]},
        # Another genome: here "2" is a different sequence, "both" is unclear
        {"2": other, "both": ours["chr2"], "X": other},
    ]
    gtars_stats.prepare_references(
        "test1", fasta, gtf, folder / "references", collections
    )
    return folder / "references"


def _write_bed(cache, bed_id, regions):
    path = cache / bed_id[0] / bed_id[1] / f"{bed_id}.bed.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt") as f:
        f.writelines("\t".join(map(str, r)) + "\n" for r in regions)


def _results(out):
    return {r["id"]: r for r in fill_stats.read_jsonl(out.glob("results-*.jsonl"))}


def test_sequences_are_matched_by_digest(references, tmp_path):
    fasta = tmp_path / "acgt.fa"
    fasta.write_text(">s\nAC\ngt\n")
    # The example value of the refget standard
    digests = gtars_stats.write_fab(fasta, tmp_path / "acgt.fab")
    assert digests == {"s": ("aKF498dAxcJAqme6QYQ7EZ07-fiw8Kw2", 4)}

    names = gtars_stats.load_references(references, "test1").names
    assert names == {"chr1": "chr1", "chr2": "chr2", "1": "chr1", "2": "chr2"}


def test_masked_chromosomes_are_matched_by_length():
    def genome(**sequences):
        return {k: gtars_stats.Sequence(*v) for k, v in sequences.items()}

    ours = genome(chr3=("a", 10**8), chr4=("b", 10**7), chrUn=("c", 5000))
    same_genome = genome(n3=("masked", 10**8), n4=("b", 10**7), nUn=("masked", 5000))
    other_genome = genome(n3=("d", 10**8 + 1), n4=("e", 10**7), n5=("f", 10**7))
    names = gtars_stats.match_names(ours, [same_genome, other_genome])
    # Short sequences, and lengths that occur twice, are not matched by length
    assert {k: v for k, v in names.items() if k != v} == {"n3": "chr3", "n4": "chr4"}


def test_fasta_only_references_give_gc_but_no_partitions(tmp_path):
    # refgenie often has the FASTA but no GTF. Then GC content is still computed;
    # TSS distance and partitions are left out instead of failing.
    chr1 = "A" * 6000 + "G" * 50 + "a" * 3950
    fasta = tmp_path / "genome.fa.gz"
    with gzip.open(fasta, "wt") as f:
        for name, seq in (("chr1", chr1), ("chr2", "C" * 1000)):
            f.write(f">{name}\n")
            f.writelines(seq[i : i + 60] + "\n" for i in range(0, len(seq), 60))
    ours = gtars_stats.write_fab(fasta, tmp_path / "digests.fab")
    collections = [{"chr1": ours["chr1"], "chr2": ours["chr2"]}]

    folder = gtars_stats.prepare_references(
        "test1", fasta, None, tmp_path / "refs", collections
    )
    assert not (folder / gtars_stats.GTF_NAME).exists()
    refs = gtars_stats.load_references(tmp_path / "refs", "test1")
    assert refs.partitions is None and refs.tss is None

    bed = tmp_path / "x.bed"
    bed.write_text("".join("\t".join(map(str, r)) + "\n" for r in BED))
    stats = gtars_stats.calculate_stats(bed, refs)
    assert stats["regions_on_reference"] == 6
    assert stats["gc_content"] == pytest.approx(1.5 / 6)  # GC still computed
    assert stats["median_tss_dist"] is None  # no GTF -> no TSS distance
    assert "intergenic_frequency" not in stats  # no GTF -> no partitions
    assert "gc_histogram" in stats["plots"]


def test_refgenie_resolver_skips_when_nothing_local(monkeypatch):
    # With no FASTA in the local refgenie store, the reference-dependent stats are
    # skipped (resolve returns None) rather than requiring a path.
    from bedboss.bedstat import refgenie_refs

    monkeypatch.setattr(refgenie_refs, "local_fasta_and_gtf", lambda genome: (None, None))
    assert refgenie_refs.resolve_references("zzz_test_genome", "zzz_test_digest") is None


def test_force_rebuild_upgrades_fasta_only_cache(tmp_path, monkeypatch):
    # A FASTA-only cache (GC only) must become full once a GTF is available and a
    # rebuild is forced (what `fill-stats prep` does); a plain resolve keeps the
    # existing cache.
    from bedboss.bedstat import refgenie_refs

    chr1 = "A" * 6000 + "G" * 50 + "a" * 3950
    fasta = tmp_path / "g.fa.gz"
    with gzip.open(fasta, "wt") as f:
        for name, seq in (("chr1", chr1), ("chr2", "C" * 1000)):
            f.write(f">{name}\n")
            f.writelines(seq[i : i + 60] + "\n" for i in range(0, len(seq), 60))
    gtf = tmp_path / "g.gtf"
    gtf.write_text(GTF)
    ours = gtars_stats.write_fab(fasta, tmp_path / "d.fab")
    collections = [{"chr1": ours["chr1"], "chr2": ours["chr2"]}]

    monkeypatch.setattr(refgenie_refs, "STATS_REFS_CACHE", tmp_path / "cache")
    monkeypatch.setattr(fill_stats, "fetch_sequence_collections", lambda: iter(collections))

    # Only a FASTA is available -> FASTA-only cache
    monkeypatch.setattr(refgenie_refs, "local_fasta_and_gtf", lambda lookup: (fasta, None))
    assert refgenie_refs.resolve_references("test1").partitions is None

    # A GTF becomes available; a plain resolve still returns the cached FASTA-only
    monkeypatch.setattr(refgenie_refs, "local_fasta_and_gtf", lambda lookup: (fasta, gtf))
    assert refgenie_refs.resolve_references("test1").partitions is None

    # force=True rebuilds and adds the GTF-derived partitions and TSS index
    upgraded = refgenie_refs.resolve_references("test1", force=True)
    assert upgraded.partitions is not None and upgraded.tss is not None


def test_numbers_and_chromosome_names(references, tmp_path):
    cache, out, ids = tmp_path / "cache", tmp_path / "out", tmp_path / "ids.tsv"
    _write_bed(cache, "aa01", BED)
    _write_bed(cache, "aa02", [("X", 4900, 4920), ("X", 1, 2), ("1", 1, 2)])
    _write_bed(cache, "aa03", [("chr2", 100, 200)])
    _write_bed(cache, "aa04", [(c.removeprefix("chr"), s, e) for c, s, e in BED])
    ids.write_text("aa01\ttest1\naa02\ttest1\naa03\ttest1\naa04\ttest1\n")

    summary = fill_stats.run(ids, references, cache, out, workers=2)
    assert (summary["calculated"], summary["failed"]) == (3, 1)
    failures = list(fill_stats.read_jsonl(out.glob("failures-*.jsonl")))
    assert [f["id"] for f in failures] == ["aa02"]

    row = _results(out)["aa01"]
    assert row["number_of_regions"] == row["regions_on_reference"] == 6
    assert row["mean_region_width"] == pytest.approx((20 + 20 + 4 * 100) / 6)
    # GC of the regions: 0, 0, 0, 0.5, 0, 1
    assert row["gc_content"] == pytest.approx(1.5 / 6)
    assert _filled(row["plots"]["gc_histogram"]) == {0: 4, 25: 1, 49: 1}
    counts = {
        "promotercore": 1,
        "promoterprox": 1,
        "exon": 1,
        "intron": 1,
        "intergenic": 1,
        "fiveutr": 0,
        "threeutr": 1,
    }
    for name, count in counts.items():
        assert row[f"{name}_frequency"] == count, name
        assert row[f"{name}_percentage"] == pytest.approx(count / 6), name
    # Distances of the midpoints: 90, 150, 150, 1050, 2900
    assert row["median_tss_dist"] == pytest.approx(150, abs=1)

    # The same file with other names for the same sequences
    other = _results(out)["aa04"]
    for column in ("plots", "number_of_regions", *gtars_stats.STAT_COLUMNS):
        assert other[column] == row[column], column

    # A true "no answer", not a failure
    assert _results(out)["aa03"]["median_tss_dist"] is None


def _filled(counts):
    return {i: n for i, n in enumerate(counts) if n}


def test_plot_numbers_count_every_region(references, tmp_path):
    cache, out, ids = tmp_path / "cache", tmp_path / "out", tmp_path / "ids.tsv"
    # A region that touches the end of its chromosome counts too
    _write_bed(cache, "cc01", [*BED, ("chr1", 9990, 10000), ("chr2", 995, 1000)])
    _write_bed(cache, "cc02", [("scaffold_9", 100, 110), ("scaffold_1", 5000, 5100)])
    ids.write_text("cc01\ttest1\ncc02\t-\n")
    assert fill_stats.run(ids, references, cache, out)["failed"] == 0

    plots = _results(out)["cc01"]["plots"]
    numbers = plots["distributions"]
    positions = {k: _filled(v) for k, v in numbers["region_distribution"].items()}
    # 100 bins of 100 bp on chr1
    assert positions["chr1"] == {48: 1, 49: 1, 51: 1, 60: 1, 79: 1, 99: 1}
    assert positions["chr2"] == {1: 1, 9: 1}
    assert {k: len(v) for k, v in numbers["region_distribution"].items()} == {
        "chr1": 100,
        "chr2": 10,
    }
    widths = numbers["widths"]
    assert sum(widths["counts"]) + widths["overflow"] == widths["total"] == 8
    stats = numbers["chromosome_stats"]
    assert {k: v["number_of_regions"] for k, v in stats.items()} == {
        "chr1": 6,
        "chr2": 2,
    }
    tss = numbers["tss_distances"]
    # 2 kb per bin, the TSS between bins 49 and 50; upstream is negative
    assert _filled(tss["counts"]) == {49: 2, 50: 2, 51: 1, 52: 1}
    observed = plots["expected_partitions"]["rows"]
    assert {r["partition"]: r["observed"] for r in observed} == {
        "promoterCore": 1,
        "promoterProx": 1,
        "threeUTR": 1,
        "exon": 1,
        "intron": 1,
        "intergenic": 3,
    }

    # A file without a reference: nothing that depends on the genome
    row = _results(out)["cc02"]
    assert not set(gtars_stats.STAT_COLUMNS) & set(row)
    assert set(row["plots"]) == {"distributions"}
    numbers = row["plots"]["distributions"]
    # bbconf averages region_distribution over files, and these bins do not line up
    assert "region_distribution" not in numbers
    own_bins = numbers["region_distribution_own_bins"]
    assert {k: sum(v) for k, v in own_bins.items()} == {
        "scaffold_1": 1,
        "scaffold_9": 1,
    }


def test_files_with_impossible_regions_are_refused(references, tmp_path, monkeypatch):
    lines = ["chr1\t100\t150", "chr1\t420\t300", "chr2\t50\t90"]
    swapped = tmp_path / "swapped.bed"
    swapped.write_text("\n".join(lines) + "\n")
    message = "1 of 3 regions, first in chr1:420-300"
    for refs in (None, gtars_stats.load_references(references, "test1")):
        with pytest.raises(QualityException, match=message):
            gtars_stats.calculate_stats(swapped, refs)

    # The quality control that every upload goes through
    cache = BBClient(cache_folder=str(tmp_path / "cache"))
    monkeypatch.setattr(bedmaker, "BBClient", lambda: cache)
    arguments = {"input_type": "bed", "genome": "hg38"}
    arguments |= {"output_path": str(tmp_path / "out")}
    with pytest.raises(QualityException, match=message):
        bedmaker.make_all(input_file=str(swapped), **arguments)
    swapped.write_text("chr1\t100\t150\nchr1\t5\t1000000006\n")
    with pytest.raises(QualityException, match="1,000,000,001 bp wide"):
        bedmaker.make_all(input_file=str(swapped), **arguments)
    # A region of 0 bp is allowed
    swapped.write_text("\n".join([lines[0], "chr1\t420\t420", lines[2]]) + "\n")
    assert len(bedmaker.make_all(input_file=str(swapped), **arguments).bed_object) == 3


def test_distances_follow_the_direction_of_the_gene(references, tmp_path):
    gtf = tmp_path / "genes.gtf"
    gene = 'chr1\tt\tgene\t{}\t{}\t.\t{}\t.\tgene_type "protein_coding";\n'
    gtf.write_text(gene.format(1001, 2000, "+") + gene.format(5001, 6000, "-"))
    tss = gtars_stats._index_gene_starts(gtf)
    # 100 bp before and after the start of each gene; the - gene starts at 5999
    middles = [900, 1100, 6099, 5899]
    regions = gtars_stats.RegionSet.from_vectors(
        ["chr1"] * 4 + ["chr2"], [*middles, 5], [m + 1 for m in (*middles, 5)]
    )
    found = gtars_stats.tss_distances(regions, tss)
    assert sorted(found) == [-100, -100, 100, 100]

    # The numbers already in BEDbase come from the index of gtars
    gtf.write_text(gtf.read_text() + gene.format(1500, 2500, "+"))
    theirs = gtars_stats.GenomicDistAnnotation.from_gtf(str(gtf)).tss_index()
    ours = gtars_stats.tss_distances(regions, gtars_stats._index_gene_starts(gtf))
    expected = [abs(d) for d in theirs.feature_distances(regions) if d is not None]
    assert [abs(d) for d in ours] == expected


def test_curve_shows_a_narrow_peak():
    curve = plot_numbers.log_density([100] * 5000 + [1, 10_000_000, 0])
    step = (curve["x_max"] - curve["x_min"]) / (curve["n"] - 1)
    assert sum(curve["densities"]) * step == pytest.approx(1, abs=0.02)
    peak = curve["densities"].index(max(curve["densities"]))
    assert curve["x_min"] + peak * step == pytest.approx(2, abs=0.1)
    assert plot_numbers.log_density([5]) is None
    assert plot_numbers.log_density([5, 5, 5])["n"] == plot_numbers.CURVE_POINTS


def test_restart_and_known_bad(references, tmp_path):
    cache, out, ids = tmp_path / "cache", tmp_path / "out", tmp_path / "ids.tsv"
    out.mkdir()
    for bed_id in ("bb01", "bb02"):
        _write_bed(cache, bed_id, BED)
    ids.write_text("bb01\ttest1\nbb02\ttest1\n")
    # An earlier run finished bb01 and was killed while it wrote bb02
    (out / "results-old.jsonl").write_text(
        json.dumps({"id": "bb01", "gc_content": 0.1}) + '\n{"id": "bb02", "gc_c'
    )
    summary = fill_stats.run(ids, references, cache, out)
    assert (summary["already_done"], summary["calculated"]) == (1, 1)
    assert set(_results(out)) == {"bb01", "bb02"}

    failures = tmp_path / "failures.jsonl"
    days = ["2026-12-01"] * 3 + ["2026-12-02"]
    lines = [json.dumps({"id": "x", "date": day, "error": "e"}) + "\n" for day in days]
    failures.write_text("".join(lines))
    assert fill_stats.known_bad_ids([failures]) == set()
    with open(failures, "a") as f:
        f.write(json.dumps({"id": "x", "date": "2026-12-05", "error": "e"}) + "\n")
    assert fill_stats.known_bad_ids([failures]) == {"x"}
    # It gets a new chance without its reference
    assert fill_stats.known_bad_ids([failures], "-") == set()


@pytest.fixture
def database(monkeypatch):
    """An empty database, and a function that adds a file to it."""
    import datetime

    from bbconf.db_utils import Bed, BedMetadata, BedStats
    from sqlalchemy import create_engine
    from sqlalchemy.dialects.postgresql import ARRAY, JSONB
    from sqlalchemy.ext.compiler import compiles
    from sqlalchemy.orm import Session

    # Writing in batches asks bedbase.org how it is doing. The tests must not.
    monkeypatch.setattr(bulk, "strain", lambda: None)
    compiles(JSONB, "sqlite")(lambda *_, **__: "JSON")
    # bed_metadata has a Postgres array column; the tests never read it
    compiles(ARRAY, "sqlite")(lambda *_, **__: "JSON")
    engine = create_engine("sqlite://")
    for model in (Bed, BedMetadata, BedStats):
        model.__table__.create(engine)

    def add(
        bed_id,
        day=1,
        genome="hg38",
        processed=False,
        digest=None,
        species="Homo sapiens",
        **stats,
    ):
        date = datetime.datetime(2026, 1, day, tzinfo=datetime.timezone.utc)
        with Session(engine) as session:
            session.add(
                Bed(
                    id=bed_id,
                    genome_alias=genome,
                    genome_digest=digest,
                    processed=processed,
                    submission_date=date,
                    last_update_date=date,
                )
            )
            session.flush()
            if species is not None:
                session.add(BedMetadata(id=bed_id, species_name=species))
            row = {"number_of_regions": 5, "mean_region_width": 10.0} | stats
            session.add(BedStats(id=bed_id, **row))
            session.commit()

    return engine, add


def _dump(engine):
    from bbconf.db_utils import Bed, BedStats
    from sqlalchemy import select

    with engine.connect() as conn:
        return {
            (model.__tablename__, row.id): dict(row._mapping)
            for model in (Bed, BedStats)
            for row in conn.execute(select(model.__table__))
        }


def test_list_selects_by_missing_numbers(database, tmp_path):
    engine, add = database
    add("old", 1)
    add("new", 9)
    add("mislabelled", 5, processed=True)
    add("no_tss", 6, gc_content=0.4, intergenic_frequency=5)
    add("other_genome", 7, genome="dm6")
    add("bad", 8)
    add("hg19_called_hg38", 9, digest="wdpZbFN0pd92H2VeKZBAp3riQN4nJXkK")

    out = tmp_path / "todo.tsv"
    fill_stats.list_files(engine, out, ["hg38"], skip={"bad"})
    assert out.read_text() == "new\thg38\nno_tss\thg38\nmislabelled\thg38\nold\thg38\n"
    # Files without a reference come last. One that failed with its reference is
    # one of them, and an uploaded JSON null counts as nothing.
    add("no_genome", 1, genome=None, distributions=JSON.NULL)
    add("fly_with_plots", 2, genome="dm6", distributions={"distributions": {}})
    fill_stats.list_files(
        engine, out, ["hg38", "-"], skip={"bad"}, skip_always={"other_genome"}
    )
    listed = out.read_text().split()
    assert listed[8:] == ["hg19_called_hg38", "-", "bad", "-", "no_genome", "-"]
    assert fill_stats.missing_ids(engine) == {"new", "mislabelled", "old", "bad"}
    fill_stats.list_files(engine, out, ["hg38"], skip={"bad"}, limit=2)
    assert out.read_text() == "new\thg38\nno_tss\thg38\n"


def _write_results(folder, *bed_ids):
    folder.mkdir(exist_ok=True)
    with open(folder / "results-a.jsonl", "w") as f:
        for bed_id in bed_ids:
            stats = {column: 3 for column in gtars_stats.STAT_COLUMNS}
            stats |= {"gc_content": 0.123456, "exon_percentage": 0.33333333}
            stats |= {"median_tss_dist": 1234.5}
            row = {"id": bed_id, "genome": "hg38", "number_of_regions": 5}
            row["plots"] = {"gc_histogram": [0, 5]}
            f.write(json.dumps(row | {"mean_region_width": 10.0} | stats) + "\n")


def test_save_changes_only_empty_statistics(database, tmp_path):
    engine, add = database
    add("empty", processed=True, distributions={"a": 1}, mean_region_width=2.0)
    add("no_count", number_of_regions=None, mean_region_width=None)
    add("not_calculated")
    add("complete", gc_content=0.5, exon_frequency=1)
    add("other_count", number_of_regions=6)
    results = tmp_path / "out"
    _write_results(
        results, "empty", "no_count", "complete", "other_count", "not_in_database"
    )
    before = _dump(engine)

    fill_stats.save(engine, results, dry_run=True)
    assert _dump(engine) == before

    counts, _ = fill_stats.save(engine, results)
    assert counts["(written)"] == 2
    after = _dump(engine)
    expected = {column: 3 for column in gtars_stats.STAT_COLUMNS}
    expected |= {"gc_content": 0.1235, "exon_percentage": 0.3333}
    expected |= {"median_tss_dist": 1234.5}
    expected |= {"number_of_regions": 5, "mean_region_width": 10.0}
    histogram = {"gc_histogram": [0, 5]}
    before["bed_stats", "empty"] |= expected | {"distributions": {"a": 1} | histogram}
    before["bed_stats", "no_count"] |= expected | {"distributions": histogram}
    assert after == before
    (saved,) = results.glob("saved-*.txt")
    assert saved.read_text() == "empty\nno_count\n"

    assert fill_stats.save(engine, results)[0]["(written)"] == 0
    assert _dump(engine) == after

    assert fill_stats.save(engine, results, replace=True)[0]["(written)"] == 1
    assert _dump(engine)["bed_stats", "complete"]["exon_frequency"] == 3


def test_save_adds_only_the_plot_numbers_to_the_same_statistics(database, tmp_path):
    engine, add = database
    results = tmp_path / "out"
    _write_results(results, "same", "other_numbers", "pig")
    (row,) = [r for r in fill_stats.read_jsonl([results / "results-a.jsonl"])][:1]
    numbers = fill_stats._database_values(row, gtars_stats.STAT_COLUMNS)
    numbers = {c: numbers[f"new_{c}"] for c in gtars_stats.STAT_COLUMNS}
    add("same", **numbers)
    add("other_numbers", **numbers | {"exon_frequency": 4})
    # Its statistics were cleared, and must stay so
    add("pig", genome="mm10", species="Sus scrofa")
    before = _dump(engine)

    counts, _ = fill_stats.save(engine, results)
    assert counts["(plot numbers written)"] == 1
    assert counts["(written)"] == 0
    before["bed_stats", "same"]["distributions"] = {"gc_histogram": [0, 5]}
    assert _dump(engine) == before
    (saved,) = results.glob("saved-plots-*.txt")
    assert saved.read_text() == "same\n"
    assert fill_stats.save(engine, results)[0]["(plot numbers written)"] == 0


def test_save_without_a_reference_never_replaces_better_numbers(database, tmp_path):
    engine, add = database
    add("pig", genome="mm10", species="Sus scrofa")
    add("human", gc_content=0.5, distributions={"gc_histogram": [1]})
    # An old upload: GC content, but nothing for the plots
    add("old", genome="hg18", gc_content=0.5)
    results = tmp_path / "out"
    results.mkdir()
    plots = {"distributions": {"sequences": 1}}
    with open(results / "results-a.jsonl", "w") as f:
        for bed_id in ("pig", "human", "old"):
            row = {"id": bed_id, "genome": "-", "number_of_regions": 5}
            row |= {"mean_region_width": 10.0, "plots": plots}
            f.write(json.dumps(row) + "\n")
    expected = _dump(engine)
    expected["bed_stats", "pig"]["distributions"] = plots
    expected["bed_stats", "old"]["distributions"] = plots
    fill_stats.save(engine, results, replace=True)
    assert _dump(engine) == expected


def test_save_leaves_out_plot_numbers_that_are_too_big(database, tmp_path, monkeypatch):
    engine, add = database
    add("small")
    add("big")
    results = tmp_path / "out"
    _write_results(results, "small", "big")
    path = results / "results-a.jsonl"
    small, big = path.read_text().splitlines()
    big = json.loads(big)
    big["plots"]["gc_histogram"] = [0] * 1000
    path.write_text(f"{small}\n{json.dumps(big)}\n")
    monkeypatch.setattr(fill_stats, "MAX_PLOT_NUMBERS", 1000)
    counts, _ = fill_stats.save(engine, results)
    assert (counts["(written)"], counts["plot numbers too big"]) == (1, 1)
    assert _dump(engine)["bed_stats", "big"]["distributions"] is None


def test_a_save_that_stopped_can_be_continued(database, tmp_path, monkeypatch):
    engine, add = database
    ids = ["a", "b", "c"]
    for bed_id in ids:
        add(bed_id)
    results = tmp_path / "out"
    _write_results(results, *ids)
    before = _dump(engine)

    # The API turns slow after the first batch, and a batch is one file
    monkeypatch.setattr(bulk, "BATCH_CHARS", 1)
    monkeypatch.setattr(bulk, "GIVE_UP_SECONDS", 0)
    answers = iter([None, "took 9.5 s to answer"])
    monkeypatch.setattr(bulk, "strain", lambda: next(answers))
    with pytest.raises(bulk.DatabaseBusy) as err:
        fill_stats.save(engine, results)
    stopped = _dump(engine)
    assert stopped["bed_stats", "a"]["gc_content"] == 0.1235
    assert stopped == before | {("bed_stats", "a"): stopped["bed_stats", "a"]}

    # The limit of one run stops the next part, after one more file
    monkeypatch.setattr(bulk, "strain", lambda: None)
    monkeypatch.setattr(fill_stats, "MAX_SAVE", 1)
    counts, last = fill_stats.save(engine, results, after=err.value.last)
    assert (counts["(written)"], counts["(left for the next run)"], last) == (1, 1, "b")
    counts, last = fill_stats.save(engine, results, after=last)
    assert (counts["(written)"], last) == (1, None)

    # The same table as after a save without a stop
    monkeypatch.setattr(fill_stats, "MAX_SAVE", 100)
    counts, _ = fill_stats.save(engine, results)
    assert (counts["same"], counts["(written)"]) == (3, 0)


def test_save_rolls_back_a_batch_with_an_unknown_id(database, tmp_path, monkeypatch):
    engine, add = database
    add("empty")
    results = tmp_path / "out"
    _write_results(results, "empty", "gone")
    before = _dump(engine)
    # As if the row was deleted after it was read
    monkeypatch.setattr(fill_stats, "_save_group", lambda *_: "fill")
    with pytest.raises(RuntimeError, match="1 rows changed, expected 2"):
        fill_stats.save(engine, results)
    assert _dump(engine) == before
    assert not list(results.glob("saved-*.txt"))


def test_a_species_that_does_not_fit_the_genome_is_out_of_scope(database, tmp_path):
    engine, add = database
    add("human", 9)
    add("no_species", 8, species=None)
    add("blank_species", 7, species="")
    add("virus", 6, species="Human immunodeficiency virus 1")
    add("pig_called_mm10", 5, genome="mm10", species="Sus scrofa")
    add("arabidopsis", 4, species="Arabidopsis thaliana")
    add("mouse_called_hg38", 3, species="Mus musculus")
    add("human_called_mm10", 2, genome="mm10", species="Homo sapiens")
    add("mouse", 1, genome="mm10", species="Mus musculus")
    add("mus", 1, genome="mm10", species="Mus")
    add("mus_called_hg38", 9, species="Mus")

    out = tmp_path / "todo.tsv"
    fill_stats.list_files(engine, out, ["hg38", "mm10"])
    listed = [line.split("\t")[0] for line in out.read_text().splitlines()]
    # Newest first; a file with no species name or an empty one stays in scope
    assert listed == [
        "human",
        "no_species",
        "blank_species",
        "virus",
        "mouse",
        "mus",
    ]
    assert fill_stats.missing_ids(engine, ["hg38", "mm10"]) == set(listed)


def test_blank_clears_only_the_genome_statistics_and_restore_puts_them_back(
    database, tmp_path
):
    engine, add = database
    filled = {column: 3.0 for column in gtars_stats.STAT_COLUMNS}
    filled |= {"gc_content": 0.5, "median_tss_dist": None}
    add("pig", genome="mm10", species="Sus scrofa", **filled)
    add("not_calculated", genome="mm10", species="Sus scrofa")
    add("human", species="Homo sapiens", **filled, distributions={"a": 1})

    backup = tmp_path / "before.csv"
    counts = fill_stats.blank(engine, backup, ["hg38", "mm10"], dry_run=True)
    assert counts == {"found": 1}
    before = _dump(engine)

    backup.unlink()
    counts = fill_stats.blank(engine, backup, ["hg38", "mm10"])
    assert counts == {"found": 1, "(blanked)": 1}
    after = _dump(engine)
    pig = after["bed_stats", "pig"]
    assert all(pig[column] is None for column in gtars_stats.STAT_COLUMNS)
    # The region count and the width come from the BED file, so they are kept
    assert (pig["number_of_regions"], pig["mean_region_width"]) == (5, 10.0)
    assert after["bed_stats", "human"] == before["bed_stats", "human"]
    assert after["bed_stats", "not_calculated"] == before["bed_stats", "not_calculated"]

    assert fill_stats.restore(engine, backup, dry_run=True) == {
        "restore": 1,
        "has statistics": 0,
    }
    assert _dump(engine) == after
    assert fill_stats.restore(engine, backup)["(restored)"] == 1
    assert _dump(engine) == before


def test_restore_leaves_statistics_that_came_back(database, tmp_path):
    engine, add = database
    filled = {column: 3.0 for column in gtars_stats.STAT_COLUMNS} | {"gc_content": 0.5}
    add("pig", genome="mm10", species="Sus scrofa", **filled)
    backup = tmp_path / "before.csv"
    fill_stats.blank(engine, backup, ["hg38", "mm10"])

    # As if somebody saved new numbers after the blanking
    with engine.begin() as conn:
        from bbconf.db_utils import BedStats
        from sqlalchemy import update

        conn.execute(update(BedStats.__table__).values(gc_content=0.9))
    counts = fill_stats.restore(engine, backup)
    assert counts == {"has statistics": 1, "restore": 0}
    assert _dump(engine)["bed_stats", "pig"]["gc_content"] == 0.9


def test_blank_refuses_to_overwrite_a_backup(database, tmp_path):
    engine, add = database
    add("pig", genome="mm10", species="Sus scrofa")
    backup = tmp_path / "before.csv"
    backup.write_text("keep me\n")
    with pytest.raises(FileExistsError):
        fill_stats.blank(engine, backup, ["hg38", "mm10"])
    assert backup.read_text() == "keep me\n"


def test_uploads_save_the_same_statistics(references, tmp_path, monkeypatch):
    """A full upload and `fill-stats` must not disagree about a file."""
    # bedstat now gets its references from refgenie; point it at the fixture.
    # (import_module avoids the bedboss.bedstat package re-exporting the function.)
    import importlib

    bedstat_mod = importlib.import_module("bedboss.bedstat.bedstat")
    test_refs = gtars_stats.load_references(references, "test1")
    monkeypatch.setattr(
        bedstat_mod,
        "_open_refgenie",
        lambda genome, digest: test_refs if genome == "test1" else None,
    )

    cache, out, ids = tmp_path / "cache", tmp_path / "out", tmp_path / "ids.tsv"
    _write_bed(cache, "cc01", BED)
    _write_bed(cache, "cc02", [("scaffold_9", 100, 110), ("scaffold_1", 5000, 5100)])
    ids.write_text("cc01\ttest1\ncc02\t-\n")
    assert fill_stats.run(ids, references, cache, out)["failed"] == 0
    rows = _results(out)

    bed = cache / "c" / "c" / "cc01.bed.gz"
    values = bedstat(bed, "test1")
    saved = fill_stats._database_values(rows["cc01"], gtars_stats.SAVED_COLUMNS)
    assert {f"new_{c}": values[c] for c in gtars_stats.SAVED_COLUMNS} == {
        k: v for k, v in saved.items() if k != "bed_id"
    }
    assert values["distributions"] == rows["cc01"]["plots"]
    # Every value has a column, or bbconf would drop it
    assert set(values) <= set(BedStatsModel.model_fields)

    # A genome it does not fit, or one refgenie has no references for
    other = cache / "c" / "c" / "cc02.bed.gz"
    for genome in ("test1", "dm6", "hg38"):
        values = bedstat(other, genome)
        assert "gc_content" not in values
        assert values["distributions"] == rows["cc02"]["plots"]
