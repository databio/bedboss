"""Snapshot exports: data errors nobody would notice. No server is needed."""

import gzip
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from qdrant_client import QdrantClient, models

from bedboss.scripts import snapshot

COLLECTION = "bedbase"
MODEL = "databio/r2v-encode-hg38"
DIMENSION = 4
N_POINTS = 4500  # more than two pages of 2,000


def _vector(i: int) -> list[float]:
    """A length-1 vector that is different for every i."""
    values = [1.0, i / N_POINTS, (i % 7) / 7, (i % 11) / 11]
    length = sum(v * v for v in values) ** 0.5
    return [v / length for v in values]


@pytest.fixture(scope="module")
def ids():
    return [uuid.uuid4().hex for _ in range(N_POINTS)]


@pytest.fixture(scope="module")
def client(ids):
    client = QdrantClient(":memory:")
    client.create_collection(
        COLLECTION,
        vectors_config=models.VectorParams(
            size=DIMENSION, distance=models.Distance.COSINE
        ),
    )
    client.upsert(
        COLLECTION,
        [
            models.PointStruct(id=str(uuid.UUID(bed_id)), vector=_vector(i))
            for i, bed_id in enumerate(ids)
        ],
    )
    return client


def _build(client, tmp_path, rows):
    """Run build_embeddings against a metadata file with these (id, indexed) rows."""
    metadata_path = tmp_path / "metadata.parquet"
    bed_ids, indexed = zip(*rows)
    pq.write_table(
        pa.table({"id": list(bed_ids), "file_indexed": list(indexed)}), metadata_path
    )
    return snapshot.build_embeddings(
        client=client,
        collection=COLLECTION,
        model=MODEL,
        dimension=DIMENSION,
        metadata_path=metadata_path,
        out_dir=tmp_path,
        date_str="2026_01_01",
        fail_threshold=0.01,
    )


def test_stats_plan_leaves_out_distributions():
    plan = snapshot.stats_plan()
    assert "distributions" not in plan.names
    assert "distributions" not in str(plan.select())
    assert {"id", "number_of_regions", "gc_content"} <= set(plan.names)


def _tier_lists(batches):
    genomes = [("a", "dig1"), ("b", "dig2"), ("c", "dig3"), ("d", "dig4")]
    tiers = snapshot.TierLists(genomes)
    for batch in batches:
        tiers.add(batch)
    tiers.finish()
    return tiers


def test_tier_lists_order_scattered_rows():
    # bed_id, genome_digest, tier_ranking, xs, oobr, sequence_fit
    tiers = _tier_lists(
        [
            [
                ("bed1", "dig2", 1, 1.0, 1.0, 0.8),
                ("bed2", "dig1", 3, 0.5, None, 0.9),
                ("bed1", "dig1", 1, 1.0, 1.0, 0.8),  # ties with dig2: by name
            ],
            [
                ("bed2", "dig4", 3, 0.5, 0.1, None),  # null oobr counts as 0
                ("bed1", "dig4", 2, 0.9, None, 0.9),
                ("bed3", "dig1", 4, 0.0, None, None),
            ],
            [
                ("bed1", "dig3", 1, 1.0, 1.0, 0.9),
                ("bed2", "dig3", 3, 0.7, None, 0.1),
            ],
        ]
    )
    assert tiers.lists("bed1") == (["c", "a", "b"], ["d"], [])
    assert tiers.lists("bed2") == ([], [], ["c", "d", "a"])
    assert tiers.lists("bed3") == ([], [], [])


def test_used_genomes_leaves_out_genomes_without_rows():
    tiers = _tier_lists([[("bed1", "dig3", 1, 1.0, 1.0, 1.0)]])
    assert tiers.used_genomes == [("c", "dig3")]


def test_stats_keep_null_and_empty_tiers_apart(tmp_path):
    tiers = _tier_lists([[("bed1", "dig1", 2, 1.0, 1.0, 1.0)]])
    plan = snapshot.stats_plan()
    blank = (None,) * (len(plan.names) - 1)
    path = tmp_path / "stats.parquet"
    snapshot.write_parquet_batches(
        path,
        snapshot.stats_schema(plan),
        snapshot.add_tier_lists([[("bed1", *blank), ("bed2", *blank)]], tiers),
    )
    columns = ["id", *snapshot.TIER_COLUMNS]
    assert pq.read_table(path).select(columns).to_pylist() == [
        dict(zip(columns, ("bed1", [], ["a"], []))),
        dict(zip(columns, ("bed2", None, None, None))),
    ]


def test_fit_without_stats_row_is_refused():
    tiers = _tier_lists(
        [[(bed, "dig1", 1, 1.0, 1.0, 1.0) for bed in ("bed1", "bed2")]]
    )
    tiers.lists("bed1")
    tiers.check_all_listed(0.5)
    with pytest.raises(RuntimeError, match="no bed_stats row"):
        tiers.check_all_listed(0.01)


def test_genome_names_must_be_unique():
    with pytest.raises(RuntimeError, match="repeats"):
        snapshot.check_genomes([("hg38", "dig1"), ("hg38", "dig2")])


def test_embeddings_match_their_ids(client, ids, tmp_path):
    # Points 0-49 are not in the metadata and 50-99 are leftovers, not marked
    # file_indexed. 5 files have no point at all.
    known = ids[100:]
    without = ids[50:100] + [uuid.uuid4().hex for _ in range(5)]
    record = _build(
        client, tmp_path, [(i, True) for i in known] + [(i, False) for i in without]
    )

    table = pq.read_table(record["path"])
    written = dict(zip(table["id"].to_pylist(), table["embedding"].to_pylist()))
    assert table.num_rows == record["record_count"] == len(known)
    assert set(written) == set(known)
    for i, bed_id in enumerate(ids[100:], start=100):
        assert written[bed_id] == pytest.approx(_vector(i), abs=1e-5)

    assert table.schema.field("embedding").type == pa.list_(pa.float32())
    assert table.schema.metadata[b"model"] == MODEL.encode()
    assert table.schema.metadata[b"dimension"] == str(DIMENSION).encode()
    assert record["extra"] == {
        "model": MODEL,
        "dimension": DIMENSION,
        "files_without_embedding": len(without),
    }


def test_embeddings_refuse_missing_vectors(client, ids, tmp_path):
    missing = [uuid.uuid4().hex for _ in range(100)]  # about 2%
    with pytest.raises(RuntimeError, match="partial artifact"):
        _build(client, tmp_path, [(i, True) for i in ids + missing])


def test_tsv_keeps_every_value_in_its_column(tmp_path):
    ids = ["025632a0aad9b01543f6415c471995bd", "ffee00000000000000000000000000aa"]
    schema = pa.schema(
        [
            ("id", pa.string()),
            ("name", pa.string()),
            ("indexed", pa.bool_()),
            ("global_sample_id", pa.list_(pa.string())),
            ("tissue", pa.string()),
            ("bed_url", pa.string()),
        ]
    )
    rows = [
        (ids[0], 'a\tb\r\n"c"', True, ["geo:gsm1", "geo:gsm2"], None),
        (ids[1], None, None, None, "liver"),
    ]
    parquet, tsv = tmp_path / "m.parquet", tmp_path / "m.tsv.gz"
    snapshot.write_parquet_batches(parquet, schema, snapshot.add_bed_url([rows]))
    assert snapshot.write_metadata_tsv(parquet, tsv) == 2

    with gzip.open(tsv, "rt", newline="") as f:
        lines = [line.split("\t") for line in f.read().removesuffix("\n").split("\n")]
    files = "https://data2.bedbase.org/files"
    assert lines == [
        schema.names,
        [
            ids[0],
            "a b 'c'",
            "true",
            "geo:gsm1,geo:gsm2",
            "",
            f"{files}/0/2/{ids[0]}.bed.gz",
        ],
        [ids[1], "", "", "", "liver", f"{files}/f/f/{ids[1]}.bed.gz"],
    ]


def test_latest_names_never_change():
    """bedhost sends people to these addresses (BULK_FILE_URL in its const.py)."""
    names = ["bedbase_metadata_2027_01_01.tsv.gz", "manifest_2027_01_01.json"]
    assert [snapshot.latest_name(name, "2027_01_01") for name in names] == [
        "bedbase_metadata.tsv.gz",
        "manifest.json",
    ]
