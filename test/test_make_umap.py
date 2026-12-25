"""Which BED files the UMAP leaves out (bedboss/scripts/make_umap.py)."""

import pandas as pd
import pytest

pytest.importorskip("umap")

from bedboss.scripts.make_umap import select_predicted  # noqa: E402


def test_select_predicted():
    enc = ["encode:ENCFF000AAA"]
    rows = {
        "footprint": ("DNase-seq", "bed4+1", enc, ["encode:ENCSR1"], 12.0),
        "motif matches": (None, "bed4+2", enc, ["encode:ENCSR2"], 11.0),
        "measured footprint": ("DNase-seq", "bed4+1", enc, ["encode:ENCSR9"], 12.0),
        "peaks": ("DNase-seq", "bed4+1", enc, ["encode:ENCSR3"], 210.0),
        "eCLIP": ("eCLIP", "bed4+1", enc, ["encode:ENCSR4"], 20.0),
        "GEO": ("ATAC-seq", "bed4+0", ["geo:gsm1"], ["geo:gse1"], 12.0),
        "no ids": ("ATAC-seq", "bed4+0", None, None, 12.0),
        "no width": ("ATAC-seq", "bed4+0", enc, ["encode:ENCSR5"], None),
    }
    files = pd.DataFrame.from_dict(
        rows,
        orient="index",
        columns=[
            "assay",
            "bed_compliance",
            "global_sample_id",
            "global_experiment_id",
            "mean_region_width",
        ],
    )
    predicted = select_predicted(files, measured={"ENCSR9"})
    assert list(files.index[predicted]) == ["footprint", "motif matches"]
