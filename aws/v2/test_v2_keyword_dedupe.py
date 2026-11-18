"""Each keyword once, on the way in (metadata) and on the way out (search reader).

53 of 952 staging entries listed every keyword twice because some v1 records
repeat each ``dc.subjects`` entry and the converter copied them through.
"""

import json

import pytest
from pydantic import ValidationError

from v2.metadata import DatasetMetadata, dedupe_keywords, migrate_v1_payload
from v2.search_client import MockGlobusSearchClient, _flat_content


@pytest.mark.parametrize(
    "raw, expected",
    [
        (["Coherent imaging", "BCDI", "Coherent imaging", "BCDI"], ["Coherent imaging", "BCDI"]),
        # First spelling wins; case and inner whitespace do not make a new keyword.
        (["DFT", "dft", "  DFT  "], ["DFT"]),
        (["thin  film", "Thin film"], ["thin film"]),
        # DataCite-style subjects read as their subject.
        ([{"subject": "XRD"}, "xrd", {"subject": "perovskite"}], ["XRD", "perovskite"]),
        # Blanks and junk are dropped.
        (["", "  ", None, 3, {"scheme": "x"}, "ok"], ["ok"]),
        ([], []),
        (None, []),
        ("BCDI", []),
    ],
)
def test_dedupe_keywords(raw, expected):
    assert dedupe_keywords(raw) == expected


def test_metadata_model_dedupes_keywords():
    meta = DatasetMetadata(
        title="T", authors=[{"name": "A"}], keywords=["BCDI", "Coherent imaging", "BCDI"],
    )
    assert meta.keywords == ["BCDI", "Coherent imaging"]


def test_metadata_model_still_rejects_null_keywords():
    with pytest.raises(ValidationError):
        DatasetMetadata(title="T", authors=[{"name": "A"}], keywords=None)


def test_v1_record_with_doubled_subjects_converts_clean():
    old = {
        "dc": {
            "titles": [{"title": "Doubled"}],
            "creators": [{"creatorName": "Doe, Jane"}],
            "subjects": [
                {"subject": "Coherent imaging"}, {"subject": "BCDI"},
                {"subject": "Coherent imaging"}, {"subject": "BCDI"},
            ],
        },
        "mdf": {"source_id": "doubled_v1.1"},
    }
    migrated = migrate_v1_payload(old)
    meta = DatasetMetadata(**migrated)
    assert meta.keywords == ["Coherent imaging", "BCDI"]


def test_search_entry_has_each_keyword_once():
    # A record stored before the dedupe: the model cleans it on load, so a
    # re-index from the store writes clean entries without a backfill.
    entry = MockGlobusSearchClient().build_gmeta_entry({
        "source_id": "ds-1",
        "version": "1.0",
        "dataset_mdata": json.dumps({
            "title": "T", "authors": [{"name": "A"}], "data_sources": [],
            "keywords": ["BCDI", "Coherent imaging", "BCDI", "coherent imaging"],
        }),
    })
    assert entry["content"]["keywords"] == ["BCDI", "Coherent imaging"]


def test_reader_dedupes_entries_indexed_before_the_fix():
    flat = _flat_content({"title": "T", "keywords": ["BCDI", "BCDI", "XRD"]})
    assert flat["keywords"] == ["BCDI", "XRD"]
    nested = _flat_content({"mdf": {"source_id": "x"}, "dc": {"subjects": ["a", "A", "b"]}})
    assert nested["keywords"] == ["a", "b"]
    # An entry without keywords does not gain the key.
    assert "keywords" not in _flat_content({"title": "T"})
