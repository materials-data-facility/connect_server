"""scripts/report_record_gaps.py: gap classification and the CSV (read-only)."""

import csv
import json

import pytest

from v2.scripts import report_record_gaps as gaps

AFFILS = ["Argonne National Laboratory", "University of Chicago", "University of Louisville"]


def _record(source_id="ds", version="1.0", status="published", doi=None, **mdata):
    blob = {
        "title": "Solvation energies",
        "authors": [{"name": "Ward, Logan", "affiliations": ["Argonne"]},
                    {"name": "Foster, Ian", "affiliations": ["UChicago"]}],
        "description": "DFT estimates.",
        "keywords": ["dft"],
        "license": {"name": "CC-BY-4.0"},
        "data_sources": ["https://x.org/a.csv"],
    }
    blob.update(mdata)
    record = {"source_id": source_id, "version": version, "status": status,
              "organization": "Foundry", "dataset_mdata": json.dumps(blob)}
    if doi:
        record["doi"] = doi
    return record


def test_a_complete_record_has_no_gaps():
    row = gaps.classify_record(_record())
    assert row["gaps"] == ""
    assert not any(row[name] for name in gaps.GAPS)


def test_the_g4mp2_smear_and_its_empty_description():
    record = _record(
        "foundry_g4mp2_solvation",
        description="",
        authors=[{"name": n, "affiliations": list(AFFILS)} for n in ("Ward, Logan", "Dandu, Naveen", "Blaiszik, Ben")],
    )
    row = gaps.classify_record(record)
    assert row["empty_description"] is True
    assert row["identical_affiliations"] is True
    assert row["shared_affiliation_count"] == 3
    assert row["shared_affiliations"] == "; ".join(AFFILS)
    assert row["gaps"] == "empty_description;identical_affiliations"


@pytest.mark.parametrize(
    "authors, expected",
    [
        # One author cannot disagree with anyone.
        ([{"name": "A", "affiliations": AFFILS}], False),
        # Someone without an affiliation is not a smear.
        ([{"name": "A", "affiliations": ["X"]}, {"name": "B"}], False),
        ([{"name": "A", "affiliations": ["X", "Y"]}, {"name": "B", "affiliations": ["Y", "X"]}], False),
        ([{"name": "A", "affiliations": ["X"]}, {"name": "B", "affiliations": [" X "]}], True),
    ],
)
def test_identical_affiliations(authors, expected):
    assert gaps.classify_record(_record(authors=authors))["identical_affiliations"] is expected


@pytest.mark.parametrize(
    "title, doi, expected",
    [
        ("Test submission", None, True),
        ("test dataset for curation", None, True),
        ("TEST", None, True),
        ("Testing the limits of DFT", None, False),
        ("A latest test submission of data", None, True),
        ("Contest results", None, False),
        ("Band gaps", "10.23677/abcd-1234", True),
        ("Band gaps", "https://doi.org/10.23677/abcd-1234", True),
        ("Band gaps", "10.18126/jos5-wj65", False),
    ],
)
def test_test_like(title, doi, expected):
    assert gaps.classify_record(_record(title=title, doi=doi))["test_like"] is expected


def test_no_license_and_no_keywords():
    row = gaps.classify_record(_record(license=None, keywords=["", "  "]))
    assert row["no_license"] is True
    assert row["no_keywords"] is True


def test_report_covers_newest_published_versions_and_writes_csv(tmp_path):
    records = [
        _record("a", version="1.0", description=""),
        _record("a", version="2.0"),                      # newest published: clean
        _record("b", description="", keywords=[]),
        _record("c", status="pending_curation", description=""),  # not published
        _record("d", title="Test submission"),
    ]
    report = gaps.build_report(records)
    assert report["published_datasets"] == 3
    assert [row["source_id"] for row in report["rows"]] == ["b", "d"]
    assert report["counts"] == {
        "empty_description": 1, "no_license": 0, "test_like": 1,
        "no_keywords": 1, "identical_affiliations": 0,
    }

    out = tmp_path / "gaps.csv"
    gaps.write_csv(report["rows"], str(out))
    with open(out, newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert list(rows[0].keys()) == gaps.COLUMNS
    assert rows[0]["source_id"] == "b"
    assert rows[0]["empty_description"] == "1"
    assert rows[0]["no_license"] == "0"
    assert rows[0]["gaps"] == "empty_description;no_keywords"


def test_main_only_reads(tmp_path, monkeypatch):
    class Store:
        def list_all(self, limit):
            return [_record("b", description="")]

        def __getattr__(self, name):  # any write would land here
            pytest.fail(f"report must not call store.{name}")

    monkeypatch.setattr("v2.store.get_store", lambda: Store())
    out = tmp_path / "gaps.csv"
    assert gaps.main(["--env", "staging", "--no-stack", "--out", str(out)]) == 0
    assert "b" in out.read_text()
