"""Listing-only profiles (scripts/backfill_listing_profiles.py) and the card
follow-ups that make a migrated, unprofiled record read cleanly."""

import io
import json

import pytest
from fastapi.testclient import TestClient

from v2.dataset_card import build_dataset_card
from v2.scripts import backfill_listing_profiles as backfill
from v2.search_client import MockGlobusSearchClient
from v2.store import ListingProfileConflict, SqliteSubmissionStore

ENDPOINT = backfill.NCSA_ENDPOINT_ID
ROOT = "/foundry/ds_v1.1/"


class FakeLister:
    """A directory tree for ``operation_ls``: {dir_path: [entries]}."""

    def __init__(self, tree, fail=()):
        self.tree = tree
        self.fail = set(fail)
        self.calls = []

    def ls(self, endpoint_id, path):
        self.calls.append((endpoint_id, path))
        if path in self.fail:
            raise RuntimeError("ClientError.NotFound")
        return list(self.tree.get(path, []))


def _f(name, size):
    return {"name": name, "type": "file", "size": size}


def _d(name):
    return {"name": name, "type": "dir"}


def _record(source_id="ds", version="1.1", status="published", **extra):
    mdata = {
        "title": "Listing dataset",
        "authors": [{"name": "Ward, Logan"}],
        "data_sources": [f"globus://{ENDPOINT}{ROOT}"],
    }
    mdata.update(extra.pop("mdata", {}))
    return {
        "source_id": source_id,
        "version": version,
        "status": status,
        "acl": ["public"],
        "user_id": "v1-migration",
        "created_at": "2022-01-24T00:00:00Z",
        "updated_at": "2022-01-24T00:00:00Z",
        "dataset_mdata": json.dumps(mdata),
        **extra,
    }


# --- the listing walk --------------------------------------------------------


class TestBuildListingProfile:
    def test_empty_directory(self):
        profile = backfill.build_listing_profile(FakeLister({ROOT: []}), ENDPOINT, ROOT, source_id="ds")
        assert profile["total_files"] == 0
        assert profile["total_bytes"] == 0
        assert profile["formats"] == {}
        assert profile["files"] == []
        assert profile["truncated"] is False
        assert profile["profile_kind"] == "listing"
        assert profile["root"] == f"globus://{ENDPOINT}{ROOT}"

    def test_nested_directories(self):
        lister = FakeLister({
            ROOT: [_f("README", 10), _d("train"), _f("meta.JSON", 5)],
            f"{ROOT}train/": [_f("b.csv", 200), _d("raw"), _f("a.csv", 100)],
            f"{ROOT}train/raw/": [_f("x.h5", 1000), _f(".hidden", 1)],
        })
        profile = backfill.build_listing_profile(lister, ENDPOINT, ROOT, source_id="ds")

        assert profile["total_files"] == 6
        assert profile["total_bytes"] == 1316
        assert profile["formats"] == {
            "(none)": {"count": 2, "bytes": 11},
            "json": {"count": 1, "bytes": 5},
            "csv": {"count": 2, "bytes": 300},
            "h5": {"count": 1, "bytes": 1000},
        }
        # Name order, depth-first; paths relative to the data root.
        assert [f["path"] for f in profile["files"]] == [
            "README", "meta.JSON", "train/a.csv", "train/b.csv", "train/raw/.hidden", "train/raw/x.h5",
        ]
        assert profile["files"][2] == {
            "path": "train/a.csv", "filename": "a.csv", "size_bytes": 100, "format": "csv",
        }
        # Names, sizes and types only: nothing but directory listings was asked for.
        assert {path for _, path in lister.calls} == {ROOT, f"{ROOT}train/", f"{ROOT}train/raw/"}

    def test_more_than_2000_files_is_capped_but_totals_are_complete(self):
        entries = [_f(f"f{i:05d}.xyz", 3) for i in range(2500)]
        profile = backfill.build_listing_profile(FakeLister({ROOT: entries}), ENDPOINT, ROOT, source_id="ds")
        assert profile["total_files"] == 2500
        assert profile["total_bytes"] == 7500
        assert len(profile["files"]) == backfill.MAX_PROFILE_FILES == 2000
        assert profile["truncated"] is True
        assert profile["formats"] == {"xyz": {"count": 2500, "bytes": 7500}}

    def test_listing_error_raises(self):
        lister = FakeLister({ROOT: [_d("sub")]}, fail={f"{ROOT}sub/"})
        with pytest.raises(backfill.ListingError, match="could not list"):
            backfill.build_listing_profile(lister, ENDPOINT, ROOT, source_id="ds")

    def test_listing_timeout_raises(self):
        ticks = iter([0, 0, 1000])
        lister = FakeLister({ROOT: [_d("a")], f"{ROOT}a/": []})
        with pytest.raises(backfill.ListingError, match="timed out"):
            backfill.build_listing_profile(
                lister, ENDPOINT, ROOT, source_id="ds", timeout=10, clock=lambda: next(ticks),
            )

    @pytest.mark.parametrize(
        "name, ext",
        [("a.CSV", "csv"), ("POSCAR", "(none)"), (".bashrc", "(none)"),
         ("x.tar.gz", "gz"), ("v.1_final", "(none)")],
    )
    def test_file_extension(self, name, ext):
        assert backfill.file_extension(name) == ext


class TestResolveDataRoot:
    def test_globus_data_source(self):
        assert backfill.resolve_data_root(_record()) == (ENDPOINT, ROOT)

    def test_globus_path_gets_a_trailing_slash(self):
        record = _record(mdata={"data_sources": [f"globus://{ENDPOINT}/foundry/ds"]})
        assert backfill.resolve_data_root(record) == (ENDPOINT, "/foundry/ds/")

    def test_https_mirror_maps_to_the_ncsa_collection(self):
        record = _record(mdata={
            "data_sources": [],
            "download_url": "https://data.materialsdatafacility.org/mdf_open/x_v1/",
        })
        assert backfill.resolve_data_root(record) == (ENDPOINT, "/mdf_open/x_v1/")

    def test_nothing_listable(self):
        record = _record(mdata={"data_sources": ["https://zenodo.org/record/1/files/a.zip"]})
        assert backfill.resolve_data_root(record) is None


# --- selection and the run loop ----------------------------------------------


class RecordingStore:
    def __init__(self):
        self.writes = []

    def update_listing_profile(self, *args):
        self.writes.append(args)

    def get_submission(self, source_id, version):  # pragma: no cover - apply only
        return None


def test_selection_skips_profiled_unpublished_and_respects_resume_and_ids():
    records = [
        _record("a"),
        _record("b", dataset_profile=json.dumps({"files": []})),
        _record("c", status="pending_curation"),
        _record("d", version="1.0"),
        _record("d", version="2.0"),
        _record("e"),
    ]
    picked, stats = backfill.select_candidates(records)
    assert [(r["source_id"], r["version"], n) for r, n in picked] == [
        ("a", "1.1", 1), ("d", "2.0", 2), ("e", "1.1", 1),
    ]
    assert stats == {"published_datasets": 4, "already_profiled": 1, "candidates": 3}

    picked, _ = backfill.select_candidates(records, resume_from="d")
    assert [r["source_id"] for r, _ in picked] == ["d", "e"]
    picked, _ = backfill.select_candidates(records, source_ids=["e", "b"])
    assert [r["source_id"] for r, _ in picked] == ["e"]


def test_dry_run_writes_nothing():
    store = RecordingStore()
    out = io.StringIO()
    summary = backfill.run(
        [(_record("a"), 1)],
        lister=FakeLister({ROOT: [_f("a.csv", 7)]}),
        store=store,
        search=None,
        out=out,
    )
    assert store.writes == []
    assert summary["mode"] == "dry-run"
    assert (summary["listed"], summary["written"], summary["reindexed"]) == (1, 0, 0)
    assert "WOULD a v1.1" in out.getvalue()
    assert "files=1 bytes=7" in out.getvalue()


def test_failures_are_logged_and_skipped():
    no_root = _record("b", mdata={"data_sources": []})
    summary = backfill.run(
        [(_record("a"), 1), (no_root, 1), (_record("c"), 1)],
        lister=FakeLister({ROOT: [_f("ok.csv", 1)]}),
        store=RecordingStore(),
        out=io.StringIO(),
    )
    assert (summary["processed"], summary["listed"], summary["no_data_root"]) == (3, 2, 1)

    failing = FakeLister({}, fail={ROOT})
    summary = backfill.run(
        [(_record("a"), 1), (_record("c"), 1)], lister=failing, store=RecordingStore(),
        out=io.StringIO(), limit=1,
    )
    assert summary["processed"] == 1
    assert summary["failed"] == 1
    assert summary["failures"][0]["stage"] == "list"
    assert summary["failures"][0]["source_id"] == "a"


def test_main_defaults_to_dry_run(monkeypatch):
    """No --apply: the store is only read and Search is never touched."""

    class Store:
        def list_all(self, limit):
            return [_record("a")]

        def update_listing_profile(self, *args):
            pytest.fail("a dry run must not write")

    monkeypatch.setenv("SEARCH_INDEX_UUID", "staging-index")
    monkeypatch.setattr("v2.store.get_store", lambda: Store())
    monkeypatch.setattr(
        "v2.search_client.get_search_client", lambda: pytest.fail("dry run must not touch Search"),
    )
    monkeypatch.setattr(backfill, "server_transfer_client", lambda: None)
    monkeypatch.setattr(backfill, "GlobusLister", lambda _tc: FakeLister({ROOT: [_f("a.csv", 1)]}))
    assert backfill.main(["--env", "staging", "--no-stack", "--sleep", "0"]) == 0


def test_main_refuses_legacy_index_and_unguarded_prod(monkeypatch):
    monkeypatch.setenv("SEARCH_INDEX_UUID", backfill.LEGACY_SEARCH_INDEX_UUID)
    assert backfill.main(["--env", "staging", "--no-stack"]) == 2
    monkeypatch.setenv("SEARCH_INDEX_UUID", "prod-index")
    assert backfill.main(["--env", "prod", "--no-stack", "--apply"]) == 2


# --- apply against the real SQLite store + mock index ------------------------


@pytest.fixture()
def sqlite_store(tmp_path):
    return SqliteSubmissionStore(str(tmp_path / "store.db"))


def test_apply_writes_profile_totals_and_reindexes(sqlite_store):
    sqlite_store.put_submission(_record("a"))
    search = MockGlobusSearchClient()
    lister = FakeLister({ROOT: [_f("a.csv", 2048), _d("s")], f"{ROOT}s/": [_f("b.cif", 1024)]})

    candidates, _ = backfill.select_candidates(sqlite_store.list_all())
    summary = backfill.run(
        candidates, lister=lister, store=sqlite_store, search=search, apply=True,
        out=io.StringIO(),
    )
    assert (summary["written"], summary["reindexed"], summary["failed"]) == (1, 1, 0)

    stored = sqlite_store.get_submission("a", "1.1")
    assert stored["file_count"] == 2
    assert stored["total_bytes"] == 3072
    assert stored["dataset_profile"]["formats"] == {
        "csv": {"count": 1, "bytes": 2048}, "cif": {"count": 1, "bytes": 1024},
    }
    assert stored["updated_at"] == "2022-01-24T00:00:00Z"  # derived data, not an edit

    content = search.get_entry("a")["content"]
    assert (content["size_bytes"], content["file_count"]) == (3072, 2)

    # Re-running finds nothing to do, and a direct write never replaces a profile.
    assert backfill.select_candidates(sqlite_store.list_all())[0] == []
    with pytest.raises(ListingProfileConflict):
        sqlite_store.update_listing_profile("a", "1.1", "{}", 0, 0)
    with pytest.raises(ListingProfileConflict):
        sqlite_store.update_listing_profile("missing", "1.0", "{}", 0, 0)


def test_whole_record_writes_keep_the_totals(sqlite_store):
    sqlite_store.put_submission(_record("a"))
    sqlite_store.update_listing_profile("a", "1.1", json.dumps({"files": []}), 3, 30)
    row = sqlite_store.get_submission("a", "1.1")
    sqlite_store.upsert_submission({**row, "status": "published"})
    again = sqlite_store.get_submission("a", "1.1")
    assert (again["file_count"], again["total_bytes"]) == (3, 30)
    # Rows that never had totals do not grow None-valued keys.
    sqlite_store.put_submission(_record("b"))
    assert "file_count" not in sqlite_store.get_submission("b", "1.1")


# --- card follow-ups ---------------------------------------------------------


class TestCard:
    def test_unprofiled_record_has_no_placeholders(self):
        card = build_dataset_card(_record())
        assert card["stats"]["file_types"] == []
        assert card["stats"]["size_human"] is None
        assert card["stats"]["file_count"] == 0
        assert card["stats"]["total_bytes"] == 0
        assert "profile_summary" not in card

    def test_known_size_is_humanised(self):
        card = build_dataset_card(_record(total_bytes=1536, file_count=2))
        assert card["stats"]["size_human"] == "1.5 KB"
        assert card["stats"]["file_count"] == 2

    def test_file_types_still_come_from_data_source_extensions(self):
        card = build_dataset_card(_record(mdata={"data_sources": ["https://x.org/a.csv"]}))
        assert card["stats"]["file_types"] == ["csv"]

    def test_listing_profile_summary_has_formats_and_totals_only(self):
        profile = backfill.build_listing_profile(
            FakeLister({ROOT: [_f("a.csv", 10), _f("b.csv", 20)]}), ENDPOINT, ROOT, source_id="ds",
        )
        card = build_dataset_card(_record(dataset_profile=json.dumps(profile)))
        assert card["profile_summary"] == {
            "total_files": 2,
            "total_bytes": 30,
            "formats": {"csv": {"count": 2, "bytes": 30}},
        }


# --- preview routes on a listing-only profile --------------------------------


@pytest.fixture()
def api(tmp_path, monkeypatch):
    from v2.app import app
    from v2.app.middleware import reset_middleware_state
    from v2.storage import reset_storage_backend

    db = tmp_path / "store.db"
    for key, value in {
        "STORE_BACKEND": "sqlite", "SQLITE_PATH": str(db), "ASYNC_SQLITE_PATH": str(db),
        "ASYNC_DISPATCH_MODE": "inline", "STORAGE_BACKEND": "local",
        "FILE_STORE_PATH": str(tmp_path / "files"), "AUTH_MODE": "dev",
        "LOCAL_DEV_AUTH": "true", "USE_MOCK_DATACITE": "true", "USE_MOCK_SEARCH": "true",
    }.items():
        monkeypatch.setenv(key, value)
    reset_storage_backend()
    reset_middleware_state()
    yield TestClient(app)
    reset_storage_backend()
    reset_middleware_state()


def test_preview_routes_serve_a_listing_profile(api):
    from v2.store import get_store

    store = get_store()
    store.put_submission(_record("lp"))
    profile = backfill.build_listing_profile(
        FakeLister({ROOT: [_f("a.csv", 10), _d("d")], f"{ROOT}d/": [_f("b.h5", 5)]}),
        ENDPOINT, ROOT, source_id="lp",
    )
    store.update_listing_profile("lp", "1.1", json.dumps(profile), 2, 15)

    files = api.get("/preview/lp/files")
    assert files.status_code == 200
    assert files.json()["files"] == [
        {"path": "a.csv", "filename": "a.csv", "size_bytes": 10, "content_type": None, "format": "csv"},
        {"path": "d/b.h5", "filename": "b.h5", "size_bytes": 5, "content_type": None, "format": "h5"},
    ]
    detail = api.get("/preview/lp/files/d/b.h5")
    assert detail.status_code == 200
    assert detail.json()["file"]["size_bytes"] == 5

    sample = api.get("/preview/lp/sample")
    assert sample.status_code == 200
    assert sample.json()["message"] == "No previewable data found"

    whole = api.get("/preview/lp", params={"track": "false"})
    assert whole.status_code == 200
    assert whole.json()["profile"]["truncated"] is False

    card = api.get("/card/lp").json()["card"]
    assert card["stats"]["file_count"] == 2
    assert card["stats"]["size_human"] == "15 B"
    assert "tabular_summary" not in card["profile_summary"]
