"""Tests for scripts/backfill_prior_version_acl.py (one-off prior-version ACL repair)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from v2 import search  # noqa: E402
from v2.app import app, middleware  # noqa: E402
from v2.scripts import backfill_prior_version_acl as backfill_mod  # noqa: E402
from v2.search_client import reset_search_client  # noqa: E402
from v2.storage import reset_storage_backend  # noqa: E402
from v2.store import get_store, publish_lock  # noqa: E402

OWNER = {"X-User-Id": "owner-user"}
CURATOR = {"X-User-Id": "curator-user"}
ALLOWED = "urn:globus:auth:identity:allowed-user"
SECOND = "urn:globus:auth:identity:second-user"

BASE = {
    "title": "Backfill Dataset",
    "authors": [{"name": "Jane Researcher"}],
    "description": "Prior-version ACL backfill test dataset.",
    "data_sources": ["https://example.com/data.csv"],
}


@pytest.fixture()
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_path = tmp_path / "store.db"
    monkeypatch.setenv("STORE_BACKEND", "sqlite")
    monkeypatch.setenv("SQLITE_PATH", str(db_path))
    monkeypatch.setenv("ASYNC_SQLITE_PATH", str(db_path))
    monkeypatch.setenv("ASYNC_DISPATCH_MODE", "inline")
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.setenv("FILE_STORE_PATH", str(tmp_path / "files"))
    monkeypatch.setenv("EMBEDDING_SNAPSHOT_DIR", str(tmp_path / "snapshots"))
    monkeypatch.delenv("EMBEDDING_SNAPSHOT_BUCKET", raising=False)
    monkeypatch.setenv("AUTH_MODE", "dev")
    monkeypatch.setenv("LOCAL_DEV_AUTH", "true")
    monkeypatch.setenv("ALLOW_ALL_CURATORS", "false")
    monkeypatch.setenv("CURATOR_USER_IDS", "curator-user")
    monkeypatch.setenv("USE_MOCK_DATACITE", "true")
    monkeypatch.setenv("USE_MOCK_SEARCH", "true")
    reset_storage_backend()
    middleware.reset_middleware_state()
    reset_search_client()
    search.invalidate_author_index()
    yield tmp_path
    reset_storage_backend()
    middleware.reset_middleware_state()
    reset_search_client()
    search.invalidate_author_index()


def _publish(client: TestClient) -> str:
    resp = client.post("/submit", headers=OWNER, json=BASE)
    assert resp.status_code == 200, resp.text
    source_id = resp.json()["source_id"]
    approved = client.post(f"/curation/{source_id}/approve", headers=CURATOR, json={})
    assert approved.status_code == 200, approved.text
    return source_id


def _set_acl(source_id: str, version: str, acl) -> None:
    store = get_store()
    row = dict(store.get_submission(source_id, version))
    row["acl"] = acl
    store.upsert_submission(row)


def _legacy_restricted_dataset(client: TestClient) -> str:
    """v1.0 public + v1.1 restricted: the shape left by pre-branch restrictions."""
    source_id = _publish(client)
    edit = client.post(f"/submissions/{source_id}/metadata", headers=OWNER, json={"acl": [ALLOWED]})
    assert edit.status_code == 200, edit.text
    assert edit.json()["new_version"] == "1.1"
    _set_acl(source_id, "1.0", ["public"])
    return source_id


def test_backfill_closes_versioned_public_reads_and_is_idempotent(env):
    client = TestClient(app)
    source_id = _legacy_restricted_dataset(client)
    public_reads = (
        f"/card/{source_id}?version=1.0",
        f"/citation/{source_id}?version=1.0",
        f"/versions/{source_id}",
        f"/stats/{source_id}",
    )
    assert all(client.get(p).status_code == 200 for p in public_reads)

    store = get_store()
    dry = backfill_mod.backfill(store, execute=False)
    assert dry["mode"] == "dry-run"
    assert dry["planned"] == [{"source_id": source_id, "versions": ["1.0"], "target_acl": [ALLOWED]}]
    assert store.get_submission(source_id, "1.0")["acl"] == ["public"], "dry run must not write"

    updated_at_before = store.get_submission(source_id, "1.0").get("updated_at")
    done = backfill_mod.backfill(store, execute=True)
    assert done["versions_written"] == 1
    assert done["locked_source_ids"] == []
    row = store.get_submission(source_id, "1.0")
    assert row["acl"] == [ALLOWED]
    assert row.get("updated_at") == updated_at_before, "a visibility repair must not bump updated_at"

    for path in public_reads:
        assert client.get(path).status_code == 404, path
    assert client.get(f"/card/{source_id}?version=1.0", headers={"X-User-Id": "allowed-user"}).status_code == 200

    again = backfill_mod.backfill(store, execute=True)
    assert again["datasets_to_update"] == 0
    assert again["versions_written"] == 0


def test_backfill_leaves_public_pending_and_stricter_versions_alone(env):
    client = TestClient(app)
    public_id = _publish(client)

    source_id = _legacy_restricted_dataset(client)
    # Restrict further at v1.2 to [ALLOWED] while v1.1 is already a subset-equal
    # ACL; give v1.0 a narrower-than-target ACL so it must be left alone.
    _set_acl(source_id, "1.0", [SECOND])
    # A pending newer version with its own requested ACL must not be touched.
    pending = client.post(
        "/submit",
        headers=OWNER,
        json={**BASE, "source_id": source_id, "update": True, "acl": [SECOND],
              "data_sources": ["https://example.com/v2.csv"]},
    )
    assert pending.status_code == 200, pending.text
    pending_version = pending.json()["version"]

    report = backfill_mod.backfill(get_store(), execute=True)
    planned_ids = {p["source_id"] for p in report["planned"]}
    assert public_id not in planned_ids
    # v1.0 has [SECOND], which is NOT a subset of [ALLOWED]: it is broader for
    # SECOND and gets tightened. v1.1 already equals the target.
    assert report["planned"] == [{"source_id": source_id, "versions": ["1.0"], "target_acl": [ALLOWED]}]
    store = get_store()
    assert store.get_submission(source_id, "1.0")["acl"] == [ALLOWED]
    assert store.get_submission(source_id, "1.1")["acl"] == [ALLOWED]
    assert store.get_submission(source_id, pending_version)["acl"] == [SECOND]
    assert store.get_submission(public_id, "1.0")["acl"] == ["public"]


def test_plan_dataset_treats_unreadable_prior_acl_as_broader_and_flags_unreadable_target():
    versions = [
        {"version": "1.0", "status": "published", "acl": "not-json[", "dataset_mdata": "{}"},
        {"version": "1.1", "status": "published", "acl": [ALLOWED], "dataset_mdata": "{}"},
    ]
    # "not-json[" is a plain string (not a JSON list), read as a single principal.
    plan = backfill_mod.plan_dataset(versions)
    assert plan["action"] == "update" and plan["versions"] == ["1.0"]

    unreadable_prior = [
        {"version": "1.0", "status": "published", "acl": 42, "dataset_mdata": "{}"},
        {"version": "1.1", "status": "published", "acl": [ALLOWED], "dataset_mdata": "{}"},
    ]
    assert backfill_mod.plan_dataset(unreadable_prior)["versions"] == ["1.0"]

    unreadable_target = [
        {"version": "1.0", "status": "published", "acl": ["public"], "dataset_mdata": "{}"},
        {"version": "1.1", "status": "published", "acl": 42, "dataset_mdata": "{}"},
    ]
    assert backfill_mod.plan_dataset(unreadable_target)["action"] == "unreadable"


def test_backfill_skips_dataset_whose_publish_lock_is_held(env):
    client = TestClient(app)
    source_id = _legacy_restricted_dataset(client)
    store = get_store()
    with publish_lock(store, source_id):
        report = backfill_mod.backfill(store, execute=True, lock_wait_seconds=0)
    assert report["locked_source_ids"] == [source_id]
    assert store.get_submission(source_id, "1.0")["acl"] == ["public"]


def test_main_refuses_prod_writes_without_allow_prod(env, capsys):
    code = backfill_mod.main(["--env", "prod", "--execute", "--no-stack"])
    assert code == 2
    assert "--allow-prod" in capsys.readouterr().err
