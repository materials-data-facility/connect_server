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
    # Direct ?version=1.0 reads still hit the un-backfilled row before backfill,
    # whereas /versions and /stats already return 404 via newer-published-version
    # defense-in-depth.
    versioned_public_reads = (
        f"/card/{source_id}?version=1.0",
        f"/citation/{source_id}?version=1.0",
    )
    assert all(client.get(p).status_code == 200 for p in versioned_public_reads)
    assert client.get(f"/versions/{source_id}").status_code == 404
    assert client.get(f"/stats/{source_id}").status_code == 404

    store = get_store()
    # Record counters + link_health to ensure targeted update never clobbers them
    store.increment_counter(source_id, "1.0", "view_count")
    store.increment_counter(source_id, "1.0", "download_count")
    store.update_link_health(source_id, "1.0", {"status": "ok", "checked_at": "2026-01-01T00:00:00Z"})

    dry = backfill_mod.backfill(store, execute=False)
    assert dry["mode"] == "dry-run"
    assert dry["planned"] == [{"source_id": source_id, "versions": ["1.0"], "target_acl": [ALLOWED]}]
    assert dry["errors"] == []
    assert store.get_submission(source_id, "1.0")["acl"] == ["public"], "dry run must not write"

    before_row = store.get_submission(source_id, "1.0")
    updated_at_before = before_row.get("updated_at")
    views_before = before_row.get("view_count")
    downloads_before = before_row.get("download_count")
    done = backfill_mod.backfill(store, execute=True)
    assert done["versions_written"] == 1
    assert done["locked_source_ids"] == []
    assert done["errors"] == []
    row = store.get_submission(source_id, "1.0")
    assert row["acl"] == [ALLOWED]
    assert row.get("updated_at") == updated_at_before, "a visibility repair must not bump updated_at"
    assert row.get("view_count") == views_before and views_before >= 1
    assert row.get("download_count") == downloads_before and downloads_before >= 1
    assert row.get("link_health", {}).get("status") == "ok"

    for path in versioned_public_reads + (f"/versions/{source_id}", f"/stats/{source_id}"):
        assert client.get(path).status_code == 404, path
    assert client.get(f"/card/{source_id}?version=1.0", headers={"X-User-Id": "allowed-user"}).status_code == 200

    again = backfill_mod.backfill(store, execute=True)
    assert again["datasets_to_update"] == 0
    assert again["versions_written"] == 0


def test_backfill_leaves_public_pending_and_stricter_subset_versions_alone(env):
    client = TestClient(app)
    public_id = _publish(client)

    # Dataset with v1.0 narrower subset [ALLOWED] and v1.1 broader [ALLOWED, SECOND]:
    # backfill must preserve v1.0's narrower subset [ALLOWED] (never widen to [ALLOWED, SECOND])
    # and must leave a pending v2.0 untouched.
    source_id = _publish(client)
    edit = client.post(
        f"/submissions/{source_id}/metadata",
        headers=OWNER,
        json={"acl": [ALLOWED, SECOND]},
    )
    assert edit.status_code == 200, edit.text
    assert edit.json()["new_version"] == "1.1"
    _set_acl(source_id, "1.0", [ALLOWED])  # Strict subset of [ALLOWED, SECOND]

    # A pending newer version requesting public (widening) must not be touched by
    # backfill and must not trigger D3 on submit.
    pending = client.post(
        "/submit",
        headers=OWNER,
        json={
            **BASE,
            "source_id": source_id,
            "update": True,
            "acl": ["public"],
            "data_sources": ["https://example.com/v2.csv"],
        },
    )
    assert pending.status_code == 200, pending.text
    pending_version = pending.json()["version"]

    # Second dataset where v1.0 has disjoint [SECOND] and v1.1 has [ALLOWED]:
    # v1.0 lets in SECOND (not in target), so backfill MUST tighten v1.0 to [ALLOWED].
    disjoint_id = _legacy_restricted_dataset(client)
    _set_acl(disjoint_id, "1.0", [SECOND])

    report = backfill_mod.backfill(get_store(), execute=True)
    planned_ids = {p["source_id"] for p in report["planned"]}
    assert public_id not in planned_ids
    assert source_id not in planned_ids, "narrower subset [ALLOWED] must not be widened to [ALLOWED, SECOND]"
    assert report["planned"] == [{"source_id": disjoint_id, "versions": ["1.0"], "target_acl": [ALLOWED]}]

    store = get_store()
    assert store.get_submission(source_id, "1.0")["acl"] == [ALLOWED]
    assert store.get_submission(source_id, "1.1")["acl"] == [ALLOWED, SECOND]
    assert store.get_submission(source_id, pending_version)["acl"] == ["public"]
    assert store.get_submission(disjoint_id, "1.0")["acl"] == [ALLOWED]
    assert store.get_submission(public_id, "1.0")["acl"] == ["public"]


def test_plan_dataset_handles_mixed_public_acl_and_non_numeric_versions():
    # Legacy malformed mixed ["public", ALLOWED] on newest published version MUST
    # be treated as public and NEVER copied onto an older restricted version.
    mixed_newest = [
        {"version": "1.0", "status": "published", "acl": [SECOND], "dataset_mdata": "{}"},
        {"version": "1.1", "status": "published", "acl": ["public", ALLOWED], "dataset_mdata": "{}"},
    ]
    mixed_plan = backfill_mod.plan_dataset(mixed_newest)
    assert mixed_plan["action"] == "public"
    assert mixed_plan["versions"] == []

    # Legacy malformed mixed ["public", SECOND] on an older version IS broader
    # than restricted [ALLOWED] and must be tightened.
    mixed_older = [
        {"version": "1.0", "status": "published", "acl": ["public", SECOND], "dataset_mdata": "{}"},
        {"version": "1.1", "status": "published", "acl": [ALLOWED], "dataset_mdata": "{}"},
    ]
    assert backfill_mod.plan_dataset(mixed_older)["versions"] == ["1.0"]

    # Non-numeric version segments (e.g. "1.0-beta") must sort cleanly without TypeError.
    non_numeric = [
        {"version": "1.0", "status": "published", "acl": ["public"], "dataset_mdata": "{}"},
        {"version": "1.0-beta", "status": "published", "acl": ["public"], "dataset_mdata": "{}"},
        {"version": "2.0", "status": "published", "acl": [ALLOWED], "dataset_mdata": "{}"},
    ]
    plan = backfill_mod.plan_dataset(non_numeric)
    assert plan["action"] == "update"
    assert plan["versions"] == ["1.0", "1.0-beta"]
    assert plan["target_acl"] == [ALLOWED]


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


def test_backfill_collects_per_dataset_errors_and_main_exits_nonzero(env, monkeypatch, capsys):
    client = TestClient(app)
    first_id = _legacy_restricted_dataset(client)
    second_id = _legacy_restricted_dataset(client)
    ordered = sorted([first_id, second_id])
    failing_id, succeeding_id = ordered[0], ordered[1]

    orig_apply = backfill_mod._apply_dataset

    def flaky_apply(store, source_id, lock_wait_seconds):
        if source_id == failing_id:
            raise RuntimeError("transient dynamodb throttle")
        return orig_apply(store, source_id, lock_wait_seconds)

    monkeypatch.setattr(backfill_mod, "_apply_dataset", flaky_apply)

    code = backfill_mod.main(["--env", "staging", "--execute", "--no-stack", "--json"])
    assert code == 1
    out = capsys.readouterr().out
    import json

    report = json.loads(out)
    assert report["versions_written"] == 1
    assert len(report["errors"]) == 1
    assert report["errors"][0]["source_id"] == failing_id
    assert "transient dynamodb throttle" in report["errors"][0]["error"]
    assert get_store().get_submission(succeeding_id, "1.0")["acl"] == [ALLOWED]


def test_main_exits_nonzero_on_unreadable_source_ids(env, capsys):
    store = get_store()
    # Write a raw row with unreadable JSON-bracket ACL in sqlite directly
    store.upsert_submission(
        {
            "source_id": "mdf-unreadable-acl",
            "version": "1.0",
            "status": "published",
            "acl": ["public"],
            "dataset_mdata": "{}",
        }
    )
    with store.conn:
        store.conn.execute(
            "UPDATE submissions SET acl = ? WHERE source_id = ? AND version = ?",
            ("42", "mdf-unreadable-acl", "1.0"),
        )
    code = backfill_mod.main(["--env", "staging", "--no-stack", "--json"])
    assert code == 1
    import json

    report = json.loads(capsys.readouterr().out)
    assert report["unreadable_source_ids"] == ["mdf-unreadable-acl"]


def test_main_refuses_prod_writes_without_allow_prod(env, capsys):
    code = backfill_mod.main(["--env", "prod", "--execute", "--no-stack"])
    assert code == 2
    assert "--allow-prod" in capsys.readouterr().err
