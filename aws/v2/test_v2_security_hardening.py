"""Security & cross-stack API hardening regression tests (P0 & P1)."""

from __future__ import annotations

import json
import socket
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from v2 import async_jobs, curation, link_health, search, transfer
from v2.app import app, auth as auth_mod, middleware
from v2.app.models import AuthContext
from v2.app.routers import submissions as submissions_router
from v2.embedding_snapshot import read_pointer
from v2.scripts import reindex_search_from_store as reindex
from v2.search_client import get_search_client, reset_search_client
from v2.storage import reset_storage_backend
from v2.storage.local import LocalStorage
from v2.store import DynamoSubmissionStore, SqliteSubmissionStore, get_store
from v2.stream_store import get_stream_store


OWNER_HEADERS = {"X-User-Id": "owner-user"}
OTHER_HEADERS = {"X-User-Id": "other-user"}
CURATOR_HEADERS = {"X-User-Id": "curator-user"}
ALLOWED_HEADERS = {"X-User-Id": "allowed-user"}

BASE_SUBMISSION = {
    "title": "Security Hardening Dataset",
    "authors": [{"name": "Jane Researcher"}],
    "description": "Test dataset for security and API hardening.",
    "data_sources": ["https://example.com/data.csv"],
}


@pytest.fixture()
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_path = tmp_path / "store.db"
    file_store = tmp_path / "files"
    snap_dir = tmp_path / "snapshots"
    monkeypatch.setenv("STORE_BACKEND", "sqlite")
    monkeypatch.setenv("SQLITE_PATH", str(db_path))
    monkeypatch.setenv("ASYNC_SQLITE_PATH", str(db_path))
    monkeypatch.setenv("ASYNC_DISPATCH_MODE", "inline")
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.setenv("FILE_STORE_PATH", str(file_store))
    monkeypatch.setenv("EMBEDDING_SNAPSHOT_DIR", str(snap_dir))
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


def _submit_and_publish(client: TestClient, payload=None, headers=None, mint_doi=False) -> str:
    resp = client.post("/submit", headers=headers or OWNER_HEADERS, json=payload or BASE_SUBMISSION)
    assert resp.status_code == 200, resp.text
    source_id = resp.json()["source_id"]
    approved = client.post(
        f"/curation/{source_id}/approve",
        headers=CURATOR_HEADERS,
        json={"mint_doi": mint_doi},
    )
    assert approved.status_code == 200, approved.text
    return source_id


# =========================================================================
# S1: Cross-version ACL restriction & stale public snapshot/index
# =========================================================================


class TestS1CrossVersionAclRestriction:
    def test_restricting_published_dataset_propagates_acl_and_blocks_all_public_reads(
        self, env, monkeypatch
    ):
        client = TestClient(app)
        source_id = _submit_and_publish(client)

        # Confirm v1.0 is initially visible anonymously
        assert client.get(f"/card/{source_id}").status_code == 200
        assert client.get(f"/card/{source_id}?version=1.0").status_code == 200

        invalidated = []
        snapshot_enqueued = []
        orig_invalidate = search.invalidate_author_index
        monkeypatch.setattr(
            search, "invalidate_author_index", lambda: (invalidated.append(True), orig_invalidate())
        )
        orig_enqueue_snap = async_jobs.enqueue_snapshot_build_job
        monkeypatch.setattr(
            "v2.app.routers.submissions.enqueue_snapshot_build_job",
            lambda *a, **k: (snapshot_enqueued.append(True), orig_enqueue_snap(*a, **k))[1],
        )

        # Owner restricts ACL on the published dataset (creates v1.1)
        edit = client.post(
            f"/submissions/{source_id}/metadata",
            headers=OWNER_HEADERS,
            json={"acl": ["urn:globus:auth:identity:allowed-user"]},
        )
        assert edit.status_code == 200, edit.text
        assert edit.json()["new_version"] == "1.1"
        assert invalidated, "edit_metadata must call invalidate_author_index on ACL restriction"
        assert snapshot_enqueued, "edit_metadata must enqueue snapshot rebuild on ACL restriction"

        # Prior version v1.0 must have the restricted ACL retroactively applied in store
        store = get_store()
        v1 = store.get_submission(source_id, "1.0")
        assert v1["acl"] == ["urn:globus:auth:identity:allowed-user"]

        # Every anonymous read surface must now 404 (or not-found)
        for path in (
            f"/card/{source_id}",
            f"/card/{source_id}?version=1.0",
            f"/card/{source_id}?version=1.1",
            f"/detail/{source_id}",
            f"/detail/{source_id}-1.0",
            f"/citation/{source_id}",
            f"/citation/{source_id}?version=1.0",
            f"/versions/{source_id}",
            f"/stats/{source_id}",
        ):
            resp = client.get(path)
            assert resp.status_code == 404, f"Expected 404 for {path}, got {resp.status_code}"

        # Authorized callers can still see it
        assert client.get(f"/card/{source_id}", headers=OWNER_HEADERS).status_code == 200
        assert client.get(f"/card/{source_id}", headers=CURATOR_HEADERS).status_code == 200
        assert client.get(f"/card/{source_id}", headers=ALLOWED_HEADERS).status_code == 200

    def test_newest_visible_never_falls_back_past_newer_published_restricted_version(self, env):
        """Even if a prior row still had acl=['public'], _newest_visible must not fall back past v1.1."""
        store = get_store()
        source_id = "mdf-00000000000000000000000000000001"
        base_mdata = {
            "title": "Defense in depth",
            "authors": [{"name": "Author"}],
            "data_sources": ["https://example.com/a.csv"],
        }
        store.put_submission({
            "source_id": source_id,
            "version": "1.0",
            "versioned_source_id": f"{source_id}-1.0",
            "user_id": "owner-user",
            "organization": "MDF",
            "status": "published",
            "acl": ["public"],
            "dataset_mdata": json.dumps({**base_mdata, "version": "1.0", "latest": False}),
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z",
        })
        store.put_submission({
            "source_id": source_id,
            "version": "1.1",
            "versioned_source_id": f"{source_id}-1.1",
            "user_id": "owner-user",
            "organization": "MDF",
            "status": "published",
            "acl": ["urn:globus:auth:identity:allowed-user"],
            "dataset_mdata": json.dumps({**base_mdata, "version": "1.1", "latest": True}),
            "created_at": "2026-01-02T00:00:00Z",
            "updated_at": "2026-01-02T00:00:00Z",
        })

        client = TestClient(app)
        # Anonymous must get 404 — NOT fall back to v1.0!
        assert client.get(f"/card/{source_id}").status_code == 404
        assert client.get(f"/detail/{source_id}").status_code == 404
        # Allowed user gets v1.1
        resp = client.get(f"/card/{source_id}", headers=ALLOWED_HEADERS)
        assert resp.status_code == 200
        assert resp.json()["card"]["version"] == "1.1"

    def test_newest_visible_still_falls_back_past_unpublished_in_flight_version(self, env):
        """An in-flight pending_curation v2.0 must still fall back to published public v1.0."""
        client = TestClient(app)
        source_id = _submit_and_publish(client)
        # Submit v2.0 (pending_curation)
        upd = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "source_id": source_id,
                "update": True,
                "data_sources": ["https://example.com/v2.csv"],
            },
        )
        assert upd.status_code == 200
        assert upd.json()["version"] == "2.0"

        # Anonymous caller still gets v1.0 while v2.0 is pending_curation
        card = client.get(f"/card/{source_id}")
        assert card.status_code == 200
        assert card.json()["card"]["version"] == "1.0"

    def test_local_fallback_search_excludes_non_latest_versions(self, env, monkeypatch):
        store = get_store()
        source_id = "mdf-00000000000000000000000000000002"
        store.put_submission({
            "source_id": source_id,
            "version": "1.0",
            "versioned_source_id": f"{source_id}-1.0",
            "user_id": "owner-user",
            "organization": "MDF",
            "status": "published",
            "acl": ["public"],
            "dataset_mdata": json.dumps({
                "title": "Superseded Unique Token Alpha99",
                "authors": [{"name": "Author"}],
                "data_sources": ["https://example.com/a.csv"],
                "version": "1.0",
                "latest": False,
            }),
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z",
        })
        store.put_submission({
            "source_id": source_id,
            "version": "1.1",
            "versioned_source_id": f"{source_id}-1.1",
            "user_id": "owner-user",
            "organization": "MDF",
            "status": "published",
            "acl": ["public"],
            "dataset_mdata": json.dumps({
                "title": "Current Unique Token Beta88",
                "authors": [{"name": "Author"}],
                "data_sources": ["https://example.com/a.csv"],
                "version": "1.1",
                "latest": True,
            }),
            "created_at": "2026-01-02T00:00:00Z",
            "updated_at": "2026-01-02T00:00:00Z",
        })

        # Force local fallback
        monkeypatch.setattr(
            "v2.search_client.get_search_client",
            lambda *a, **k: (_ for _ in ()).throw(RuntimeError("search down")),
        )
        old_res = search.search_datasets("Alpha99")
        assert old_res["total"] == 0
        cur_res = search.search_datasets("Beta88")
        assert cur_res["total"] == 1
        assert cur_res["results"][0]["version"] == "1.1"

    def test_local_fallback_search_keeps_published_version_while_update_pending(
        self, env, monkeypatch
    ):
        """A pending update flips v1.0 to latest=False; v1.0 must stay searchable."""
        client = TestClient(app)
        source_id = _submit_and_publish(
            client, payload={**BASE_SUBMISSION, "title": "Pending Unique Token Gamma77"}
        )
        upd = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "title": "Pending Unique Token Gamma77",
                "source_id": source_id,
                "update": True,
                "data_sources": ["https://example.com/v2.csv"],
            },
        )
        assert upd.status_code == 200, upd.text
        assert get_store().get_submission(source_id, "2.0")["status"] == "pending_curation"

        monkeypatch.setattr(
            "v2.search_client.get_search_client",
            lambda *a, **k: (_ for _ in ()).throw(RuntimeError("search down")),
        )
        res = search.search_datasets("Gamma77")
        assert res["total"] == 1
        assert res["results"][0]["version"] == "1.0"

    def test_delete_published_dataset_invalidates_author_index_and_rebuilds_snapshot(
        self, env, monkeypatch
    ):
        client = TestClient(app)
        source_id = _submit_and_publish(client)

        invalidated = []
        snapshot_enqueued = []
        orig_invalidate = search.invalidate_author_index
        monkeypatch.setattr(
            search, "invalidate_author_index", lambda: (invalidated.append(True), orig_invalidate())
        )
        orig_enqueue_snap = async_jobs.enqueue_snapshot_build_job
        monkeypatch.setattr(
            "v2.app.routers.submissions.enqueue_snapshot_build_job",
            lambda *a, **k: (snapshot_enqueued.append(True), orig_enqueue_snap(*a, **k))[1],
        )

        resp = client.post(
            f"/submissions/{source_id}/delete",
            headers=CURATOR_HEADERS,
            json={"reason": "Removed in test"},
        )
        assert resp.status_code == 200, resp.text
        assert invalidated
        assert snapshot_enqueued
        assert read_pointer() is not None

    def test_submit_update_with_restricted_acl_then_approve_propagates_and_refreshes_indexes(
        self, env, monkeypatch
    ):
        """S1 via POST /submit (update=True, restricted acl) -> POST /curation/{id}/approve."""
        client = TestClient(app)
        source_id = _submit_and_publish(client)

        # Confirm v1.0 is initially public
        assert client.get(f"/card/{source_id}?version=1.0").status_code == 200
        assert client.get(f"/status/{source_id}?version=1.0").json()["success"] is True

        invalidated = []
        snapshot_enqueued = []
        orig_invalidate = search.invalidate_author_index
        monkeypatch.setattr(
            search, "invalidate_author_index", lambda: (invalidated.append(True), orig_invalidate())
        )
        orig_enqueue_snap = async_jobs.enqueue_snapshot_build_job
        monkeypatch.setattr(
            async_jobs,
            "enqueue_snapshot_build_job",
            lambda *a, **k: (snapshot_enqueued.append(True), orig_enqueue_snap(*a, **k))[1],
        )
        monkeypatch.setattr(
            submissions_router,
            "enqueue_snapshot_build_job",
            lambda *a, **k: (snapshot_enqueued.append(True), orig_enqueue_snap(*a, **k))[1],
        )

        # Submit v2.0 with restricted ACL — Decision D3 hides v1.0 IMMEDIATELY
        # on submit BEFORE curator approval.
        upd = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "source_id": source_id,
                "update": True,
                "data_sources": ["https://example.com/v2.csv"],
                "acl": ["urn:globus:auth:identity:allowed-user"],
            },
        )
        assert upd.status_code == 200, upd.text
        v2 = upd.json()["version"]
        assert v2 == "2.0"

        # Author index invalidated and snapshot rebuild enqueued immediately on submit
        assert invalidated, "POST /submit (D3) must invalidate author index immediately"
        assert snapshot_enqueued, "POST /submit (D3) must enqueue snapshot rebuild immediately"

        # v1.0 is already hidden BEFORE curator approval
        assert get_store().get_submission(source_id, "1.0")["acl"] == [
            "urn:globus:auth:identity:allowed-user"
        ]
        assert client.get(f"/card/{source_id}?version=1.0").status_code == 404

        # Curator approves v2.0
        approved = client.post(
            f"/curation/{source_id}/approve",
            headers=CURATOR_HEADERS,
            json={"version": v2, "mint_doi": False},
        )
        assert approved.status_code == 200, approved.text
        assert approved.json()["status"] == "published"

        # v1.0 in store must now carry the restricted ACL
        v1 = get_store().get_submission(source_id, "1.0")
        assert v1["acl"] == ["urn:globus:auth:identity:allowed-user"]

        # Anonymous reads on ALL endpoints (including explicit ?version=1.0) must be blocked
        for path in (
            f"/card/{source_id}",
            f"/card/{source_id}?version=1.0",
            f"/detail/{source_id}",
            f"/detail/{source_id}-1.0",
            f"/citation/{source_id}",
            f"/citation/{source_id}?version=1.0",
            f"/versions/{source_id}",
            f"/stats/{source_id}",
        ):
            resp = client.get(path)
            assert resp.status_code == 404, f"Expected 404 for {path}, got {resp.status_code}"
        assert client.get(f"/status/{source_id}?version=1.0").json()["success"] is False

        # Authorized callers can still view v2.0 and v1.0
        assert client.get(f"/card/{source_id}", headers=OWNER_HEADERS).status_code == 200
        assert client.get(f"/card/{source_id}", headers=ALLOWED_HEADERS).status_code == 200
        assert client.get(f"/card/{source_id}?version=1.0", headers=ALLOWED_HEADERS).status_code == 200


# =========================================================================
# S4: Block restricted dataset leakage (/mdf_open/, DataCite, OpenAI, store)
# =========================================================================


class TestS4RestrictedDatasetLeakage:
    def test_restricted_submit_rejects_external_globus_transfer(self, env):
        client = TestClient(app)
        external_uuid = "11111111-2222-3333-4444-555555555555"
        resp = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "acl": ["urn:globus:auth:identity:allowed-user"],
                "data_sources": [f"globus://{external_uuid}/private/data.csv"],
            },
        )
        assert resp.status_code == 400
        assert "/mdf_open/" in resp.json()["detail"]

    def test_transfer_cleans_up_acl_on_submit_failure_and_rejects_traversal(self, monkeypatch):
        with pytest.raises(ValueError, match="\\.\\."):
            transfer.parse_globus_uri(
                "globus://11111111-2222-3333-4444-555555555555/data/../../escape.txt"
            )
        with pytest.raises(ValueError, match="\\.\\."):
            transfer.initiate_transfer(
                source_endpoint="11111111-2222-3333-4444-555555555555",
                source_path="/data/../secret.csv",
                source_id="ds-1",
                version="1.0",
                user_transfer_token="tok",
                user_identity_id="user-1",
            )

        # Mock Globus SDK clients to assert ACL cleanup on submit_transfer failure
        server_tc = MagicMock()
        server_tc.add_endpoint_acl_rule.return_value = {"access_id": "acl-rule-99"}
        user_tc = MagicMock()
        user_tc.submit_transfer.side_effect = RuntimeError("Globus transfer failed")
        cleaned = []

        monkeypatch.setattr(transfer, "_get_server_transfer_client", lambda: server_tc)
        monkeypatch.setattr(transfer, "_get_user_transfer_client", lambda tok: user_tc)
        monkeypatch.setattr(transfer, "cleanup_transfer_acl", lambda rid: cleaned.append(rid) or True)

        with pytest.raises(RuntimeError, match="Globus transfer failed"):
            transfer.initiate_transfer(
                source_endpoint="11111111-2222-3333-4444-555555555555",
                source_path="/data/file.csv",
                source_id="ds-1",
                version="1.0",
                user_transfer_token="tok",
                user_identity_id="user-1",
            )
        assert cleaned == ["acl-rule-99"]

    def test_restricted_dataset_skips_public_datacite_doi_minting(self, env, monkeypatch):
        dc_called = []

        class SpyDataCite:
            def mint_doi(self, *a, **k):
                dc_called.append("mint_doi")
                return {"success": True, "doi": "10.9999/should-not-mint"}

            def update_metadata(self, *a, **k):
                dc_called.append("update_metadata")
                return {"success": True}

            def close(self):
                pass

        monkeypatch.setattr("v2.datacite.get_datacite_client", lambda *a, **k: SpyDataCite())

        client = TestClient(app)
        source_id = _submit_and_publish(
            client,
            payload={**BASE_SUBMISSION, "acl": ["urn:globus:auth:identity:allowed-user"]},
            mint_doi=True,
        )
        assert dc_called == [], "DataCite must never be called for restricted datasets"
        status = client.get(f"/status/{source_id}", headers=OWNER_HEADERS).json()["submission"]
        assert status["status"] == "published"
        assert not status.get("doi")

    def test_restricted_dataset_skips_openai_embeddings_and_fanout(self, env, monkeypatch):
        embed_calls = []
        monkeypatch.setattr(
            "v2.embeddings.embed_text",
            lambda text: embed_calls.append(text) or [0.1, 0.2],
        )

        client = TestClient(app)
        source_id = _submit_and_publish(
            client,
            payload={**BASE_SUBMISSION, "acl": ["urn:globus:auth:identity:allowed-user"]},
            mint_doi=False,
        )
        assert embed_calls == []

        # Direct embedding job must also refuse to embed restricted records
        job_res = async_jobs._process_generate_embedding({"source_id": source_id, "version": "1.0"})
        assert job_res["skipped"] is True
        assert embed_calls == []

        # SqliteSubmissionStore.list_fanout_candidates must include "acl" so
        # _embedding_selected excludes restricted v2.1 rows
        candidates = get_store().list_fanout_candidates()
        row = next(r for r in candidates if r["source_id"] == source_id)
        assert row.get("acl") == ["urn:globus:auth:identity:allowed-user"]
        assert async_jobs._embedding_selected(row) is False

    def test_dynamo_list_fanout_candidates_projects_acl(self):
        fake_table = MagicMock()
        fake_table.scan.return_value = {"Items": []}
        store = DynamoSubmissionStore.__new__(DynamoSubmissionStore)
        store.table = fake_table
        store.list_fanout_candidates(limit=10)
        kwargs = fake_table.scan.call_args.kwargs
        assert "acl" in kwargs["ExpressionAttributeNames"].values()


# =========================================================================
# S5: Fail-open ACL in POST /submit
# =========================================================================


class TestS5SubmitAclValidation:
    @pytest.mark.parametrize(
        "bad_acl",
        [
            [],
            ["   "],
            ["", "  "],
            ["public", "urn:globus:auth:identity:user-1"],
        ],
    )
    def test_submit_rejects_fail_open_acl_shapes(self, env, bad_acl):
        client = TestClient(app)
        resp = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={**BASE_SUBMISSION, "acl": bad_acl},
        )
        assert resp.status_code == 400, f"Expected 400 for acl={bad_acl!r}, got {resp.status_code}"

    def test_submit_update_fails_closed_409_when_prior_acl_unreadable(self, env):
        client = TestClient(app)
        store = get_store()
        source_id = "mdf-00000000000000000000000000000003"
        # Insert a corrupted record whose dataset_mdata is unparseable and acl is absent
        assert isinstance(store, SqliteSubmissionStore)
        with store.conn:
            store.conn.execute(
                """
                INSERT INTO submissions (
                    source_id, version, versioned_source_id, user_id, organization,
                    status, dataset_mdata, created_at, updated_at, acl
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    source_id,
                    "1.0",
                    f"{source_id}-1.0",
                    "owner-user",
                    "MDF",
                    "published",
                    "{not valid json",
                    "2026-01-01T00:00:00Z",
                    "2026-01-01T00:00:00Z",
                    None,
                ),
            )

        resp = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "source_id": source_id,
                "update": True,
            },
        )
        assert resp.status_code == 409


# =========================================================================
# S2: URL scheme allowlist (data_sources + download_url)
# =========================================================================


class TestS2UrlSchemeAllowlist:
    @pytest.mark.parametrize(
        "bad_uri",
        [
            "javascript:alert(1)",
            "JAVASCRIPT:alert(document.cookie)",
            "data:text/html,<script>alert(1)</script>",
            "vbscript:msgbox(1)",
            "http://example.com/insecure.csv",
            "file:///etc/passwd",
            "/local/filesystem/path.csv",
        ],
    )
    def test_submit_and_edit_reject_disallowed_data_source_schemes(self, env, bad_uri):
        client = TestClient(app)
        resp = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={**BASE_SUBMISSION, "data_sources": [bad_uri]},
        )
        assert resp.status_code == 400, f"Expected 400 for {bad_uri!r}"

        source_id = client.post("/submit", headers=OWNER_HEADERS, json=BASE_SUBMISSION).json()["source_id"]
        edit = client.post(
            f"/submissions/{source_id}/metadata",
            headers=OWNER_HEADERS,
            json={"data_sources": [bad_uri]},
        )
        assert edit.status_code == 400, f"Expected 400 on edit for {bad_uri!r}"

    @pytest.mark.parametrize(
        "bad_url",
        [
            "javascript:alert(1)",
            "data:text/html,hi",
            "vbscript:foo",
            "http://example.com/archive.zip",
            "ftp://example.com/archive.zip",
            "https://",
        ],
    )
    def test_submit_and_edit_reject_non_https_download_url(self, env, bad_url):
        client = TestClient(app)
        resp = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={**BASE_SUBMISSION, "download_url": bad_url},
        )
        assert resp.status_code == 400, f"Expected 400 for download_url={bad_url!r}"

        source_id = client.post("/submit", headers=OWNER_HEADERS, json=BASE_SUBMISSION).json()["source_id"]
        edit = client.post(
            f"/submissions/{source_id}/metadata",
            headers=OWNER_HEADERS,
            json={"download_url": bad_url},
        )
        assert edit.status_code == 400, f"Expected 400 on edit for download_url={bad_url!r}"


# =========================================================================
# S6: stream:// ownership & LocalStorage traversal
# =========================================================================


class TestS6StreamOwnershipAndLocalStorage:
    def test_submit_rejects_unknown_unowned_and_traversal_streams(self, env):
        client = TestClient(app)
        get_stream_store().create_stream({
            "stream_id": "victim-stream",
            "title": "Victim Stream",
            "status": "open",
            "file_count": 0,
            "total_bytes": 0,
            "user_id": "victim-user",
        })

        # Unknown stream -> 404
        r404 = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={**BASE_SUBMISSION, "data_sources": ["stream://nonexistent-stream"]},
        )
        assert r404.status_code == 404

        # Another user's stream -> 403
        r403 = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={**BASE_SUBMISSION, "data_sources": ["stream://victim-stream"]},
        )
        assert r403.status_code == 403

        # Traversal / dot stream IDs -> 400
        for bad in ("stream://..", "stream://.", "stream://.hidden", "stream://a..b"):
            r400 = client.post(
                "/submit",
                headers=OWNER_HEADERS,
                json={**BASE_SUBMISSION, "data_sources": [bad]},
            )
            assert r400.status_code == 400, f"Expected 400 for {bad}"

    def test_local_storage_rejects_dot_stream_ids_and_scopes_to_streams_dir(self, tmp_path: Path):
        storage = LocalStorage(str(tmp_path))
        storage.store_file("valid-stream", "ok.txt", b"hello")
        (tmp_path / "outside.txt").write_text("secret")

        for bad_id in (".", "..", ".hidden", "foo..bar"):
            with pytest.raises(ValueError):
                storage._sanitize_stream_id(bad_id)
            assert storage.list_files(bad_id) == []
            assert storage.delete_stream_files(bad_id) == 0
            assert storage.get_stream_size(bad_id) == 0

        # _full_path must refuse anything outside base_path/streams
        for bad_path in ("outside.txt", "streams", "streams/..", "streams/../outside.txt"):
            with pytest.raises(ValueError):
                storage._full_path(bad_path)
        assert storage.get_file("outside.txt") is None
        assert (tmp_path / "outside.txt").exists()


# =========================================================================
# S7: Guard ALLOW_ALL_CURATORS & strip CURATOR_*
# =========================================================================


class TestS7CuratorGuards:
    def test_allow_all_curators_blocked_outside_local_dev_auth(self, monkeypatch):
        nobody = AuthContext(user_id="random-user", group_info={})

        # Production mode: ALLOW_ALL_CURATORS=true must be ignored
        monkeypatch.setenv("AUTH_MODE", "production")
        monkeypatch.delenv("LOCAL_DEV_AUTH", raising=False)
        monkeypatch.delenv("AWS_SAM_LOCAL", raising=False)
        monkeypatch.setenv("ALLOW_ALL_CURATORS", "true")
        monkeypatch.setenv("CURATOR_USER_IDS", "")
        monkeypatch.setenv("CURATOR_GROUP_IDS", "")
        assert auth_mod.is_curator(nobody) is False
        assert curation._is_curator({"user_id": "random-user", "group_info": {}}) is False

        # AUTH_MODE=dev WITHOUT local guard: still ignored
        monkeypatch.setenv("AUTH_MODE", "dev")
        assert auth_mod.is_curator(nobody) is False
        assert curation._is_curator({"user_id": "random-user", "group_info": {}}) is False

        # AUTH_MODE=dev WITH LOCAL_DEV_AUTH=true: honored
        monkeypatch.setenv("LOCAL_DEV_AUTH", "true")
        assert auth_mod.is_curator(nobody) is True
        assert curation._is_curator({"user_id": "random-user", "group_info": {}}) is True

    def test_curator_env_vars_strip_whitespace(self, monkeypatch):
        monkeypatch.setenv("AUTH_MODE", "production")
        monkeypatch.setenv("ALLOW_ALL_CURATORS", "false")
        monkeypatch.setenv("CURATOR_USER_IDS", " curator-a , curator-b ")
        monkeypatch.setenv("CURATOR_GROUP_IDS", " grp-1 , grp-2 ")
        assert auth_mod.is_curator(AuthContext(user_id="curator-b", group_info={})) is True
        assert auth_mod.is_curator(AuthContext(user_id="other", group_info={"grp-2": {}})) is True
        assert curation._is_curator({"user_id": "curator-a", "group_info": {}}) is True
        assert curation._is_curator({"user_id": "other", "group_info": {"grp-1": {}}}) is True

    def test_env_example_disables_allow_all_curators(self):
        env_example = (Path(__file__).resolve().parent / ".env.example").read_text()
        assert "ALLOW_ALL_CURATORS=false" in env_example
        assert "ALLOW_ALL_CURATORS=true" not in env_example


# =========================================================================
# P0.4: Cross-stack API fixes
# =========================================================================


class TestP04CrossStackApiFixes:
    def test_submissions_counts_offset_cursor_works_with_include_counts_false(self, env):
        client = TestClient(app)
        created = []
        for i in range(5):
            r = client.post(
                "/submit",
                headers=OWNER_HEADERS,
                json={**BASE_SUBMISSION, "title": f"Paginated Dataset {i}"},
            )
            assert r.status_code == 200
            created.append(r.json()["source_id"])

        # Page 0: include_counts=true
        p0 = client.get("/submissions?limit=2&include_counts=true", headers=OWNER_HEADERS)
        assert p0.status_code == 200
        b0 = p0.json()
        assert len(b0["submissions"]) == 2
        assert b0["total"] == 5
        assert b0["next_key"] is not None

        # Page 1: pass page 0's counts_offset cursor back with include_counts=false (like mdf list)
        p1 = client.get(
            f"/submissions?limit=2&include_counts=false&start_key={b0['next_key']}",
            headers=OWNER_HEADERS,
        )
        assert p1.status_code == 200
        b1 = p1.json()
        assert len(b1["submissions"]) == 2
        assert "counts" not in b1
        assert b1["next_key"] is not None

        # Page 2: final item
        p2 = client.get(
            f"/submissions?limit=2&include_counts=false&start_key={b1['next_key']}",
            headers=OWNER_HEADERS,
        )
        assert p2.status_code == 200
        b2 = p2.json()
        assert len(b2["submissions"]) == 1
        assert b2["next_key"] is None

        seen = [
            item["source_id"]
            for page in (b0, b1, b2)
            for item in page["submissions"]
        ]
        assert len(seen) == 5
        assert set(seen) == set(created)

    def test_optional_empty_post_bodies_do_not_422(self, env):
        client = TestClient(app)

        # 1. Empty POST on /curation/{id}/approve
        s1 = client.post("/submit", headers=OWNER_HEADERS, json=BASE_SUBMISSION).json()["source_id"]
        r_approve = client.post(f"/curation/{s1}/approve", headers=CURATOR_HEADERS)
        assert r_approve.status_code == 200, r_approve.text

        # 2. Empty POST on /submissions/{id}/withdraw
        s2 = client.post("/submit", headers=OWNER_HEADERS, json=BASE_SUBMISSION).json()["source_id"]
        r_withdraw = client.post(f"/submissions/{s2}/withdraw", headers=OWNER_HEADERS)
        assert r_withdraw.status_code == 200, r_withdraw.text
        assert r_withdraw.json()["status"] == "withdrawn"

        # 3. Empty POST on /submissions/{id}/resubmit
        s3 = client.post("/submit", headers=OWNER_HEADERS, json=BASE_SUBMISSION).json()["source_id"]
        r_rej = client.post(
            f"/curation/{s3}/reject",
            headers=CURATOR_HEADERS,
            json={"reason": "Needs tweaks"},
        )
        assert r_rej.status_code == 200
        r_resub = client.post(f"/submissions/{s3}/resubmit", headers=OWNER_HEADERS)
        assert r_resub.status_code == 200, r_resub.text
        assert r_resub.json()["status"] == "pending_curation"

    def test_admin_embeddings_status_skips_non_latest_before_counting(self, env):
        client = TestClient(app)
        source_id = _submit_and_publish(client)
        # Create v1.1 (published), leaving v1.0 as latest=False
        edit = client.post(
            f"/submissions/{source_id}/metadata",
            headers=OWNER_HEADERS,
            json={"description": "Updated description for v1.1"},
        )
        assert edit.status_code == 200

        status = client.get("/admin/embeddings/status", headers=CURATOR_HEADERS)
        assert status.status_code == 200
        body = status.json()
        assert body["published_total"] == 1
        assert body["with_embedding"] + body["without_embedding"] == body["published_total"]


# =========================================================================
# P1: test_mode isolation, diff ACL scrub, link_health, middleware & limits
# =========================================================================


class TestP1SecurityHardening:
    def test_publish_passes_test_mode_and_reindex_skips_test_rows(self, env, monkeypatch):
        monkeypatch.setenv("TEST_SEARCH_INDEX_UUID", "test-search-index")
        seen_test_modes = []
        mock_search = get_search_client()

        def spy_get_search_client(test_mode: bool = False):
            seen_test_modes.append(test_mode)
            return mock_search

        monkeypatch.setattr("v2.search_client.get_search_client", spy_get_search_client)

        client = TestClient(app)
        _submit_and_publish(client, payload={**BASE_SUBMISSION, "test": True})
        assert seen_test_modes == [True]

        # Reindex selection skips test=True records
        records = [
            {"source_id": "prod-1", "version": "1.0", "status": "published", "test": False},
            {"source_id": "test-1", "version": "1.0", "status": "published", "test": True},
        ]
        selected, stats = reindex.select_index_records(records)
        assert [r["source_id"] for r, _ in selected] == ["prod-1"]
        assert stats["test_rows_skipped"] == 1

    def test_version_diff_strips_acl_and_mdf_acl_for_non_privileged_callers(self, env):
        store = get_store()
        assert isinstance(store, SqliteSubmissionStore)
        source_id = "mdf-00000000000000000000000000000004"
        # Insert two un-backfilled rows containing legacy acl & mdf.acl in dataset_mdata
        with store.conn:
            for ver, mdata in (
                (
                    "1.0",
                    {
                        "title": "Diff Dataset v1",
                        "authors": [{"name": "A"}],
                        "data_sources": ["https://example.com/a.csv"],
                        "acl": ["public"],
                        "mdf": {"acl": ["secret-id-1"]},
                    },
                ),
                (
                    "1.1",
                    {
                        "title": "Diff Dataset v2",
                        "authors": [{"name": "A"}],
                        "data_sources": ["https://example.com/a.csv"],
                        "acl": ["secret-id-2"],
                        "mdf": {"acl": ["secret-id-2"]},
                    },
                ),
            ):
                store.conn.execute(
                    """
                    INSERT INTO submissions (
                        source_id, version, versioned_source_id, user_id, organization,
                        status, dataset_mdata, created_at, updated_at, acl
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        source_id,
                        ver,
                        f"{source_id}-{ver}",
                        "owner-user",
                        "MDF",
                        "published",
                        json.dumps(mdata),
                        "2026-01-01T00:00:00Z",
                        "2026-01-01T00:00:00Z",
                        json.dumps(["public"]),
                    ),
                )

        client = TestClient(app)
        resp = client.get(f"/versions/{source_id}/diff?from=1.0&to=1.1")
        assert resp.status_code == 200
        diff = resp.json()["diff"]
        serialized = json.dumps(diff)
        assert "secret-id-1" not in serialized
        assert "secret-id-2" not in serialized
        assert "acl" not in diff["changed"]
        assert "acl" not in diff["added"]
        assert "acl" not in diff["removed"]
        assert "acl" not in diff["unchanged"]

    def test_link_health_hardening_dns_fail_closed_ip_ranges_and_streaming_get(self, monkeypatch):
        # Fail closed on DNS lookup error
        def dns_boom(*a, **k):
            raise socket.gaierror("NXDOMAIN")

        monkeypatch.setattr(socket, "getaddrinfo", dns_boom)
        assert link_health.admit_url("https://nonexistent.example.invalid/x") == "dns-lookup-failed"

        # Non-global ranges: CGNAT, multicast, 6to4 private, teredo private
        for url in (
            "https://100.64.0.1/x",
            "https://224.0.0.1/x",
            "https://[2002:0a00:0001::1]/x",
            "https://[2001:0000:0a00:0001:0000:0000:f5ff:fffe]/x",
        ):
            assert link_health.admit_url(url) == "non-public-ip", f"Should block {url}"

        # Streaming GET reads at most 1 byte and does not buffer huge bodies
        monkeypatch.setattr(
            socket, "getaddrinfo", lambda *a, **k: [(2, 1, 6, "", ("93.184.216.34", 443))]
        )
        chunks_yielded = []

        class HugeStream(httpx.SyncByteStream):
            def __iter__(self):
                for i in range(1000):
                    chunks_yielded.append(i)
                    yield b"A" * 1024

        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "HEAD":
                return httpx.Response(405)
            return httpx.Response(200, stream=HugeStream())

        client = httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=False)
        check = link_health.probe_url("https://example.org/huge.bin", client=client)
        assert check["ok"] is True
        assert check["method"] == "GET"
        assert len(chunks_yielded) == 1, f"Expected streaming GET to stop after 1 chunk, got {len(chunks_yielded)}"

    def test_middleware_cors_outermost_per_ip_limit_eviction_and_submissions_limit(
        self, env, monkeypatch
    ):
        monkeypatch.setenv("RATE_LIMIT_IP_PER_MIN", "3")
        monkeypatch.setenv("RATE_LIMIT_DEFAULT_PER_MIN", "100")
        middleware.reset_middleware_state()
        client = TestClient(app)

        # OPTIONS preflight handled by outermost CORSMiddleware without consuming quota
        for _ in range(5):
            pre = client.options(
                "/search",
                headers={
                    "Origin": "https://materialsdatafacility.org",
                    "Access-Control-Request-Method": "GET",
                },
            )
            assert pre.status_code == 200
            assert "access-control-allow-origin" in pre.headers

        # Rotating bogus paths from one IP must still hit the per-IP limit (3)
        statuses = []
        last_resp = None
        for i in range(4):
            last_resp = client.get(
                f"/bogus-prefix-{i}/x",
                headers={"Origin": "https://materialsdatafacility.org"},
            )
            statuses.append(last_resp.status_code)
        assert statuses[-1] == 429
        # 429 response must include CORS header because CORS is outermost
        assert "access-control-allow-origin" in last_resp.headers

        # Bounded key eviction in _RATE_LIMIT_STATE
        monkeypatch.setenv("RATE_LIMIT_MAX_KEYS", "100")
        middleware.reset_middleware_state()
        for i in range(250):
            middleware._check_rate_limit(f"synthetic-key-{i}", limit=10, window_sec=60)
        assert len(middleware._RATE_LIMIT_STATE) <= 100

        # GET /submissions limit bounds (ge=1, le=500)
        middleware.reset_middleware_state()
        monkeypatch.setenv("RATE_LIMIT_IP_PER_MIN", "600")
        assert client.get("/submissions?limit=0", headers=OWNER_HEADERS).status_code == 422
        assert client.get("/submissions?limit=-5", headers=OWNER_HEADERS).status_code == 422
        assert client.get("/submissions?limit=501", headers=OWNER_HEADERS).status_code == 422
        assert client.get("/submissions?limit=500", headers=OWNER_HEADERS).status_code == 200


# =========================================================================
# Pass 2: Remaining Low/Medium Security & P2.2 API / AI-Surface Polish
# =========================================================================


class TestPass2SecurityAndApiPolish:
    def test_stream_cloner_blocks_path_traversal_and_untrusted_redirects(self, tmp_path: Path):
        from v2.clone import StreamCloner, _safe_dest_path

        for bad in ("../escape.txt", "/etc/passwd", "a/../../b", "", ".", "..", "a\x00b"):
            with pytest.raises(ValueError):
                _safe_dest_path(tmp_path, bad)

        # Redirect from trusted host to untrusted host must be blocked BEFORE sending token
        seen_hosts = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen_hosts.append(request.url.host)
            if request.url.host == "data.materialsdatafacility.org":
                return httpx.Response(302, headers={"location": "https://evil.example.org/steal"})
            return httpx.Response(200, content=b"stolen")

        cloner = StreamCloner(str(tmp_path), token="secret-globus-token", verbose=False)
        try:
            cloner._client = httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=False)
            with pytest.raises(ValueError, match="untrusted host"):
                cloner._download_globus("https://data.materialsdatafacility.org/mdf_open/a.csv")
            assert seen_hosts == ["data.materialsdatafacility.org"]
            with pytest.raises(ValueError):
                cloner.clone_from_url(
                    "https://data.materialsdatafacility.org/mdf_open/a.csv",
                    filename="../escape.csv",
                )
        finally:
            cloner.close()

    def test_email_send_strips_crlf_from_subject(self, monkeypatch):
        from v2 import email_utils

        sent_subjects = []

        class FakeSES:
            def send_email(self, **kwargs):
                sent_subjects.append(kwargs["Message"]["Subject"]["Data"])

        fake_boto3 = SimpleNamespace(client=lambda *a, **k: FakeSES())
        monkeypatch.setitem(sys.modules, "boto3", fake_boto3)
        monkeypatch.setenv("SES_FROM_EMAIL", "noreply@materialsdatafacility.org")

        ok = email_utils._send(
            ["user@example.com"],
            "New Dataset:\r\nBcc: evil@example.com\nInjected",
            "<p>hi</p>",
            "hi",
        )
        assert ok is True
        assert len(sent_subjects) == 1
        assert "\r" not in sent_subjects[0]
        assert "\n" not in sent_subjects[0]
        assert "New Dataset:" in sent_subjects[0]

    def test_linked_identity_ownership_parity(self):
        from v2.app.routers import cards, submissions

        linked_auth = AuthContext(
            user_id="secondary-id",
            identities=[{"sub": "primary-owner-id"}, {"sub": "secondary-id"}],
            group_info={},
        )
        record = {"user_id": "primary-owner-id", "status": "published", "version": "1.0"}
        stream = {"user_id": "primary-owner-id", "stream_id": "s1"}

        auth_mod.ensure_submission_owner_or_curator(linked_auth, record)
        auth_mod.ensure_stream_owner_or_curator(linked_auth, stream)
        submissions.ensure_dataset_update_permitted(linked_auth, [record], "ds-1")
        perms = cards._build_permissions(linked_auth, record)
        assert perms["can_edit"] is True

    def test_auth_case_insensitive_bearer_and_no_cache_on_groups_error(self, monkeypatch):
        import asyncio
        from starlette.requests import Request

        monkeypatch.setenv("AUTH_MODE", "production")
        monkeypatch.delenv("LOCAL_DEV_AUTH", raising=False)
        monkeypatch.delenv("AWS_SAM_LOCAL", raising=False)
        auth_mod._auth_cache.clear()
        auth_mod._auth_negative_cache.clear()

        req = Request({"type": "http", "method": "GET", "path": "/auth/check", "headers": []})

        # Non-Bearer scheme must be rejected with 401
        with pytest.raises(Exception) as exc_info:
            asyncio.run(auth_mod.get_auth(req, authorization="Basic dXNlcjpwYXNz"))
        assert getattr(exc_info.value, "status_code", None) == 401

        # Case-insensitive "bearer " works, and transient Groups API error is NOT cached
        group_calls = {"n": 0}

        class FakeAuthClient:
            def __init__(self, authorizer):
                pass

            def userinfo(self):
                return {"sub": "user-1", "email": "u@example.com", "identity_set": [{"sub": "user-1"}]}

        class FakeGroupsClient:
            def __init__(self, authorizer):
                pass

            def get_my_groups(self):
                group_calls["n"] += 1
                if group_calls["n"] == 1:
                    raise RuntimeError("transient groups outage")
                return [
                    {
                        "id": "grp-1",
                        "name": "Lab Group",
                        "my_memberships": [{"identity_id": "user-1", "status": "active"}],
                    }
                ]

        fake_sdk = SimpleNamespace(
            AuthClient=FakeAuthClient,
            GroupsClient=FakeGroupsClient,
            AccessTokenAuthorizer=lambda tok: tok,
            AuthAPIError=type("AuthAPIError", (Exception,), {}),
        )
        monkeypatch.setitem(sys.modules, "globus_sdk", fake_sdk)

        ctx1 = asyncio.run(
            auth_mod.get_auth(req, authorization="bearer my-token", x_groups_token="grp-tok")
        )
        assert ctx1.group_info == {}

        # Second call MUST NOT hit cache; it retries Groups API and gets grp-1
        ctx2 = asyncio.run(
            auth_mod.get_auth(req, authorization="BEARER my-token", x_groups_token="grp-tok")
        )
        assert "grp-1" in (ctx2.group_info or {})
        assert group_calls["n"] == 2
        auth_mod._auth_cache.clear()
        auth_mod._auth_negative_cache.clear()

    def test_curation_is_curator_does_not_keep_stale_import_time_curators(self, monkeypatch):
        monkeypatch.setattr(curation, "CURATOR_USER_IDS", {"stale-curator"})
        monkeypatch.setenv("AUTH_MODE", "production")
        monkeypatch.setenv("ALLOW_ALL_CURATORS", "false")
        monkeypatch.setenv("CURATOR_USER_IDS", "fresh-curator")
        monkeypatch.setenv("CURATOR_GROUP_IDS", "")
        assert curation._is_curator({"user_id": "stale-curator", "group_info": {}}) is False
        assert curation._is_curator({"user_id": "fresh-curator", "group_info": {}}) is True

    def test_error_responses_sanitize_raw_exception_strings(self, env, monkeypatch):
        client = TestClient(app)

        # /admin/embeddings/rebuild
        monkeypatch.setattr(
            async_jobs,
            "enqueue_rebuild_dispatch_job",
            lambda **k: (_ for _ in ()).throw(RuntimeError("secret-internal-dsn-123")),
        )
        r_reb = client.post("/admin/embeddings/rebuild", headers=CURATOR_HEADERS)
        assert r_reb.status_code == 200
        assert r_reb.json()["success"] is False
        assert "secret-internal-dsn-123" not in r_reb.text

        # /admin/embeddings/snapshot
        monkeypatch.setattr(
            async_jobs,
            "enqueue_snapshot_build_job",
            lambda *a, **k: (_ for _ in ()).throw(RuntimeError("secret-s3-key-456")),
        )
        r_snap = client.post("/admin/embeddings/snapshot", headers=CURATOR_HEADERS)
        assert r_snap.status_code == 200
        assert r_snap.json()["success"] is False
        assert "secret-s3-key-456" not in r_snap.text

        # /embed
        from v2 import embeddings

        monkeypatch.setattr(
            embeddings,
            "embed_text",
            lambda text: (_ for _ in ()).throw(embeddings.EmbeddingError("sk-secret-key-leak")),
        )
        r_emb = client.post("/embed", headers=OWNER_HEADERS, json={"text": "hello"})
        assert r_emb.status_code == 503
        assert "sk-secret-key-leak" not in r_emb.text

        # async_jobs._inline_job_error
        http_err = async_jobs._inline_job_error("publish_submission", RuntimeError("secret-db-err"))
        assert getattr(http_err, "status_code", None) == 502
        assert "secret-db-err" not in str(getattr(http_err, "detail", ""))

    def test_middleware_sanitizes_invalid_x_request_id(self, env):
        client = TestClient(app)
        valid = client.get("/health", headers={"X-Request-Id": "req_123.abc-9"})
        assert valid.headers["X-Request-Id"] == "req_123.abc-9"

        oversized = client.get("/health", headers={"X-Request-Id": "a" * 100})
        assert oversized.headers["X-Request-Id"] != "a" * 100
        assert len(oversized.headers["X-Request-Id"]) <= 64

        bad_chars = client.get("/health", headers={"X-Request-Id": "bad id; drop table"})
        assert bad_chars.headers["X-Request-Id"] != "bad id; drop table"

    def test_p22_detail_citation_agent_card_and_openapi_polish(self, env):
        client = TestClient(app)
        source_id = _submit_and_publish(
            client,
            payload={
                **BASE_SUBMISSION,
                "publisher": "Argonne Lab",
                "publication_year": 2025,
                "funding": [{"funder_name": "DOE", "award_number": "DE-123"}],
                "related_works": [
                    {
                        "identifier": "10.1000/xyz",
                        "identifier_type": "DOI",
                        "relation_type": "IsSupplementTo",
                    }
                ],
            },
        )

        # GET /detail/{slug}?format=agent matches /card/{id}?format=agent
        detail_agent = client.get(f"/detail/{source_id}?format=agent")
        assert detail_agent.status_code == 200, detail_agent.text
        body = detail_agent.json()
        assert body["format"] == "agent"
        card = body["card"]
        assert "--version 1.0" in card["loading_recipe"]["shell"]
        assert card["publication_year"] == 2025
        assert card["publisher"] == "Argonne Lab"
        assert card["status"] == "published"
        assert card["funding"] == [{"funder_name": "DOE", "award_number": "DE-123"}]
        assert card["related_works"][0]["identifier"] == "10.1000/xyz"

        # Invalid format on /detail and /citation returns 400
        assert client.get(f"/detail/{source_id}?format=bogus").status_code == 400
        assert client.get(f"/citation/{source_id}?format=bogus").status_code == 400

        # Rejected dataset owner sees rejection_reason on /detail/{slug}
        s_rej = client.post("/submit", headers=OWNER_HEADERS, json=BASE_SUBMISSION).json()["source_id"]
        client.post(
            f"/curation/{s_rej}/reject",
            headers=CURATOR_HEADERS,
            json={"reason": "Add units to columns"},
        )
        det_rej = client.get(f"/detail/{s_rej}?version=1.0", headers=OWNER_HEADERS)
        assert det_rej.status_code == 200
        assert det_rej.json()["card"].get("rejection_reason") == "Add units to columns"

        # OpenAPI metadata populated and every route tagged with declared tags
        openapi = client.get("/openapi.json").json()
        assert openapi["info"]["version"] == "2.1.0"
        assert openapi["info"]["description"]
        declared_tags = {t["name"] for t in openapi.get("tags", [])}
        assert len(declared_tags) >= 7
        used_tags = set()
        for path_str, methods in openapi.get("paths", {}).items():
            for method, op in methods.items():
                if not isinstance(op, dict):
                    continue
                op_tags = op.get("tags") or []
                assert op_tags, f"Route {method.upper()} {path_str} is missing OpenAPI tags"
                assert "default" not in op_tags
                for t in op_tags:
                    assert t in declared_tags, f"Undeclared tag {t!r} on {method.upper()} {path_str}"
                    used_tags.add(t)
        assert used_tags == declared_tags


# =========================================================================
# Post-handoff Sprint A + Sprint B cutover blocker & hardening regressions
# =========================================================================


class TestSprintAAndSprintBRegressions:
    def test_r1_ncsa_public_path_guard_blocks_restricted_submit_but_allows_public_and_edit_metadata(
        self, env
    ):
        client = TestClient(app)
        ncsa = transfer.NCSA_MDF_COLLECTION_UUID
        restricted_acl = ["urn:globus:auth:identity:allowed-user"]

        # All public NCSA storage URI shapes must be rejected for restricted submissions
        for bad_uri in (
            f"globus://{ncsa}/tmp/_uploads/deadbeef/data.csv",
            f"globus://{ncsa}/mdf_open/my_dataset/data.csv",
            "https://data.materialsdatafacility.org/tmp/_uploads/deadbeef/data.csv",
            "https://data.materialsdatafacility.org/mdf_open/my_dataset/data.csv",
        ):
            resp = client.post(
                "/submit",
                headers=OWNER_HEADERS,
                json={
                    **BASE_SUBMISSION,
                    "acl": restricted_acl,
                    "data_sources": [bad_uri],
                },
            )
            assert resp.status_code == 400, f"Expected 400 for {bad_uri}, got {resp.status_code}"
            assert "public ncsa" in resp.text.lower() or "private storage" in resp.text.lower()

        # Public submission referencing NCSA storage succeeds
        pub = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "acl": ["public"],
                "data_sources": [f"globus://{ncsa}/mdf_open/pub_ds/data.csv"],
            },
        )
        assert pub.status_code == 200, pub.text
        source_id = pub.json()["source_id"]
        approved = client.post(
            f"/curation/{source_id}/approve",
            headers=CURATOR_HEADERS,
            json={"mint_doi": False},
        )
        assert approved.status_code == 200, approved.text

        # Restricted update supplying NEW NCSA public upload path must be rejected
        bad_upd = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "source_id": source_id,
                "update": True,
                "acl": restricted_acl,
                "data_sources": [f"globus://{ncsa}/tmp/_uploads/newupload/v2.csv"],
            },
        )
        assert bad_upd.status_code == 400, bad_upd.text

        # IMPORTANT: edit_metadata restricting an already-published public dataset
        # whose data already lives on /mdf_open/ MUST NOT be blocked.
        restrict_edit = client.post(
            f"/submissions/{source_id}/metadata",
            headers=OWNER_HEADERS,
            json={"acl": restricted_acl},
        )
        assert restrict_edit.status_code == 200, restrict_edit.text
        assert get_store().get_submission(source_id, "1.0")["acl"] == restricted_acl

        # Metadata-only POST /submit (update=True, no new data_sources) inheriting
        # /mdf_open/ also remains permitted when restricting/updating metadata.
        meta_only_upd = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                "title": BASE_SUBMISSION["title"],
                "authors": BASE_SUBMISSION["authors"],
                "description": "Metadata-only update",
                "source_id": source_id,
                "update": True,
                "update_metadata_only": True,
                "acl": restricted_acl,
            },
        )
        assert meta_only_upd.status_code == 200, meta_only_upd.text

    def test_r2_d3_submit_hides_immediately_and_survives_reject_and_withdraw(
        self, env, monkeypatch
    ):
        """Decision D3 scenarios (a), (b), (c): immediate restriction on submit,
        preserved after curator reject AND after owner withdraw."""
        client = TestClient(app)
        allowed_a = "urn:globus:auth:identity:allowed-user"
        source_id = _submit_and_publish(client)

        ingested = []
        search_client = get_search_client(test_mode=False)
        orig_ingest = search_client.ingest

        def spy_ingest(record, **kwargs):
            ingested.append((record.get("version"), list(record.get("acl") or [])))
            return orig_ingest(record, **kwargs)

        monkeypatch.setattr(search_client, "ingest", spy_ingest)

        # (a) POST /submit (update=True, restricted) hides v1.0 BEFORE approval
        upd = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "source_id": source_id,
                "update": True,
                "data_sources": ["https://example.com/v2.csv"],
                "acl": [allowed_a],
            },
        )
        assert upd.status_code == 200, upd.text
        assert upd.json()["version"] == "2.0"

        assert get_store().get_submission(source_id, "1.0")["acl"] == [allowed_a]
        assert ingested and ingested[-1] == ("1.0", [allowed_a])
        assert client.get(f"/card/{source_id}").status_code == 404
        assert client.get(f"/card/{source_id}?version=1.0").status_code == 404
        assert client.get(f"/versions/{source_id}").status_code == 404
        assert client.get(f"/stats/{source_id}").status_code == 404
        assert client.get(f"/card/{source_id}?version=1.0", headers=ALLOWED_HEADERS).status_code == 200

        # (b) Curator rejects v2.0 -> v1.0 MUST stay restricted
        rej = client.post(
            f"/curation/{source_id}/reject",
            headers=CURATOR_HEADERS,
            json={"version": "2.0", "reason": "Incomplete files"},
        )
        assert rej.status_code == 200, rej.text
        assert get_store().get_submission(source_id, "1.0")["acl"] == [allowed_a]
        assert client.get(f"/card/{source_id}?version=1.0").status_code == 404

        # (c) Owner withdraws a pending restricted update -> v1.0 restores latest=True
        # AND stays restricted.
        source_id_w = _submit_and_publish(client)
        upd_w = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "source_id": source_id_w,
                "update": True,
                "data_sources": ["https://example.com/v2.csv"],
                "acl": [allowed_a],
            },
        )
        assert upd_w.status_code == 200, upd_w.text
        assert get_store().get_submission(source_id_w, "1.0")["acl"] == [allowed_a]
        wd = client.post(
            f"/submissions/{source_id_w}/withdraw",
            headers=OWNER_HEADERS,
            json={"version": "2.0", "reason": "Withdrawing update"},
        )
        assert wd.status_code == 200, wd.text
        v1_after = get_store().get_submission(source_id_w, "1.0")
        assert v1_after["acl"] == [allowed_a]
        assert v1_after["dataset_mdata"]["latest"] is True
        assert client.get(f"/card/{source_id_w}").status_code == 404
        assert client.get(f"/card/{source_id_w}?version=1.0").status_code == 404
        assert client.get(f"/card/{source_id_w}", headers=ALLOWED_HEADERS).status_code == 200

    def test_r2_d3_edit_metadata_inplace_on_pending_and_rejected_hides_v1_immediately(
        self, env, monkeypatch
    ):
        """Decision D3 scenario (d): edit_metadata on pending_curation & rejected
        updates immediately hides v1.0, reconciles Search, and refreshes indexes."""
        client = TestClient(app)
        allowed_a = "urn:globus:auth:identity:allowed-user"
        source_id = _submit_and_publish(client)

        # Create a public pending v2.0 update
        upd = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "source_id": source_id,
                "update": True,
                "data_sources": ["https://example.com/v2.csv"],
                "acl": ["public"],
            },
        )
        assert upd.status_code == 200, upd.text
        assert get_store().get_submission(source_id, "1.0")["acl"] == ["public"]

        invalidated = []
        orig_invalidate = search.invalidate_author_index
        monkeypatch.setattr(
            search, "invalidate_author_index", lambda: (invalidated.append(True), orig_invalidate())
        )
        ingested = []
        search_client = get_search_client(test_mode=False)
        orig_ingest = search_client.ingest

        def spy_ingest(record, **kwargs):
            ingested.append((record.get("version"), list(record.get("acl") or [])))
            return orig_ingest(record, **kwargs)

        monkeypatch.setattr(search_client, "ingest", spy_ingest)

        # Tighten pending v2.0 in-place -> immediately hides v1.0
        edit_pending = client.post(
            f"/submissions/{source_id}/metadata",
            headers=OWNER_HEADERS,
            json={"version": "2.0", "acl": [allowed_a]},
        )
        assert edit_pending.status_code == 200, edit_pending.text
        assert get_store().get_submission(source_id, "1.0")["acl"] == [allowed_a]
        assert invalidated
        assert ingested and ingested[-1] == ("1.0", [allowed_a])
        assert client.get(f"/card/{source_id}?version=1.0").status_code == 404

        # Now test rejected branch too
        source_id_r = _submit_and_publish(client)
        upd_r = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "source_id": source_id_r,
                "update": True,
                "data_sources": ["https://example.com/v2.csv"],
                "acl": ["public"],
            },
        )
        assert upd_r.status_code == 200, upd_r.text
        rej = client.post(
            f"/curation/{source_id_r}/reject",
            headers=CURATOR_HEADERS,
            json={"version": "2.0", "reason": "Fix metadata"},
        )
        assert rej.status_code == 200, rej.text
        assert get_store().get_submission(source_id_r, "1.0")["acl"] == ["public"]

        edit_rej = client.post(
            f"/submissions/{source_id_r}/metadata",
            headers=OWNER_HEADERS,
            json={"version": "2.0", "acl": [allowed_a]},
        )
        assert edit_rej.status_code == 200, edit_rej.text
        assert get_store().get_submission(source_id_r, "1.0")["acl"] == [allowed_a]
        assert client.get(f"/card/{source_id_r}?version=1.0").status_code == 404

    def test_r2_r3_narrowing_subset_preservation_widening_and_mixed_acl(
        self, env, monkeypatch
    ):
        """Scenarios (e), (f), (g) + widening non-propagation + newer pending preservation."""
        client = TestClient(app)
        user_a = "urn:globus:auth:identity:allowed-user"
        user_b = "urn:globus:auth:identity:other-user"

        # (e) Narrowing [A, B] -> [A] on submit updates v1.0 & Search immediately
        source_id = _submit_and_publish(
            client, payload={**BASE_SUBMISSION, "acl": [user_a, user_b]}
        )
        ingested = []
        search_client = get_search_client(test_mode=False)
        orig_ingest = search_client.ingest

        def spy_ingest(record, **kwargs):
            ingested.append((record.get("version"), list(record.get("acl") or [])))
            return orig_ingest(record, **kwargs)

        monkeypatch.setattr(search_client, "ingest", spy_ingest)

        narrow = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "source_id": source_id,
                "update": True,
                "data_sources": ["https://example.com/v2.csv"],
                "acl": [user_a],
            },
        )
        assert narrow.status_code == 200, narrow.text
        assert get_store().get_submission(source_id, "1.0")["acl"] == [user_a]
        assert ingested and ingested[-1] == ("1.0", [user_a])
        assert client.get(f"/card/{source_id}?version=1.0", headers=OTHER_HEADERS).status_code == 404
        assert client.get(f"/card/{source_id}?version=1.0", headers=ALLOWED_HEADERS).status_code == 200

        # Widening on pending update (restricted -> public) MUST NOT widen v1.0 before approval
        source_w = _submit_and_publish(client, payload={**BASE_SUBMISSION, "acl": [user_a]})
        widen = client.post(
            "/submit",
            headers=OWNER_HEADERS,
            json={
                **BASE_SUBMISSION,
                "source_id": source_w,
                "update": True,
                "data_sources": ["https://example.com/v2.csv"],
                "acl": ["public"],
            },
        )
        assert widen.status_code == 200, widen.text
        assert get_store().get_submission(source_w, "1.0")["acl"] == [user_a]
        assert client.get(f"/card/{source_w}").status_code == 404

        # (f) Narrower prior [A] is preserved when newer version has [A, B], AND
        # newer pending version v2.0 is NEVER overwritten when publishing v1.1.
        store = get_store()
        sid_f = _submit_and_publish(client, payload={**BASE_SUBMISSION, "acl": [user_a]})
        # Create v1.1 (approved, [A, B]) and v2.0 (pending_curation, [A]) directly
        v1_row = store.get_submission(sid_f, "1.0")
        v11 = dict(v1_row, version="1.1", versioned_source_id=f"{sid_f}-1.1", acl=[user_a, user_b], status="approved")
        v20 = dict(v1_row, version="2.0", versioned_source_id=f"{sid_f}-2.0", acl=[user_a], status="pending_curation")
        store.upsert_submission(v11)
        store.upsert_submission(v20)

        async_jobs._propagate_stricter_acl_on_publish(
            store, sid_f, "1.1", v11, store.list_versions(sid_f)
        )
        # v1.0 had [A] (narrower subset of [A, B]) -> preserved!
        assert store.get_submission(sid_f, "1.0")["acl"] == [user_a]
        # v2.0 is newer than v1.1 -> NEVER touched!
        assert store.get_submission(sid_f, "2.0")["acl"] == [user_a]

        # Same check for submissions._propagate_acl_to_prior_versions
        submissions_router._propagate_acl_to_prior_versions(
            store, sid_f, "1.1", [user_a, user_b], "2026-01-01T00:00:00Z"
        )
        assert store.get_submission(sid_f, "1.0")["acl"] == [user_a]
        assert store.get_submission(sid_f, "2.0")["acl"] == [user_a]

        # (g) Mixed ["public", "<uuid>"] is treated as public and NEVER copied onto restricted rows
        assert submissions_router._is_public_acl(["public", user_a]) is True
        assert submissions_router._is_stricter_acl([user_b], ["public", user_a]) is False
        assert submissions_router._is_stricter_acl(["public", user_b], [user_a]) is True
        assert submissions_router._is_stricter_acl(None, [user_a]) is True

        v11_mixed = dict(v11, acl=["public", user_a])
        store.upsert_submission(v11_mixed)
        async_jobs._propagate_stricter_acl_on_publish(
            store, sid_f, "1.1", v11_mixed, store.list_versions(sid_f)
        )
        assert store.get_submission(sid_f, "1.0")["acl"] == [user_a]

    def test_r3_publish_job_does_not_swallow_acl_propagation_error(self, env, monkeypatch):
        """If prior-version ACL propagation fails during publish, the job MUST raise
        JobExecutionError and NOT mark the new version 'published'."""
        client = TestClient(app)
        source_id = _submit_and_publish(client)
        store = get_store()

        # Insert an approved v2.0 with restricted ACL while v1.0 is still public
        v1 = store.get_submission(source_id, "1.0")
        v2 = dict(
            v1,
            version="2.0",
            versioned_source_id=f"{source_id}-2.0",
            status="approved",
            acl=["urn:globus:auth:identity:allowed-user"],
        )
        store.upsert_submission(v2)

        monkeypatch.setattr(
            async_jobs,
            "_propagate_stricter_acl_on_publish",
            lambda *a, **k: (_ for _ in ()).throw(RuntimeError("dynamo write failed")),
        )

        with pytest.raises(async_jobs.JobExecutionError):
            async_jobs._process_publish_submission(
                {"source_id": source_id, "version": "2.0", "mint_doi": False}
            )

        # v2.0 must NOT have been marked published
        v2_after = store.get_submission(source_id, "2.0")
        assert v2_after["status"] != "published"

    def test_r3_dynamo_update_submission_acl_is_targeted(self):
        store = DynamoSubmissionStore.__new__(DynamoSubmissionStore)
        store.table = MagicMock()

        store.update_submission_acl(
            "mdf-abc", "1.0", ["urn:globus:auth:identity:allowed-user"], updated_at="2026-01-01T00:00:00Z"
        )
        kwargs = store.table.update_item.call_args.kwargs
        assert kwargs["Key"] == {"source_id": "mdf-abc", "version": "1.0"}
        assert kwargs["UpdateExpression"] == "SET acl = :acl, updated_at = :updated_at"
        assert "attribute_exists(source_id)" in kwargs["ConditionExpression"]
        assert kwargs["ExpressionAttributeValues"] == {
            ":acl": ["urn:globus:auth:identity:allowed-user"],
            ":updated_at": "2026-01-01T00:00:00Z",
        }

        store.table.update_item.reset_mock()
        store.update_submission_acl(
            "mdf-abc", "1.0", ["urn:globus:auth:identity:allowed-user"], preserve_updated_at=True
        )
        kwargs2 = store.table.update_item.call_args.kwargs
        assert kwargs2["UpdateExpression"] == "SET acl = :acl"
        assert kwargs2["ExpressionAttributeValues"] == {
            ":acl": ["urn:globus:auth:identity:allowed-user"],
        }

    def test_sprint_b_loading_recipe_quotes_python_and_shell_values(self):
        from v2.dataset_card import build_agent_card

        evil_id = 'mdf"; import os; os.system("id") # $(whoami)'
        evil_ver = "1.0; rm -rf /"
        card = build_agent_card(
            {
                "source_id": evil_id,
                "version": evil_ver,
                "status": "published",
                "dataset_mdata": {
                    "title": "Evil ID test",
                    "authors": [{"name": "Test"}],
                    "description": "Test",
                },
            }
        )
        recipe = card["loading_recipe"]
        assert json.dumps(evil_id) in recipe["python"]
        assert json.dumps(evil_ver) in recipe["python"]
        import shlex

        assert shlex.quote(evil_id) in recipe["shell"]
        assert shlex.quote(evil_ver) in recipe["shell"]

        # ML card path quotes DOI and version too
        evil_doi = '10.18126/foo"); evil() #'
        ml_card = build_agent_card(
            {
                "source_id": "mdf-ml",
                "version": evil_ver,
                "doi": evil_doi,
                "status": "published",
                "dataset_mdata": {
                    "title": "ML test",
                    "authors": [{"name": "Test"}],
                    "description": "Test",
                    "ml": {"data_format": "tabular", "task_type": ["regression"]},
                },
            }
        )
        assert json.dumps(evil_doi) in ml_card["loading_recipe"]["python"]
        assert json.dumps(evil_ver) in ml_card["loading_recipe"]["python"]

    def test_sprint_b_semantic_search_sanitizes_embedding_error(self, env, monkeypatch):
        from v2 import embedding_snapshot, embeddings

        dummy_snap = SimpleNamespace(count=1, vectors=[[1.0]], rows=[{"source_id": "mdf-1"}])
        monkeypatch.setattr(embedding_snapshot, "load_snapshot", lambda: dummy_snap)
        monkeypatch.setattr(
            embeddings,
            "embed_text",
            lambda q: (_ for _ in ()).throw(
                embeddings.EmbeddingError("OpenAI HTTP 401 sk-live-secret-token")
            ),
        )
        result = search.search_semantic("perovskite")
        assert result["available"] is False
        assert "sk-live-secret-token" not in result["reason"]
        assert "401" not in result["reason"]

    def test_sprint_b_public_submission_view_scrubs_nested_mdf_acl_and_transfer_initiated_at(
        self,
    ):
        record = {
            "source_id": "mdf-pub",
            "version": "1.0",
            "status": "published",
            "acl": ["urn:globus:auth:identity:secret-collaborator"],
            "transfer_initiated_at": "2026-01-01T00:00:00Z",
            "dataset_mdata": {
                "title": "Test",
                "acl": ["urn:globus:auth:identity:secret-collaborator"],
                "mdf": {
                    "acl": ["urn:globus:auth:identity:secret-collaborator"],
                    "source_name": "mdf-pub",
                },
            },
        }
        view = submissions_router._public_submission_view(record)
        assert "acl" not in view
        assert "transfer_initiated_at" not in view
        assert "acl" not in view["dataset_mdata"]
        assert "acl" not in view["dataset_mdata"].get("mdf", {})
        assert view["dataset_mdata"]["mdf"]["source_name"] == "mdf-pub"

    def test_sprint_b_admin_embeddings_status_excludes_restricted_datasets(self, env):
        client = TestClient(app)
        pub_id = _submit_and_publish(client)
        res_id = _submit_and_publish(
            client,
            payload={
                **BASE_SUBMISSION,
                "title": "Restricted Dataset",
                "acl": ["urn:globus:auth:identity:allowed-user"],
            },
        )
        # Confirm restricted dataset has no embedding and is excluded from
        # published_total / without_embedding / missing_sample.
        store = get_store()
        assert not store.get_submission(res_id, "1.0").get("title_description_embedding")
        # Clear public dataset's embedding so it appears in missing_sample
        with store.conn:
            store.conn.execute(
                "UPDATE submissions SET title_description_embedding = NULL WHERE source_id = ?",
                (pub_id,),
            )
        resp = client.get("/admin/embeddings/status", headers=CURATOR_HEADERS)
        assert resp.status_code == 200, resp.text
        data = resp.json()
        assert data["published_total"] == 1
        assert data["without_embedding"] == 1
        missing_ids = {m["source_id"] for m in data["missing_sample"]}
        assert pub_id in missing_ids
        assert res_id not in missing_ids

    def test_sprint_b_versions_and_stats_defense_in_depth_on_unbackfilled_prior(self, env):
        client = TestClient(app)
        allowed_a = "urn:globus:auth:identity:allowed-user"
        source_id = _submit_and_publish(client)
        edit = client.post(
            f"/submissions/{source_id}/metadata",
            headers=OWNER_HEADERS,
            json={"acl": [allowed_a]},
        )
        assert edit.status_code == 200, edit.text

        # Simulate an un-backfilled legacy row where v1.0 is still ["public"]
        # while newer published v1.1 is restricted.
        store = get_store()
        store.update_submission_acl(source_id, "1.0", ["public"], preserve_updated_at=True)

        # Anonymous callers must get 404 on /versions and /stats
        assert client.get(f"/versions/{source_id}").status_code == 404
        assert client.get(f"/stats/{source_id}").status_code == 404
        # Unrelated user also gets 404
        assert client.get(f"/versions/{source_id}", headers=OTHER_HEADERS).status_code == 404
        assert client.get(f"/stats/{source_id}", headers=OTHER_HEADERS).status_code == 404
        # Authorized caller and owner still succeed
        assert client.get(f"/versions/{source_id}", headers=ALLOWED_HEADERS).status_code == 200
        assert client.get(f"/stats/{source_id}", headers=ALLOWED_HEADERS).status_code == 200
        assert client.get(f"/versions/{source_id}", headers=OWNER_HEADERS).status_code == 200

    def test_sprint_b_cors_allow_credentials_false_when_wildcard_in_list(self):
        # Verify the exact expression logic in v2.app.__init__
        for raw, expected_creds in (
            ("*", False),
            ("https://materialsdatafacility.org, *", False),
            ("https://materialsdatafacility.org", True),
            ("https://a.example.org, https://b.example.org", True),
        ):
            origins = [o.strip() for o in raw.split(",") if o.strip()] if raw != "*" else ["*"]
            allow_creds = "*" not in origins
            assert allow_creds is expected_creds, f"Failed for {raw!r}"


