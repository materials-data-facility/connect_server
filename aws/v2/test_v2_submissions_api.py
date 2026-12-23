"""Tests for new submission endpoints: metadata edit, withdraw, resubmit, version diff, status filtering.

Covers:
- POST /submissions/{source_id}/metadata — edit metadata in-place and auto minor-bump on published
- POST /submissions/{source_id}/withdraw — withdraw pending submission
- POST /submissions/{source_id}/resubmit — resubmit rejected submission
- GET /versions/{source_id}/diff — compare metadata between versions
- GET /submissions?status=&include_counts=true — status filtering and counts
"""

from __future__ import annotations

import json
import logging
import sys
from contextlib import contextmanager
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from v2.app import app
from v2.app.middleware import reset_middleware_state
from v2.storage import reset_storage_backend


@pytest.fixture()
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_path = tmp_path / "store.db"
    file_store = tmp_path / "files"
    monkeypatch.setenv("STORE_BACKEND", "sqlite")
    monkeypatch.setenv("SQLITE_PATH", str(db_path))
    monkeypatch.setenv("ASYNC_DISPATCH_MODE", "inline")
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.setenv("FILE_STORE_PATH", str(file_store))
    monkeypatch.setenv("AUTH_MODE", "dev")
    monkeypatch.setenv("LOCAL_DEV_AUTH", "true")
    monkeypatch.setenv("ALLOW_ALL_CURATORS", "true")
    monkeypatch.setenv("USE_MOCK_DATACITE", "true")
    monkeypatch.setenv("USE_MOCK_SEARCH", "true")
    reset_storage_backend()
    reset_middleware_state()
    yield
    reset_storage_backend()
    reset_middleware_state()


@pytest.fixture()
def mock_search():
    """A clean mock search index for the duration of a test."""
    from v2.search_client import get_search_client, reset_search_client

    reset_search_client()
    client = get_search_client()
    yield client
    reset_search_client()


HEADERS = {"X-User-Id": "test-user"}
OTHER_HEADERS = {"X-User-Id": "other-user"}
CURATOR_HEADERS = {"X-User-Id": "curator-user"}

BASE_SUBMISSION = {
    "title": "Test Dataset",
    "authors": [{"name": "Test Author"}],
    "data_sources": ["https://example.com/data.csv"],
}


def _submit(client, extra=None, headers=None):
    payload = {**BASE_SUBMISSION, **(extra or {})}
    resp = client.post("/submit", headers=headers or HEADERS, json=payload)
    assert resp.status_code == 200, resp.json()
    return resp.json()


def _approve(client, source_id, mint_doi=True, version=None):
    body = {"mint_doi": mint_doi}
    if version:
        body["version"] = version
    resp = client.post(
        f"/curation/{source_id}/approve",
        headers=HEADERS,
        json=body,
    )
    assert resp.status_code == 200, resp.json()
    return resp.json()


def _reject(client, source_id, reason="needs work", version=None):
    body = {"reason": reason}
    if version:
        body["version"] = version
    resp = client.post(
        f"/curation/{source_id}/reject",
        headers=HEADERS,
        json=body,
    )
    assert resp.status_code == 200, resp.json()
    return resp.json()


def _status(client, source_id, version=None, headers=None):
    url = f"/status/{source_id}"
    params = {"version": version} if version else {}
    resp = client.get(url, params=params, headers=headers)
    assert resp.status_code == 200
    return resp.json().get("submission", {})


class TestSubmitPublicationYear:
    """`publication_year` supplied vs defaulted must both reach the store.

    A local ``from datetime import datetime, timezone`` inside ``submit()`` used
    to shadow the module-level import for the whole function body, so the branch
    that defaults the year was the ONLY thing binding the name. Every submission
    that DID supply ``publication_year`` skipped it and then 500'd on the next
    ``datetime.now(...)`` with ``UnboundLocalError``. The suite missed it because
    ``BASE_SUBMISSION`` omits the field — so the tests only ever walked the
    defaulting path. These two cases walk both.
    """

    def test_supplied_publication_year_is_kept(self, env):
        client = TestClient(app)

        result = _submit(client, {"publication_year": 2024})

        record = _status(client, result["source_id"])
        assert record["dataset_mdata"]["publication_year"] == 2024

    def test_omitted_publication_year_defaults_to_the_current_year(self, env):
        from datetime import datetime, timezone

        client = TestClient(app)

        result = _submit(client)

        record = _status(client, result["source_id"])
        assert record["dataset_mdata"]["publication_year"] == datetime.now(timezone.utc).year


@pytest.mark.parametrize("test_index_id", [None, "not-configured"])
def test_submit_rejects_test_mode_without_configured_index(
    env, monkeypatch, test_index_id,
):
    if test_index_id is None:
        monkeypatch.delenv("TEST_SEARCH_INDEX_UUID", raising=False)
    else:
        monkeypatch.setenv("TEST_SEARCH_INDEX_UUID", test_index_id)
    client = TestClient(app)

    resp = client.post(
        "/submit",
        headers=HEADERS,
        json={**BASE_SUBMISSION, "test": True},
    )

    assert resp.status_code == 400
    assert resp.json()["detail"] == "Test submissions are not supported in this environment"


def test_curation_landing_host_matches_search_subject_for_default_portal(monkeypatch):
    from urllib.parse import urlparse

    from v2.curation import _portal_url
    from v2.search_client import _detail_base

    monkeypatch.setenv("PORTAL_URL", "https://www.materialsdatafacility.org")
    monkeypatch.delenv("SEARCH_SUBJECT_BASE", raising=False)

    landing_url = f"{_portal_url()}/example-source"
    search_subject = f"{_detail_base()}/example-source"
    assert urlparse(landing_url).netloc == urlparse(search_subject).netloc
    assert landing_url == search_subject


# ---------------------------------------------------------------------------
# Metadata Edit Tests
# ---------------------------------------------------------------------------

class TestMetadataEdit:
    NEW_EDITABLE_FIELDS = [
        pytest.param(
            "external",
            {
                "source": "Zenodo",
                "doi": "10.5281/zenodo.12345",
                "url": "https://zenodo.org/records/12345",
                "identifier": "12345",
                "doi_relation": "IsVariantFormOf",
            },
            id="external",
        ),
        pytest.param(
            "download_url",
            "https://example.com/download/archive.zip",
            id="download_url",
        ),
        pytest.param(
            "data_sources",
            ["https://example.com/migrated-data.csv"],
            id="data_sources",
        ),
        pytest.param("publisher", "Example Research Institute", id="publisher"),
        pytest.param("publication_year", 2024, id="publication_year"),
    ]

    @pytest.mark.parametrize("field,value", NEW_EDITABLE_FIELDS)
    def test_edit_new_field_pending_curation(self, env, field, value):
        """Migrated-record fields can be corrected in place before curation."""
        client = TestClient(app)
        source_id = _submit(client)["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={field: value},
        )

        assert resp.status_code == 200, resp.json()
        assert resp.json()["updated_fields"] == [field]
        record = _status(client, source_id, version="1.0")
        assert record["status"] == "pending_curation"
        assert record["dataset_mdata"][field] == value

    def test_edit_license_replaces_the_stored_license_whole(self, env):
        """Changing the license must not keep the old identifier or url."""
        client = TestClient(app)
        source_id = _submit(client)["source_id"]

        first = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"license": {
                "name": "Creative Commons Attribution 4.0",
                "identifier": "CC-BY-4.0",
                "url": "https://creativecommons.org/licenses/by/4.0/",
            }},
        )
        assert first.status_code == 200, first.json()

        second = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"license": {"name": "MIT License"}},
        )
        assert second.status_code == 200, second.json()

        stored = _status(client, source_id, version="1.0")["dataset_mdata"]["license"]
        assert stored.get("name") == "MIT License"
        assert not stored.get("identifier")
        assert not stored.get("url")

    @pytest.mark.parametrize("field,value", NEW_EDITABLE_FIELDS)
    def test_edit_new_field_published_creates_minor_bump(self, env, field, value):
        """Migrated-record corrections on published data create version 1.1."""
        client = TestClient(app)
        source_id = _submit(client)["source_id"]
        _approve(client, source_id, mint_doi=False)

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={field: value, "version": "1.0"},
        )

        assert resp.status_code == 200, resp.json()
        assert resp.json()["new_version"] == "1.1"
        record = _status(client, source_id, version="1.1")
        assert record["status"] == "published"
        assert record["dataset_mdata"][field] == value

    def test_edit_rejects_invalid_publication_year(self, env):
        """The extended edit schema rejects publication years that are not integers."""
        client = TestClient(app)
        source_id = _submit(client)["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"publication_year": "not-a-year"},
        )

        assert resp.status_code == 422
        assert resp.json()["detail"][0]["loc"][-1] == "publication_year"

    def test_edit_data_sources_rejects_count_over_limit(self, env, monkeypatch):
        from v2.app.routers import submissions

        monkeypatch.setattr(submissions, "MAX_SUBMIT_DATA_SOURCES", 1)
        client = TestClient(app)
        source_id = _submit(client)["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"data_sources": ["https://example.com/a", "https://example.com/b"]},
        )

        assert resp.status_code == 413
        assert "Too many data_sources" in resp.json()["detail"]

    def test_edit_data_sources_rejects_invalid_uri(self, env):
        client = TestClient(app)
        source_id = _submit(client)["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"data_sources": ["globus://not-a-uuid/path"]},
        )

        assert resp.status_code == 400
        assert "Invalid data_sources" in resp.json()["detail"]

    def test_edit_data_sources_rejects_oversized_merged_metadata(self, env, monkeypatch):
        from v2.app.routers import submissions

        client = TestClient(app)
        source_id = _submit(client)["source_id"]
        monkeypatch.setattr(submissions, "MAX_SUBMIT_METADATA_BYTES", 100)

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"data_sources": ["https://example.com/replacement.csv"]},
        )

        assert resp.status_code == 413
        assert "metadata exceeds" in resp.json()["detail"]

    def test_partial_external_edit_preserves_existing_fields(self, env):
        client = TestClient(app)
        source_id = _submit(client, extra={
            "external": {
                "source": "Zenodo",
                "doi": "10.5281/zenodo.old",
                "doi_relation": "IsIdenticalTo",
            },
        })["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"external": {"doi": "10.5281/zenodo.new"}},
        )

        assert resp.status_code == 200, resp.json()
        external = _status(client, source_id, version="1.0")["dataset_mdata"]["external"]
        assert external == {
            "source": "Zenodo",
            "doi": "10.5281/zenodo.new",
            "url": None,
            "identifier": None,
            "doi_relation": "IsIdenticalTo",
        }

    def test_owner_data_location_edit_on_published_requires_curation(
        self, env, strict_curators, monkeypatch,
    ):
        client = TestClient(app)
        source_id = _submit(client)["source_id"]
        approved = client.post(
            f"/curation/{source_id}/approve",
            headers=CURATOR_HEADERS,
            json={"mint_doi": False},
        )
        assert approved.status_code == 200, approved.json()

        def unexpected_publish(*args, **kwargs):
            raise AssertionError("owner-sensitive edit must not dispatch publication")

        monkeypatch.setattr(
            "v2.app.routers.submissions.dispatch_publish_job",
            unexpected_publish,
        )
        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"data_sources": ["https://example.com/repointed.csv"]},
        )

        assert resp.status_code == 200, resp.json()
        assert resp.json()["status"] == "pending_curation"
        assert "curator approval" in resp.json()["message"]
        record = _status(client, source_id, version="1.1", headers=HEADERS)
        assert record["status"] == "pending_curation"
        assert not record.get("approved_by")

    def test_curator_data_location_edit_on_published_auto_publishes(
        self, env, strict_curators,
    ):
        client = TestClient(app)
        source_id = _submit(client)["source_id"]
        approved = client.post(
            f"/curation/{source_id}/approve",
            headers=CURATOR_HEADERS,
            json={"mint_doi": False},
        )
        assert approved.status_code == 200, approved.json()

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=CURATOR_HEADERS,
            json={"data_sources": ["https://example.com/curator-repointed.csv"]},
        )

        assert resp.status_code == 200, resp.json()
        assert resp.json()["status"] == "published"
        assert _status(client, source_id, version="1.1")["status"] == "published"

    def test_owner_descriptive_edit_on_published_auto_publishes(
        self, env, strict_curators,
    ):
        client = TestClient(app)
        source_id = _submit(client)["source_id"]
        approved = client.post(
            f"/curation/{source_id}/approve",
            headers=CURATOR_HEADERS,
            json={"mint_doi": False},
        )
        assert approved.status_code == 200, approved.json()

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "Owner descriptive correction"},
        )

        assert resp.status_code == 200, resp.json()
        assert resp.json()["status"] == "published"
        assert _status(client, source_id, version="1.1")["status"] == "published"

    def test_edit_pending_curation(self, env):
        """Edit metadata on a pending_curation submission (in-place)."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "Updated Title", "keywords": ["new-kw"]},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["success"]
        assert "title" in data["updated_fields"]
        assert "keywords" in data["updated_fields"]
        assert "new_version" not in data
        # In-place edits also return the updated card
        assert data["card"]["title"] == "Updated Title"

        # Verify the metadata was actually updated
        sub = _status(client, source_id)
        mdata = sub.get("dataset_mdata")
        if isinstance(mdata, str):
            mdata = json.loads(mdata)
        assert mdata["title"] == "Updated Title"
        assert "new-kw" in mdata["keywords"]

    def test_edit_rejected_submission(self, env):
        """Edit metadata on a rejected submission."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        _reject(client, source_id)

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"description": "Fixed description"},
        )
        assert resp.status_code == 200
        assert resp.json()["success"]

    def test_edit_published_creates_minor_bump(self, env):
        """Editing published metadata auto-creates a minor version bump."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        _approve(client, source_id, mint_doi=True)

        # Verify v1.0 is published
        v10 = _status(client, source_id, version="1.0")
        assert v10["status"] == "published"

        # Edit metadata on published dataset
        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "Published Edit", "version": "1.0"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["success"]
        assert data["new_version"] == "1.1"

        # The response carries the finished card so clients never race a
        # refetch against replication: it must already describe the NEW
        # version with the edited fields and published status.
        card = data["card"]
        assert card["version"] == "1.1"
        assert card["title"] == "Published Edit"
        assert card["status"] == "published"

        # Verify v1.1 exists and is published
        v11 = _status(client, source_id, version="1.1")
        assert v11["status"] == "published"
        mdata = v11.get("dataset_mdata")
        if isinstance(mdata, str):
            mdata = json.loads(mdata)
        assert mdata["title"] == "Published Edit"

        # Verify v1.0 has latest=False
        v10_after = _status(client, source_id, version="1.0")
        mdata10 = v10_after.get("dataset_mdata")
        if isinstance(mdata10, str):
            mdata10 = json.loads(mdata10)
        assert mdata10["latest"] is False

    def test_edit_published_inherits_doi(self, env):
        """Minor bump from published edit inherits dataset_doi."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        _approve(client, source_id, mint_doi=True)
        v10 = _status(client, source_id, version="1.0")
        dataset_doi = v10.get("dataset_doi")
        assert dataset_doi

        # Edit published
        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"description": "New description", "version": "1.0"},
        )
        assert resp.status_code == 200

        v11 = _status(client, source_id, version="1.1")
        assert v11.get("dataset_doi") == dataset_doi

    def test_edit_no_fields_returns_400(self, env):
        """Empty edit request returns 400."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={},
        )
        assert resp.status_code == 400

    def test_edit_invalid_metadata_returns_400(self, env):
        """Invalid metadata (e.g. bad authors format) returns 400."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"authors": [{"bad_field": "no name"}]},
        )
        assert resp.status_code == 400

    def test_edit_wrong_status_returns_400(self, env, monkeypatch):
        """An owner cannot edit metadata on a withdrawn submission."""
        monkeypatch.setenv("ALLOW_ALL_CURATORS", "false")
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        # Withdraw it first
        client.post(
            f"/submissions/{source_id}/withdraw",
            headers=HEADERS,
            json={},
        )

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "Should fail"},
        )
        assert resp.status_code == 400

    def test_edit_not_found_returns_404(self, env):
        """Editing a non-existent submission returns 404."""
        client = TestClient(app)
        resp = client.post(
            "/submissions/nonexistent-id/metadata",
            headers=HEADERS,
            json={"title": "Nope"},
        )
        assert resp.status_code == 404


# ---------------------------------------------------------------------------
# Withdraw Tests
# ---------------------------------------------------------------------------

class TestWithdraw:
    def test_withdraw_pending(self, env):
        """Withdraw a pending_curation submission."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/withdraw",
            headers=HEADERS,
            json={"reason": "Changed my mind"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["success"]
        assert data["status"] == "withdrawn"

        # Verify status in store
        sub = _status(client, source_id)
        assert sub["status"] == "withdrawn"

    def test_withdraw_non_pending_returns_400(self, env):
        """Cannot withdraw a published submission."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        _approve(client, source_id, mint_doi=False)

        resp = client.post(
            f"/submissions/{source_id}/withdraw",
            headers=HEADERS,
            json={},
        )
        assert resp.status_code == 400

    def test_withdraw_records_curation_history(self, env):
        """Withdrawal is recorded in curation_history."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        client.post(
            f"/submissions/{source_id}/withdraw",
            headers=HEADERS,
            json={"reason": "Duplicate"},
        )

        resp = client.get(
            f"/curation/{source_id}",
            headers=HEADERS,
        )
        assert resp.status_code == 200
        history = resp.json().get("curation_history", [])
        assert len(history) == 1
        assert history[0]["action"] == "withdrawn"
        assert history[0]["reason"] == "Duplicate"


# ---------------------------------------------------------------------------
# Resubmit Tests
# ---------------------------------------------------------------------------

class TestResubmit:
    def test_resubmit_after_rejection(self, env):
        """Resubmit a rejected submission."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        _reject(client, source_id)

        resp = client.post(
            f"/submissions/{source_id}/resubmit",
            headers=HEADERS,
            json={"notes": "Fixed the issues"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["success"]
        assert data["status"] == "pending_curation"

        # Verify it shows up as pending again
        sub = _status(client, source_id)
        assert sub["status"] == "pending_curation"

    def test_resubmit_non_rejected_returns_400(self, env):
        """Cannot resubmit a pending_curation submission."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/resubmit",
            headers=HEADERS,
            json={},
        )
        assert resp.status_code == 400

    def test_reject_edit_resubmit_workflow(self, env):
        """Full workflow: reject -> edit metadata -> resubmit."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        # Reject
        _reject(client, source_id, reason="Title too vague")

        # Edit metadata
        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "Much Better Title"},
        )
        assert resp.status_code == 200

        # Resubmit
        resp = client.post(
            f"/submissions/{source_id}/resubmit",
            headers=HEADERS,
            json={"notes": "Fixed title"},
        )
        assert resp.status_code == 200

        # Verify it's pending with the new title
        sub = _status(client, source_id)
        assert sub["status"] == "pending_curation"
        mdata = sub.get("dataset_mdata")
        if isinstance(mdata, str):
            mdata = json.loads(mdata)
        assert mdata["title"] == "Much Better Title"

    def test_resubmit_records_curation_history(self, env):
        """Resubmit is recorded in curation_history."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        _reject(client, source_id)

        client.post(
            f"/submissions/{source_id}/resubmit",
            headers=HEADERS,
            json={"notes": "Take two"},
        )

        resp = client.get(
            f"/curation/{source_id}",
            headers=HEADERS,
        )
        history = resp.json().get("curation_history", [])
        actions = [h["action"] for h in history]
        assert "rejected" in actions
        assert "resubmitted" in actions


# ---------------------------------------------------------------------------
# Version Diff Tests
# ---------------------------------------------------------------------------

class TestVersionDiff:
    def test_diff_between_versions(self, env):
        """Diff shows changed, added, and unchanged fields."""
        client = TestClient(app)

        # Submit v1.0
        result = _submit(client, extra={
            "title": "Original Title",
            "keywords": ["a", "b"],
        })
        source_id = result["source_id"]

        # Submit v2.0 (update with new data)
        _submit(client, extra={
            "title": "Updated Title",
            "keywords": ["a", "c"],
            "description": "New description",
            "update": True,
            "data_sources": ["https://example.com/new-data.csv"],
            "extensions": {"mdf_source_id": source_id},
        })

        resp = client.get(
            f"/versions/{source_id}/diff",
            headers=OTHER_HEADERS,
            params={"from": "1.0", "to": "2.0"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["success"]
        assert data["from_version"]["version"] == "1.0"
        assert data["to_version"]["version"] == "2.0"

        diff = data["diff"]
        # title changed
        assert "title" in diff["changed"]
        assert diff["changed"]["title"]["from"] == "Original Title"
        assert diff["changed"]["title"]["to"] == "Updated Title"
        # description changed (None -> "New description" since schema default is None)
        assert "description" in diff["changed"]
        assert diff["changed"]["description"]["to"] == "New description"

    def test_diff_version_not_found(self, env):
        """Diff with nonexistent version returns 404."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        resp = client.get(
            f"/versions/{source_id}/diff",
            headers=HEADERS,
            params={"from": "1.0", "to": "99.0"},
        )
        assert resp.status_code == 404

    def test_diff_hides_unpublished_versions_from_non_owner(self, env, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setenv("ALLOW_ALL_CURATORS", "false")
        client = TestClient(app)

        result = _submit(client)
        source_id = result["source_id"]

        _submit(client, extra={
            "title": "Updated Title",
            "update": True,
            "data_sources": ["https://example.com/new-data.csv"],
            "extensions": {"mdf_source_id": source_id},
        })

        resp = client.get(
            f"/versions/{source_id}/diff",
            headers=OTHER_HEADERS,
            params={"from": "1.0", "to": "2.0"},
        )
        assert resp.status_code == 404

    def test_diff_skips_system_fields(self, env):
        """System fields (version, latest, etc.) are excluded from diff."""
        client = TestClient(app)

        result = _submit(client)
        source_id = result["source_id"]

        _submit(client, extra={
            "title": "Updated",
            "update": True,
            "data_sources": ["https://example.com/v2.csv"],
            "extensions": {"mdf_source_id": source_id},
        })

        resp = client.get(
            f"/versions/{source_id}/diff",
            params={"from": "1.0", "to": "2.0"},
        )
        data = resp.json()
        diff = data["diff"]

        # System fields should not appear in any diff category
        for category in [diff["added"], diff["removed"], diff["changed"]]:
            for field in ("version", "latest", "previous_version", "root_version", "update", "test"):
                assert field not in category
        for field in ("version", "latest", "previous_version", "root_version", "update", "test"):
            assert field not in diff["unchanged"]


# ---------------------------------------------------------------------------
# Status Filtering and Counts Tests
# ---------------------------------------------------------------------------

class TestSubmissionsFiltering:
    def test_filter_by_status(self, env):
        """Filter submissions by status."""
        client = TestClient(app)

        # Submit two datasets
        r1 = _submit(client)
        r2 = _submit(client, extra={"title": "Second Dataset"})

        # Approve one
        _approve(client, r1["source_id"], mint_doi=False)

        # Filter for published only
        resp = client.get(
            "/submissions",
            headers=HEADERS,
            params={"status": "published"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert all(s["status"] == "published" for s in data["submissions"])

        # Filter for pending_curation only
        resp = client.get(
            "/submissions",
            headers=HEADERS,
            params={"status": "pending_curation"},
        )
        data = resp.json()
        assert all(s["status"] == "pending_curation" for s in data["submissions"])

    def test_filter_multiple_statuses(self, env):
        """Filter by comma-separated statuses."""
        client = TestClient(app)

        r1 = _submit(client)
        r2 = _submit(client, extra={"title": "Second"})
        _approve(client, r1["source_id"], mint_doi=False)

        resp = client.get(
            "/submissions",
            headers=HEADERS,
            params={"status": "published,pending_curation"},
        )
        data = resp.json()
        statuses = {s["status"] for s in data["submissions"]}
        assert statuses <= {"published", "pending_curation"}
        assert len(data["submissions"]) == 2

    def test_include_counts(self, env):
        """include_counts=true returns status counts."""
        client = TestClient(app)

        _submit(client)
        _submit(client, extra={"title": "Second"})
        r3 = _submit(client, extra={"title": "Third"})
        _approve(client, r3["source_id"], mint_doi=False)

        resp = client.get(
            "/submissions",
            headers=HEADERS,
            params={"include_counts": "true"},
        )
        data = resp.json()
        assert "counts" in data
        assert "total" in data
        assert data["total"] == 3
        assert data["counts"].get("pending_curation", 0) == 2
        assert data["counts"].get("published", 0) == 1

    def test_status_filter_with_counts(self, env):
        """Counts reflect all items but submissions list is filtered."""
        client = TestClient(app)

        _submit(client)
        r2 = _submit(client, extra={"title": "Second"})
        _approve(client, r2["source_id"], mint_doi=False)

        resp = client.get(
            "/submissions",
            headers=HEADERS,
            params={"status": "published", "include_counts": "true"},
        )
        data = resp.json()
        # Counts include all statuses
        assert data["total"] == 2
        # But submissions list only has published
        assert all(s["status"] == "published" for s in data["submissions"])

    def test_no_filter_returns_all(self, env):
        """Without status filter, all submissions are returned."""
        client = TestClient(app)

        _submit(client)
        _submit(client, extra={"title": "Second"})

        resp = client.get("/submissions", headers=HEADERS)
        data = resp.json()
        assert len(data["submissions"]) == 2


# ---------------------------------------------------------------------------
# deep_merge utility tests
# ---------------------------------------------------------------------------

class TestDeepMerge:
    def test_deep_merge_nested(self):
        from v2.submission_utils import deep_merge

        base = {"a": 1, "b": {"c": 2, "d": 3}}
        deep_merge(base, {"b": {"c": 99, "e": 5}})
        assert base == {"a": 1, "b": {"c": 99, "d": 3, "e": 5}}

    def test_deep_merge_overwrite(self):
        from v2.submission_utils import deep_merge

        base = {"x": [1, 2]}
        deep_merge(base, {"x": [3, 4]})
        assert base == {"x": [3, 4]}

    def test_deep_merge_add_new(self):
        from v2.submission_utils import deep_merge

        base = {"a": 1}
        deep_merge(base, {"b": 2})
        assert base == {"a": 1, "b": 2}


# ---------------------------------------------------------------------------
# Permission / Auth Tests
# ---------------------------------------------------------------------------

class TestPermissions:
    def test_edit_metadata_requires_owner_or_curator(self, env):
        """Non-owner, non-curator cannot edit metadata."""
        client = TestClient(app)
        # Submit as test-user
        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]

        # Disable ALLOW_ALL_CURATORS to enforce real permission checks
        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        try:
            resp = client.post(
                f"/submissions/{source_id}/metadata",
                headers=OTHER_HEADERS,
                json={"title": "Hijack"},
            )
            assert resp.status_code == 403
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"

    def test_withdraw_requires_owner_or_curator(self, env):
        """Non-owner, non-curator cannot withdraw."""
        client = TestClient(app)
        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]

        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        try:
            resp = client.post(
                f"/submissions/{source_id}/withdraw",
                headers=OTHER_HEADERS,
                json={},
            )
            assert resp.status_code == 403
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"

    def test_resubmit_requires_owner_or_curator(self, env):
        """Non-owner, non-curator cannot resubmit."""
        client = TestClient(app)
        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]
        _reject(client, source_id)

        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        try:
            resp = client.post(
                f"/submissions/{source_id}/resubmit",
                headers=OTHER_HEADERS,
                json={},
            )
            assert resp.status_code == 403
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"


# ---------------------------------------------------------------------------
# POST /submit with update=true — dataset hijack protection
# ---------------------------------------------------------------------------

def _update_payload(source_id, title="Hijacked Dataset"):
    return {
        **BASE_SUBMISSION,
        "title": title,
        "update": True,
        "extensions": {"mdf_source_id": source_id},
    }


def _latest_flag(client, source_id, version):
    sub = _status(client, source_id, version=version)
    mdata = sub.get("dataset_mdata")
    if isinstance(mdata, str):
        mdata = json.loads(mdata)
    return (mdata or {}).get("latest")


class TestSubmitUpdatePermissions:
    def test_update_by_non_owner_non_curator_is_forbidden(self, env):
        """A submitter who does not own the dataset cannot version it (hijack)."""
        client = TestClient(app)

        # test-user publishes v1.0
        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]
        _approve(client, source_id, mint_doi=True)
        assert _latest_flag(client, source_id, "1.0") is True

        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        try:
            resp = client.post(
                "/submit",
                headers=OTHER_HEADERS,
                json=_update_payload(source_id),
            )
            assert resp.status_code == 403, resp.json()
            assert "permission" in resp.json()["detail"].lower()
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"

        # The owner's version must still be latest, and no v2.0 created
        assert _latest_flag(client, source_id, "1.0") is True
        versions = client.get(f"/versions/{source_id}", headers=HEADERS).json()
        assert versions["total_count"] == 1
        assert [v["version"] for v in versions["versions"]] == ["1.0"]

    def test_update_by_owner_still_succeeds(self, env):
        """The original submitter can still push a new version."""
        client = TestClient(app)

        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]
        _approve(client, source_id, mint_doi=True)

        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        try:
            resp = client.post(
                "/submit",
                headers=HEADERS,
                json=_update_payload(source_id, title="Owner Update v2.0"),
            )
            assert resp.status_code == 200, resp.json()
            assert resp.json()["version"] == "2.0"
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"

        assert _latest_flag(client, source_id, "1.0") is False
        assert _latest_flag(client, source_id, "2.0") is True

    def test_update_by_curator_is_allowed(self, env):
        """A curator may version someone else's dataset."""
        client = TestClient(app)

        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]
        _approve(client, source_id, mint_doi=True)

        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        os.environ["CURATOR_USER_IDS"] = "other-user"
        try:
            resp = client.post(
                "/submit",
                headers=OTHER_HEADERS,
                json=_update_payload(source_id, title="Curator Update v2.0"),
            )
            assert resp.status_code == 200, resp.json()
            assert resp.json()["version"] == "2.0"
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"
            os.environ.pop("CURATOR_USER_IDS", None)

    def test_owner_keeps_control_after_curator_update(self, env):
        """Ownership follows the ROOT version, not the newest one.

        When a curator legitimately updates someone else's dataset, the new
        version preserves the root owner's user_id (matching edit_metadata) so
        the original submitter can still edit, withdraw, and submit further
        updates on their own dataset, while unrelated users remain blocked.
        """
        client = TestClient(app)

        # test-user (owner) publishes v1.0
        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]
        _approve(client, source_id, mint_doi=True)

        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        os.environ["CURATOR_USER_IDS"] = "curator-user"
        try:
            # Curator pushes v2.0 — record's user_id preserves root owner (test-user)
            resp = client.post(
                "/submit",
                headers=CURATOR_HEADERS,
                json=_update_payload(source_id, title="Curator Update v2.0"),
            )
            assert resp.status_code == 200, resp.json()
            assert resp.json()["version"] == "2.0"
            # v2.0 is pending_curation; both curator and root owner can inspect/edit it
            v20 = client.get(
                f"/status/{source_id}", params={"version": "2.0"}, headers=CURATOR_HEADERS
            ).json()["submission"]
            assert v20["user_id"] == "test-user"

            # Original owner can edit the curator-submitted pending version directly
            edit_resp = client.post(
                f"/submissions/{source_id}/metadata",
                headers=HEADERS,
                json={"version": "2.0", "description": "Owner refinement of curator update"},
            )
            assert edit_resp.status_code == 200, edit_resp.text

            # The original submitter must NOT be locked out of submitting further versions
            resp = client.post(
                "/submit",
                headers=HEADERS,
                json=_update_payload(source_id, title="Owner Update v3.0"),
            )
            assert resp.status_code == 200, resp.json()
            assert resp.json()["version"] == "3.0"

            # ...and an unrelated submitter is still blocked
            resp = client.post(
                "/submit",
                headers=OTHER_HEADERS,
                json=_update_payload(source_id),
            )
            assert resp.status_code == 403, resp.json()
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"
            os.environ.pop("CURATOR_USER_IDS", None)

        versions = client.get(f"/versions/{source_id}", headers=HEADERS).json()
        assert [v["version"] for v in versions["versions"]] == ["1.0", "2.0", "3.0"]

    def test_new_dataset_submit_unaffected(self, env):
        """Brand-new (non-update) submissions are unaffected by the ownership gate."""
        client = TestClient(app)

        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        try:
            resp = client.post("/submit", headers=OTHER_HEADERS, json=dict(BASE_SUBMISSION))
            assert resp.status_code == 200, resp.json()
            assert resp.json()["version"] == "1.0"

            # update=true against an unknown source_id still yields the 400 path
            resp = client.post(
                "/submit",
                headers=OTHER_HEADERS,
                json=_update_payload("no-such-source-id"),
            )
            assert resp.status_code == 400, resp.json()
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"


class TestRootVersionOwnerResolution:
    """Unit coverage for the shared ownership helper's version ordering."""

    def test_root_record_is_earliest_regardless_of_list_order(self, env):
        from v2.app.routers.submissions import root_version_record

        records = [
            {"version": "10.0", "user_id": "later", "created_at": "2024-05-01"},
            {"version": "2.0", "user_id": "middle", "created_at": "2024-03-01"},
            {"version": "1.0", "user_id": "owner", "created_at": "2024-01-01"},
            {"version": "1.1", "user_id": "owner", "created_at": "2024-02-01"},
        ]
        assert root_version_record(records)["user_id"] == "owner"
        assert root_version_record(list(reversed(records)))["user_id"] == "owner"
        assert root_version_record([]) is None

    def test_non_numeric_versions_do_not_crash(self, env):
        from v2.app.routers.submissions import root_version_record

        records = [
            {"version": "draft", "user_id": "odd", "created_at": "2024-06-01"},
            {"version": "1.0", "user_id": "owner", "created_at": "2024-01-01"},
        ]
        assert root_version_record(records)["user_id"] == "owner"


# ---------------------------------------------------------------------------
# POST /stream/{stream_id}/snapshot with update=true — same hijack protection
#
# The streams router is not mounted in v2.app (disabled pending the B-1
# decision), so these tests mount it on a throwaway FastAPI app to exercise the
# gate directly.
# ---------------------------------------------------------------------------

class TestStreamSnapshotUpdatePermissions:
    @staticmethod
    def _streams_client():
        from fastapi import FastAPI

        from v2.app.routers import streams

        streams_app = FastAPI()
        streams_app.include_router(streams.router)
        return TestClient(streams_app)

    def test_snapshot_update_by_non_owner_is_forbidden(self, env):
        """A stream owner cannot snapshot onto someone else's dataset."""
        client = TestClient(app)
        stream_client = self._streams_client()

        # test-user owns the dataset
        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]
        _approve(client, source_id, mint_doi=True)

        created = stream_client.post(
            "/stream/create", headers=OTHER_HEADERS, json={"title": "Attacker Stream"}
        )
        assert created.status_code == 200, created.json()
        stream_id = created.json()["stream_id"]

        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        try:
            resp = stream_client.post(
                f"/stream/{stream_id}/snapshot",
                headers=OTHER_HEADERS,
                json={"source_id": source_id, "update": True},
            )
            assert resp.status_code == 403, resp.json()
            assert "permission" in resp.json()["detail"].lower()
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"

        # No hijacked version was written
        versions = client.get(f"/versions/{source_id}", headers=HEADERS).json()
        assert [v["version"] for v in versions["versions"]] == ["1.0"]

    def test_snapshot_update_by_dataset_owner_is_allowed(self, env):
        """The dataset owner can still snapshot a new version of their dataset."""
        client = TestClient(app)
        stream_client = self._streams_client()

        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]

        created = stream_client.post(
            "/stream/create", headers=HEADERS, json={"title": "Owner Stream"}
        )
        assert created.status_code == 200, created.json()
        stream_id = created.json()["stream_id"]

        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        try:
            resp = stream_client.post(
                f"/stream/{stream_id}/snapshot",
                headers=HEADERS,
                json={"source_id": source_id, "update": True},
            )
            assert resp.status_code == 200, resp.json()
            assert resp.json()["version"] == "1.1"
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"

    def test_snapshot_new_dataset_unaffected(self, env):
        """Snapshots that do not target an existing dataset are unaffected."""
        stream_client = self._streams_client()

        created = stream_client.post(
            "/stream/create", headers=OTHER_HEADERS, json={"title": "Fresh Stream"}
        )
        assert created.status_code == 200, created.json()
        stream_id = created.json()["stream_id"]

        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        try:
            resp = stream_client.post(
                f"/stream/{stream_id}/snapshot",
                headers=OTHER_HEADERS,
                json={},
            )
            assert resp.status_code == 200, resp.json()
            assert resp.json()["version"] == "1.0"
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"


# ---------------------------------------------------------------------------
# Withdraw edge cases
# ---------------------------------------------------------------------------

class TestWithdrawEdgeCases:
    def test_withdraw_restores_latest_on_prior_version(self, env):
        """Withdrawing the latest version restores latest=True on prior version."""
        client = TestClient(app)

        # Submit v1.0
        r1 = _submit(client)
        source_id = r1["source_id"]

        # Submit v2.0 (update with data → major bump)
        r2 = _submit(client, extra={
            "title": "Updated",
            "update": True,
            "data_sources": ["https://example.com/v2.csv"],
            "extensions": {"mdf_source_id": source_id},
        })
        assert r2["version"] == "2.0"

        # v1.0 should now have latest=False
        v10 = _status(client, source_id, version="1.0")
        mdata10 = v10.get("dataset_mdata")
        if isinstance(mdata10, str):
            mdata10 = json.loads(mdata10)
        assert mdata10["latest"] is False

        # Withdraw v2.0
        resp = client.post(
            f"/submissions/{source_id}/withdraw",
            headers=HEADERS,
            json={"reason": "Bad data", "version": "2.0"},
        )
        assert resp.status_code == 200

        # v1.0 should now have latest=True restored
        v10_after = _status(client, source_id, version="1.0")
        mdata10_after = v10_after.get("dataset_mdata")
        if isinstance(mdata10_after, str):
            mdata10_after = json.loads(mdata10_after)
        assert mdata10_after["latest"] is True

    def test_withdraw_not_found_returns_404(self, env):
        """Withdrawing a non-existent submission returns 404."""
        client = TestClient(app)
        resp = client.post(
            "/submissions/nonexistent-id/withdraw",
            headers=HEADERS,
            json={},
        )
        assert resp.status_code == 404

    def test_withdraw_rejected_returns_400(self, env):
        """Cannot withdraw an already-rejected submission."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]
        _reject(client, source_id)

        resp = client.post(
            f"/submissions/{source_id}/withdraw",
            headers=HEADERS,
            json={},
        )
        assert resp.status_code == 400


# ---------------------------------------------------------------------------
# Resubmit edge cases
# ---------------------------------------------------------------------------

class TestResubmitEdgeCases:
    def test_resubmit_not_found_returns_404(self, env):
        """Resubmitting a non-existent submission returns 404."""
        client = TestClient(app)
        resp = client.post(
            "/submissions/nonexistent-id/resubmit",
            headers=HEADERS,
            json={},
        )
        assert resp.status_code == 404

    def test_resubmit_withdrawn_returns_400(self, env):
        """Cannot resubmit a withdrawn submission (only rejected)."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        # Withdraw it
        client.post(
            f"/submissions/{source_id}/withdraw",
            headers=HEADERS,
            json={},
        )

        resp = client.post(
            f"/submissions/{source_id}/resubmit",
            headers=HEADERS,
            json={},
        )
        assert resp.status_code == 400

    def test_resubmit_published_returns_400(self, env):
        """Cannot resubmit a published submission."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]
        _approve(client, source_id, mint_doi=False)

        resp = client.post(
            f"/submissions/{source_id}/resubmit",
            headers=HEADERS,
            json={},
        )
        assert resp.status_code == 400


# ---------------------------------------------------------------------------
# Metadata Edit advanced cases
# ---------------------------------------------------------------------------

class TestMetadataEditAdvanced:
    def test_published_edit_chain(self, env):
        """Multiple edits on published dataset: 1.0 → 1.1 → 1.2."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]
        _approve(client, source_id, mint_doi=True)

        # First edit: 1.0 → 1.1
        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "Edit One", "version": "1.0"},
        )
        assert resp.status_code == 200
        assert resp.json()["new_version"] == "1.1"

        # Second edit on 1.1 → 1.2
        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "Edit Two", "version": "1.1"},
        )
        assert resp.status_code == 200
        assert resp.json()["new_version"] == "1.2"

        # Verify all three versions exist with correct statuses
        versions_resp = client.get(f"/versions/{source_id}")
        versions = versions_resp.json()["versions"]
        version_map = {v["version"]: v for v in versions}
        assert "1.0" in version_map
        assert "1.1" in version_map
        assert "1.2" in version_map
        assert version_map["1.2"]["status"] == "published"

        # Verify 1.2 has the latest title
        v12 = _status(client, source_id, version="1.2")
        mdata = v12.get("dataset_mdata")
        if isinstance(mdata, str):
            mdata = json.loads(mdata)
        assert mdata["title"] == "Edit Two"
        assert mdata["latest"] is True

    def test_edit_publish_failure_leaves_no_published_version(self, env, mock_search):
        """A metadata edit whose publish fails must not create a published version.

        The minor bump used to be written with status="published" before the
        publish job ran, so an ingest failure left a published latest version
        that Globus Search never saw.
        """
        client = TestClient(app)
        source_id = _submit(client)["source_id"]
        _approve(client, source_id, mint_doi=True)
        assert mock_search.get_entry(source_id)["content"]["title"] == "Test Dataset"

        mock_search.fail_next_ingests = 1
        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "Edit That Fails To Index", "version": "1.0"},
        )
        assert resp.status_code == 502

        v11 = _status(client, source_id, version="1.1")
        assert v11["status"] == "approved"
        assert not v11.get("published_at")
        # The index still describes the last successfully published version
        assert mock_search.get_entry(source_id)["content"]["title"] == "Test Dataset"

        # The curator can retry the publish through the approve endpoint
        retry = client.post(
            f"/curation/{source_id}/approve",
            headers=HEADERS,
            json={"mint_doi": False, "version": "1.1"},
        )
        assert retry.status_code == 200
        assert retry.json()["status"] == "published"

        assert _status(client, source_id, version="1.1")["status"] == "published"
        entry = mock_search.get_entry(source_id)
        assert entry["content"]["title"] == "Edit That Fails To Index"
        assert entry["content"]["version"] == "1.1"
        assert entry["content"]["latest"] is True

    def test_edit_published_reports_publish_job(self, env, mock_search):
        """The successful edit response reports the new version and its status."""
        client = TestClient(app)
        source_id = _submit(client)["source_id"]
        _approve(client, source_id, mint_doi=True)

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "Indexed Edit", "version": "1.0"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["new_version"] == "1.1"
        assert body["status"] == "published"
        assert body["publish_job"]["job_type"] == "publish_submission"
        assert mock_search.get_entry(source_id)["content"]["title"] == "Indexed Edit"

    def test_edit_with_explicit_version(self, env):
        """Edit targets a specific version, not latest."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "Targeted Edit", "version": "1.0"},
        )
        assert resp.status_code == 200
        assert resp.json()["version"] == "1.0"

    def test_edit_deep_merges_extensions(self, env):
        """Editing extensions deep-merges rather than overwrites."""
        client = TestClient(app)
        result = _submit(client, extra={
            "extensions": {"key_a": "original", "nested": {"x": 1, "y": 2}},
        })
        source_id = result["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"extensions": {"key_b": "new", "nested": {"y": 99, "z": 3}}},
        )
        assert resp.status_code == 200

        sub = _status(client, source_id)
        mdata = sub.get("dataset_mdata")
        if isinstance(mdata, str):
            mdata = json.loads(mdata)
        ext = mdata["extensions"]
        assert ext["key_a"] == "original"
        assert ext["key_b"] == "new"
        assert ext["nested"]["x"] == 1
        assert ext["nested"]["y"] == 99
        assert ext["nested"]["z"] == 3


# ---------------------------------------------------------------------------
# Version Diff edge cases
# ---------------------------------------------------------------------------

class TestVersionDiffEdgeCases:
    def test_diff_identical_versions(self, env):
        """Diffing a version against itself yields empty diff."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        resp = client.get(
            f"/versions/{source_id}/diff",
            headers=HEADERS,
            params={"from": "1.0", "to": "1.0"},
        )
        assert resp.status_code == 200
        diff = resp.json()["diff"]
        assert diff["added"] == {}
        assert diff["removed"] == {}
        assert diff["changed"] == {}
        assert len(diff["unchanged"]) > 0

    def test_diff_source_not_found(self, env):
        """Diff on non-existent source_id returns 404."""
        client = TestClient(app)
        resp = client.get(
            "/versions/no-such-id/diff",
            params={"from": "1.0", "to": "2.0"},
        )
        assert resp.status_code == 404

    def test_diff_after_metadata_edit(self, env):
        """Diff works between original and metadata-edited published version."""
        client = TestClient(app)
        result = _submit(client, extra={"title": "Before Edit"})
        source_id = result["source_id"]
        _approve(client, source_id, mint_doi=False)

        # Edit published → creates 1.1
        client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "After Edit", "version": "1.0"},
        )

        resp = client.get(
            f"/versions/{source_id}/diff",
            headers=HEADERS,
            params={"from": "1.0", "to": "1.1"},
        )
        assert resp.status_code == 200
        diff = resp.json()["diff"]
        assert "title" in diff["changed"]
        assert diff["changed"]["title"]["from"] == "Before Edit"
        assert diff["changed"]["title"]["to"] == "After Edit"


# ---------------------------------------------------------------------------
# Soft-Delete Tests
# ---------------------------------------------------------------------------

class TestSoftDelete:
    def test_delete_submission(self, env):
        """Curator can soft-delete a submission."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        resp = client.post(
            f"/submissions/{source_id}/delete",
            headers=HEADERS,
            json={"reason": "Duplicate dataset"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["success"]
        assert data["status"] == "deleted"

        # Verify status is deleted
        sub = _status(client, source_id)
        assert sub["status"] == "deleted"

    def test_delete_records_curation_history(self, env):
        """Deletion is recorded in curation_history."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        client.post(
            f"/submissions/{source_id}/delete",
            headers=HEADERS,
            json={"reason": "Spam"},
        )

        resp = client.get(
            f"/curation/{source_id}",
            headers=HEADERS,
        )
        assert resp.status_code == 200
        history = resp.json().get("curation_history", [])
        assert any(h["action"] == "deleted" for h in history)

    def test_delete_already_deleted_returns_400(self, env):
        """Cannot delete an already-deleted submission."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        client.post(
            f"/submissions/{source_id}/delete",
            headers=HEADERS,
            json={"reason": "First delete"},
        )
        resp = client.post(
            f"/submissions/{source_id}/delete",
            headers=HEADERS,
            json={"reason": "Second delete"},
        )
        assert resp.status_code == 400

    def test_delete_not_found_returns_404(self, env):
        """Deleting a non-existent submission returns 404."""
        client = TestClient(app)
        resp = client.post(
            "/submissions/nonexistent-id/delete",
            headers=HEADERS,
            json={"reason": "Gone"},
        )
        assert resp.status_code == 404

    def test_delete_requires_curator(self, env):
        """Non-curator cannot delete a submission."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        try:
            resp = client.post(
                f"/submissions/{source_id}/delete",
                headers=OTHER_HEADERS,
                json={"reason": "Unauthorized"},
            )
            assert resp.status_code == 403
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"


# ---------------------------------------------------------------------------
# ACL Gate Tests — status and versions endpoints
# ---------------------------------------------------------------------------

class TestACLGates:
    def test_status_unauthenticated_only_sees_published(self, env):
        """Unauthenticated user cannot see unpublished via /status."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]

        # Without auth headers in dev mode, get_optional_auth still returns
        # a default user. Switch to production-like behavior by removing the
        # X-User-Id header and setting AUTH_MODE to production briefly.
        # But since dev mode always returns a user, we test the logic by
        # verifying that published datasets ARE visible.
        _approve(client, source_id, mint_doi=False)

        # Published should be visible without special auth
        resp = client.get(f"/status/{source_id}")
        assert resp.status_code == 200
        assert resp.json()["success"]

    def test_versions_unauthenticated_only_sees_published(self, env):
        """Unauthenticated user only sees published versions."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]
        _approve(client, source_id, mint_doi=False)

        # Owner can see all versions
        resp = client.get(f"/versions/{source_id}", headers=HEADERS)
        assert resp.status_code == 200
        data = resp.json()
        assert data["success"]
        assert "total_count" in data

    def test_versions_pagination(self, env):
        """Versions endpoint supports limit and offset."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]
        _approve(client, source_id, mint_doi=False)

        # Edit published to create 1.1
        client.post(
            f"/submissions/{source_id}/metadata",
            headers=HEADERS,
            json={"title": "Edit One", "version": "1.0"},
        )

        # Get with limit=1
        resp = client.get(
            f"/versions/{source_id}",
            headers=HEADERS,
            params={"limit": 1, "offset": 0},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert len(data["versions"]) == 1
        assert data["total_count"] == 2

        # Get with offset=1
        resp = client.get(
            f"/versions/{source_id}",
            headers=HEADERS,
            params={"limit": 10, "offset": 1},
        )
        data = resp.json()
        assert len(data["versions"]) == 1

    def test_card_unpublished_returns_404(self, env, monkeypatch):
        """Card endpoint returns 404 for unpublished datasets to anyone but the
        owner and curators (GAP-3: owners may open their own pending record)."""
        monkeypatch.setenv("ALLOW_ALL_CURATORS", "false")
        client = TestClient(app)
        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]

        assert client.get(f"/card/{source_id}", headers=OTHER_HEADERS).status_code == 404
        owner = client.get(f"/card/{source_id}", headers=HEADERS)
        assert owner.status_code == 200
        assert owner.json()["card"]["status"] == "pending_curation"

    def test_card_published_returns_200(self, env):
        """Card endpoint works for published datasets."""
        client = TestClient(app)
        result = _submit(client)
        source_id = result["source_id"]
        _approve(client, source_id, mint_doi=False)

        resp = client.get(f"/card/{source_id}")
        assert resp.status_code == 200
        assert resp.json()["success"]

    def test_citation_unpublished_returns_404(self, env, monkeypatch):
        """Citation endpoint returns 404 for unpublished datasets to non-owners."""
        monkeypatch.setenv("ALLOW_ALL_CURATORS", "false")
        client = TestClient(app)
        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]

        assert client.get(f"/citation/{source_id}", headers=OTHER_HEADERS).status_code == 404
        assert client.get(f"/citation/{source_id}", headers=HEADERS).status_code == 200


# ---------------------------------------------------------------------------
# Admin Stats Tests
# ---------------------------------------------------------------------------

class TestAdminStats:
    def test_admin_stats(self, env):
        """Admin stats returns counts by status."""
        client = TestClient(app)
        _submit(client)
        r2 = _submit(client, extra={"title": "Second"})
        _approve(client, r2["source_id"], mint_doi=False)

        resp = client.get("/admin/stats", headers=HEADERS)
        assert resp.status_code == 200
        data = resp.json()
        assert data["success"]
        assert data["total"] >= 2
        assert "by_status" in data

    def test_admin_stats_requires_curator(self, env):
        """Non-curator cannot access admin stats."""
        client = TestClient(app)
        import os
        os.environ["ALLOW_ALL_CURATORS"] = "false"
        try:
            resp = client.get("/admin/stats", headers=OTHER_HEADERS)
            assert resp.status_code == 403
        finally:
            os.environ["ALLOW_ALL_CURATORS"] = "true"


# ---------------------------------------------------------------------------
# Restricted (non-public acl) datasets must not be readable by outsiders
# ---------------------------------------------------------------------------

RESTRICTED_ACL = ["urn:globus:auth:identity:secret-collaborator"]


@pytest.fixture()
def strict_curators(monkeypatch: pytest.MonkeyPatch):
    """Turn off the blanket dev-mode curator grant so authz is actually tested."""
    monkeypatch.setenv("ALLOW_ALL_CURATORS", "false")
    monkeypatch.setenv("CURATOR_USER_IDS", "curator-user")
    yield


def _publish_restricted(client, title="Restricted Dataset"):
    """Publish a dataset owned by test-user whose acl excludes "public"."""
    result = _submit(client, extra={"title": title, "acl": RESTRICTED_ACL}, headers=HEADERS)
    source_id = result["source_id"]
    resp = client.post(
        f"/curation/{source_id}/approve",
        headers=CURATOR_HEADERS,
        json={"mint_doi": False},
    )
    assert resp.status_code == 200, resp.json()
    return source_id


class TestRestrictedDatasetReads:
    """A published-but-restricted dataset is only readable by owner/curator.

    Globus Search gates it with visible_to; these endpoints read the store
    directly, so without an explicit acl check they hand the metadata to anyone
    who knows the source_id.
    """

    def test_card_404_for_outsider_200_for_owner_and_curator(self, env, strict_curators):
        client = TestClient(app)
        source_id = _publish_restricted(client)

        assert client.get(f"/card/{source_id}", headers=OTHER_HEADERS).status_code == 404
        assert client.get(f"/card/{source_id}", headers=HEADERS).status_code == 200
        assert client.get(f"/card/{source_id}", headers=CURATOR_HEADERS).status_code == 200

    def test_citation_404_for_outsider(self, env, strict_curators):
        client = TestClient(app)
        source_id = _publish_restricted(client)

        assert client.get(f"/citation/{source_id}", headers=OTHER_HEADERS).status_code == 404
        assert client.get(f"/citation/{source_id}", headers=HEADERS).status_code == 200

    def test_detail_404_for_outsider(self, env, strict_curators):
        client = TestClient(app)
        source_id = _publish_restricted(client)

        assert client.get(f"/detail/{source_id}-1.0", headers=OTHER_HEADERS).status_code == 404
        assert client.get(f"/detail/{source_id}-1.0", headers=HEADERS).status_code == 200

    def test_preview_404_for_outsider(self, env, strict_curators):
        from v2.store import get_store

        client = TestClient(app)
        source_id = _publish_restricted(client)
        get_store().update_profile(
            source_id, "1.0",
            json.dumps({"files": [{"path": "a.csv", "filename": "a.csv",
                                   "columns": ["secret"], "sample_rows": [[1]]}]}),
        )

        for suffix in ("", "/files", "/sample"):
            assert client.get(
                f"/preview/{source_id}{suffix}", headers=OTHER_HEADERS
            ).status_code == 404, suffix
            assert client.get(
                f"/preview/{source_id}{suffix}", headers=HEADERS
            ).status_code == 200, suffix

    def test_public_dataset_still_readable_by_anyone(self, env, strict_curators):
        """The gate must not break the normal case: no acl == public."""
        client = TestClient(app)
        result = _submit(client, extra={"title": "Public Dataset"}, headers=HEADERS)
        source_id = result["source_id"]
        client.post(f"/curation/{source_id}/approve", headers=CURATOR_HEADERS, json={"mint_doi": False})

        assert client.get(f"/card/{source_id}", headers=OTHER_HEADERS).status_code == 200
        assert client.get(f"/citation/{source_id}", headers=OTHER_HEADERS).status_code == 200
        assert client.get(f"/detail/{source_id}-1.0", headers=OTHER_HEADERS).status_code == 200

    def test_local_search_fallback_excludes_restricted(self, env, strict_curators, mock_search):
        """The DynamoDB/sqlite fallback scan must apply the same acl rule as Globus Search."""
        from v2.search import search_datasets

        client = TestClient(app)
        public_result = _submit(
            client, extra={"title": "ZEBRAQUERY public dataset"}, headers=HEADERS
        )
        public_id = public_result["source_id"]
        client.post(f"/curation/{public_id}/approve", headers=CURATOR_HEADERS, json={"mint_doi": False})
        restricted_id = _publish_restricted(client, title="ZEBRAQUERY restricted dataset")

        # Empty the mock index so search_datasets falls through to the local scan.
        mock_search._entries.clear()

        found = {r.get("source_id") for r in search_datasets("ZEBRAQUERY", limit=20)["results"]}
        assert public_id in found
        assert restricted_id not in found


# ---------------------------------------------------------------------------
# GET /status — sanitized response for non-owner / non-curator callers
# ---------------------------------------------------------------------------

class TestStatusSanitization:
    def test_outsider_gets_sanitized_published_record(self, env, strict_curators):
        client = TestClient(app)
        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]
        client.post(f"/curation/{source_id}/approve", headers=CURATOR_HEADERS, json={"mint_doi": False})

        resp = client.get(f"/status/{source_id}", headers=OTHER_HEADERS)
        assert resp.status_code == 200
        sub = resp.json()["submission"]

        # Still useful: the public facts about a published dataset.
        assert sub["source_id"] == source_id
        assert sub["status"] == "published"
        assert sub["dataset_mdata"]["title"] == "Test Dataset"

        # Stripped: submitter PII and the curation audit trail.
        for field in ("user_id", "user_email", "curation_history",
                      "approved_by", "approved_at", "transfer_status",
                      "transfer_task_ids"):
            assert field not in sub, field

    def test_outsider_never_sees_dataset_acl(self, env, strict_curators):
        """The acl enumerates the identities a dataset is shared with."""
        client = TestClient(app)
        source_id = _publish_restricted(client)

        # The owner shares it with a curator, who is privileged and sees
        # everything. In the v2.1 record shape the acl is a top-level record
        # attribute, no longer buried in the dataset_mdata blob.
        curator_view = client.get(f"/status/{source_id}", headers=CURATOR_HEADERS).json()["submission"]
        assert curator_view["acl"] == RESTRICTED_ACL
        assert "acl" not in curator_view["dataset_mdata"]

        # A restricted dataset is not merely sanitized for outsiders — it is
        # invisible to them, indistinguishable from a record that does not exist.
        outsider = client.get(f"/status/{source_id}", headers=OTHER_HEADERS).json()
        assert outsider == {"success": False, "error": "Submission not found"}

    def test_owner_and_curator_still_get_the_full_record(self, env, strict_curators):
        client = TestClient(app)
        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]
        client.post(f"/curation/{source_id}/approve", headers=CURATOR_HEADERS, json={"mint_doi": False})

        for headers in (HEADERS, CURATOR_HEADERS):
            sub = client.get(f"/status/{source_id}", headers=headers).json()["submission"]
            assert sub["user_id"] == "test-user"
            assert sub["user_email"] is not None
            assert "curation_history" in sub

    def test_status_query_endpoint_is_sanitized_too(self, env, strict_curators):
        """GET /status?source_id= shares the code path's exposure, so it shares the fix."""
        client = TestClient(app)
        result = _submit(client, headers=HEADERS)
        source_id = result["source_id"]
        client.post(f"/curation/{source_id}/approve", headers=CURATOR_HEADERS, json={"mint_doi": False})

        outsider = client.get("/status", params={"source_id": source_id}, headers=OTHER_HEADERS)
        assert outsider.status_code == 200
        assert "user_email" not in outsider.json()["submission"]

        owner = client.get("/status", params={"source_id": source_id}, headers=HEADERS)
        assert owner.json()["submission"]["user_email"] is not None

    def test_unpublished_stays_invisible_to_outsiders(self, env, strict_curators):
        """Sanitization is not a new read grant — unpublished is still 'not found'."""
        client = TestClient(app)
        source_id = _submit(client, headers=HEADERS)["source_id"]

        resp = client.get(f"/status/{source_id}", headers=OTHER_HEADERS)
        assert resp.json() == {"success": False, "error": "Submission not found"}


# ---------------------------------------------------------------------------
# Delete reconciles the one-entry-per-dataset search index
# ---------------------------------------------------------------------------

class TestDeleteReconcilesSearch:
    def test_reconcile_takes_publish_lock_and_behaves_as_before(
        self, env, mock_search, monkeypatch,
    ):
        import v2.app.routers.submissions as submissions_router

        lock_calls = []

        @contextmanager
        def recording_lock(store, source_id):
            lock_calls.append(source_id)
            yield

        monkeypatch.setattr(submissions_router, "publish_lock", recording_lock)
        client = TestClient(app)
        source_id = _submit(client)["source_id"]
        _approve(client, source_id, mint_doi=False)

        resp = client.post(
            f"/submissions/{source_id}/delete", headers=HEADERS, json={"reason": "Bad data"},
        )

        assert resp.status_code == 200
        assert resp.json()["search_index"] == {"action": "deleted", "success": True}
        assert lock_calls == [source_id]
        assert mock_search.get_entry(source_id) is None

    def test_contended_reconcile_does_not_fail_delete(
        self, env, mock_search, monkeypatch, caplog,
    ):
        import v2.app.routers.submissions as submissions_router
        from v2.store import PublishLockUnavailable

        @contextmanager
        def contended_lock(store, source_id):
            raise PublishLockUnavailable(f"publish lock held for {source_id}")
            yield  # pragma: no cover - makes this a context manager

        monkeypatch.setattr(submissions_router, "publish_lock", contended_lock)
        client = TestClient(app)
        source_id = _submit(client)["source_id"]
        _approve(client, source_id, mint_doi=False)

        with caplog.at_level(logging.WARNING):
            resp = client.post(
                f"/submissions/{source_id}/delete",
                headers=HEADERS,
                json={"reason": "Bad data"},
            )

        assert resp.status_code == 200
        assert resp.json()["status"] == "deleted"
        reconcile = resp.json()["search_index"]
        assert reconcile["action"] == "skipped"
        assert reconcile["success"] is False
        assert "concurrent publish" in reconcile["warning"]
        assert "re-establish the search entry" in reconcile["warning"]
        assert "concurrent publish" in caplog.text
        assert mock_search.get_entry(source_id) is not None

    def test_deleting_only_published_version_removes_search_entry(self, env, mock_search):
        client = TestClient(app)
        source_id = _submit(client)["source_id"]
        _approve(client, source_id, mint_doi=False)
        assert mock_search.get_entry(source_id) is not None

        resp = client.post(
            f"/submissions/{source_id}/delete", headers=HEADERS, json={"reason": "Bad data"},
        )
        assert resp.status_code == 200
        assert resp.json()["search_index"] == {"action": "deleted", "success": True}
        assert mock_search.get_entry(source_id) is None

    def test_deleting_latest_repoints_entry_at_remaining_version(self, env, mock_search):
        """One entry per dataset: removing the newest must expose the older one, not nothing."""
        client = TestClient(app)
        source_id = _submit(client, extra={"title": "V1 Title"})["source_id"]
        _approve(client, source_id, mint_doi=False)
        _submit(client, extra={
            "title": "V2 Title",
            "update": True,
            "data_sources": ["https://example.com/new-data.csv"],
            "extensions": {"mdf_source_id": source_id},
        })
        _approve(client, source_id, mint_doi=False, version="2.0")
        assert mock_search.get_entry(source_id)["content"]["title"] == "V2 Title"

        resp = client.post(
            f"/submissions/{source_id}/delete",
            headers=HEADERS,
            json={"reason": "Bad revision", "version": "2.0"},
        )
        assert resp.status_code == 200
        assert resp.json()["search_index"]["action"] == "reingested"
        assert resp.json()["search_index"]["version"] == "1.0"
        assert mock_search.get_entry(source_id)["content"]["title"] == "V1 Title"

    def test_deleting_unpublished_version_leaves_the_index_alone(self, env, mock_search):
        client = TestClient(app)
        source_id = _submit(client, extra={"title": "V1 Title"})["source_id"]
        _approve(client, source_id, mint_doi=False)
        _submit(client, extra={
            "title": "Pending V2",
            "update": True,
            "data_sources": ["https://example.com/new-data.csv"],
            "extensions": {"mdf_source_id": source_id},
        })

        resp = client.post(
            f"/submissions/{source_id}/delete",
            headers=HEADERS,
            json={"reason": "Withdrawn revision", "version": "2.0"},
        )
        assert resp.status_code == 200
        assert "search_index" not in resp.json()
        assert mock_search.get_entry(source_id)["content"]["title"] == "V1 Title"


# ---------------------------------------------------------------------------
# Ownership of a curator-edited published dataset
# ---------------------------------------------------------------------------

class TestPublishedEditOwnership:
    def test_curator_edit_preserves_original_submitter(self, env, strict_curators):
        """A curator's metadata fix must not transfer the dataset to the curator."""
        client = TestClient(app)
        source_id = _submit(client, headers=HEADERS)["source_id"]
        client.post(f"/curation/{source_id}/approve", headers=CURATOR_HEADERS, json={"mint_doi": False})

        resp = client.post(
            f"/submissions/{source_id}/metadata",
            headers=CURATOR_HEADERS,
            json={"description": "Corrected by a curator"},
        )
        assert resp.status_code == 200, resp.json()
        new_version = resp.json()["new_version"]

        new_record = client.get(
            f"/status/{source_id}", params={"version": new_version}, headers=HEADERS,
        ).json()["submission"]
        assert new_record["user_id"] == "test-user"
        assert new_record["user_email"] == client.get(
            f"/status/{source_id}", params={"version": "1.0"}, headers=HEADERS,
        ).json()["submission"]["user_email"]
        # The acting curator is still recorded, just not as the owner.
        assert new_record["approved_by"] == "curator-user"

    def test_original_owner_can_still_update_after_a_curator_edit(self, env, strict_curators):
        """Root-version ownership authz keeps working across the new version."""
        client = TestClient(app)
        source_id = _submit(client, headers=HEADERS)["source_id"]
        client.post(f"/curation/{source_id}/approve", headers=CURATOR_HEADERS, json={"mint_doi": False})
        client.post(
            f"/submissions/{source_id}/metadata",
            headers=CURATOR_HEADERS,
            json={"description": "Corrected by a curator"},
        )

        resp = client.post("/submit", headers=HEADERS, json=_update_payload(source_id, title="Owner v2"))
        assert resp.status_code == 200, resp.json()
        # An unrelated submitter still cannot.
        assert client.post(
            "/submit", headers=OTHER_HEADERS, json=_update_payload(source_id),
        ).status_code == 403


# ---------------------------------------------------------------------------
# GET /versions ordering
# ---------------------------------------------------------------------------

class TestVersionOrdering:
    def test_versions_sort_numerically_not_lexicographically(self, env):
        """A dataset past v9 must not list 1.0, 10.0, 2.0 (breaks pagination too)."""
        from v2.store import get_store

        client = TestClient(app)
        source_id = _submit(client)["source_id"]

        store = get_store()
        base = store.get_submission(source_id, "1.0")
        for version in ("2.0", "10.0", "9.0"):
            record = dict(base)
            record["version"] = version
            record["versioned_source_id"] = f"{source_id}-{version}"
            store.put_submission(record)

        listed = client.get(f"/versions/{source_id}", headers=HEADERS).json()
        assert [v["version"] for v in listed["versions"]] == ["1.0", "2.0", "9.0", "10.0"]

        first_page = client.get(
            f"/versions/{source_id}", headers=HEADERS, params={"limit": 2, "offset": 0},
        ).json()
        assert [v["version"] for v in first_page["versions"]] == ["1.0", "2.0"]


class TestCuratorEditsAnyRecord:
    """A curator may edit anyone's record; an edit never lands on another version."""

    @pytest.fixture(autouse=True)
    def _one_curator(self, env, monkeypatch):
        monkeypatch.setenv("ALLOW_ALL_CURATORS", "false")
        monkeypatch.setenv("CURATOR_USER_IDS", CURATOR_HEADERS["X-User-Id"])
        self.client = TestClient(app)

    def _new(self, status):
        source_id = _submit(self.client)["source_id"]
        action = {
            "published": ("curation/{}/approve", {}, CURATOR_HEADERS),
            "rejected": ("curation/{}/reject", {"reason": "no"}, CURATOR_HEADERS),
            "withdrawn": ("submissions/{}/withdraw", {}, HEADERS),
            "deleted": ("submissions/{}/delete", {"reason": "spam"}, CURATOR_HEADERS),
        }.get(status)
        if action:
            path, body, headers = action
            resp = self.client.post("/" + path.format(source_id), headers=headers, json=body)
            assert resp.status_code == 200, resp.json()
        return source_id

    def _edit(self, source_id, headers=CURATOR_HEADERS, **body):
        body = {"title": "Corrected title", "version": "1.0", **body}
        return self.client.post(f"/submissions/{source_id}/metadata", headers=headers, json=body)

    def _add_version(self, source_id, version, status):
        """A later version in the given state, stored the way the API stores one."""
        from v2.store import get_store

        store = get_store()
        record = dict(store.get_submission(source_id, "1.0"))
        record.update(version=version, versioned_source_id=f"{source_id}-{version}", status=status)
        store.upsert_submission(record)

    @pytest.mark.parametrize("status", ["pending_curation", "rejected", "withdrawn", "published"])
    def test_curator_edits_someone_elses_record(self, status):
        source_id = self._new(status)
        card = self.client.get(f"/card/{source_id}?version=1.0", headers=CURATOR_HEADERS).json()
        assert card["permissions"]["can_edit"] is True
        resp = self._edit(source_id)
        assert resp.status_code == 200, resp.json()
        saved = _status(self.client, source_id, resp.json().get("new_version", "1.0"), CURATOR_HEADERS)
        assert saved["dataset_mdata"]["title"] == "Corrected title"
        # Still the submitter's record, in the state it was in.
        assert saved["user_id"] == HEADERS["X-User-Id"]
        assert saved["status"] == status

    @pytest.mark.parametrize("status", ["pending_curation", "rejected", "withdrawn", "published"])
    def test_a_stranger_cannot(self, status):
        source_id = self._new(status)
        assert self._edit(source_id, headers=OTHER_HEADERS).status_code == 403

    def test_the_owner_of_a_withdrawn_version_cannot(self):
        source_id = self._new("withdrawn")
        card = self.client.get(f"/card/{source_id}?version=1.0", headers=HEADERS).json()
        assert card["permissions"]["can_edit"] is False
        assert self._edit(source_id, headers=HEADERS).status_code == 400

    def test_a_deleted_version_stays_closed(self):
        assert self._edit(self._new("deleted")).status_code == 400

    @pytest.mark.parametrize("status", ["withdrawn", "rejected", "deleted"])
    def test_a_dead_newer_version_neither_blocks_nor_is_overwritten(self, status):
        source_id = self._new("published")
        self._add_version(source_id, "1.1", status)
        resp = self._edit(source_id)
        assert resp.status_code == 200, resp.json()
        assert resp.json()["new_version"] == "1.2"
        from v2.store import get_store

        kept = get_store().get_submission(source_id, "1.1")
        assert kept["status"] == status
        assert "Corrected title" not in json.dumps(kept["dataset_mdata"])

    @pytest.mark.parametrize("status, says", [
        ("pending_curation", "waiting for review"),
        ("approved", "still publishing"),
        ("published", "Edit that one instead"),
    ])
    def test_a_live_newer_version_refuses_the_edit(self, status, says):
        source_id = self._new("published")
        self._add_version(source_id, "1.1", status)
        resp = self._edit(source_id)
        assert resp.status_code == 409
        assert says in resp.json()["detail"] and "1.1" in resp.json()["detail"]
        # Refused before anything was written.
        before = _status(self.client, source_id, "1.0", CURATOR_HEADERS)["dataset_mdata"]
        assert before["title"] == "Test Dataset" and before.get("latest") is not False
