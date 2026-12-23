"""An old (v1) id belongs to the dataset MDF migrated it for, and to nobody else.

``extensions.legacy_source_id`` is promoted to the key old links resolve by.
These tests replay a submitter naming someone else's dataset there.
"""

import json
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from v2 import read_cache
from v2.app import app
from v2.app.middleware import reset_middleware_state
from v2.storage import reset_storage_backend
from v2.store import get_store

VICTIM = {"X-User-Id": "victim"}
ATTACKER = {"X-User-Id": "attacker"}
CURATOR = {"X-User-Id": "curator"}
CLAIM = {"extensions": {"legacy_source_id": "victim-data"}}


@pytest.fixture()
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    for key, value in {
        "STORE_BACKEND": "sqlite",
        "SQLITE_PATH": str(tmp_path / "store.db"),
        "ASYNC_DISPATCH_MODE": "inline",
        "STORAGE_BACKEND": "local",
        "FILE_STORE_PATH": str(tmp_path / "files"),
        "COVER_LOCAL_DIR": str(tmp_path / "covers"),
        "AUTH_MODE": "dev",
        "LOCAL_DEV_AUTH": "true",
        "ALLOW_ALL_CURATORS": "false",
        "CURATOR_USER_IDS": "curator",
        "USE_MOCK_DATACITE": "true",
        "USE_MOCK_SEARCH": "true",
    }.items():
        monkeypatch.setenv(key, value)
    reset_storage_backend()
    reset_middleware_state()
    yield TestClient(app)
    reset_storage_backend()
    reset_middleware_state()


def _payload(source_id, title, **extra):
    return {
        "title": title,
        "source_id": source_id,
        "authors": [{"name": "A"}],
        "data_sources": ["https://example.com/x.csv"],
        **extra,
    }


def _submit(client, who, source_id, title, publish=True, **extra):
    resp = client.post("/submit", headers=who, json=_payload(source_id, title, **extra))
    assert resp.status_code == 200, resp.text
    if publish:
        resp = client.post(f"/curation/{source_id}/approve", headers=CURATOR, json={})
        assert resp.status_code == 200, resp.text


def _stamp(source_id, legacy_id, **changes):
    """Store an old id the way migration does: on the record and in the blob."""
    store = get_store()
    record = dict(store.get_submission(source_id, "1.0"), legacy_source_id=legacy_id, **changes)
    mdata = record["dataset_mdata"]
    mdata = json.loads(mdata) if isinstance(mdata, str) else dict(mdata)
    mdata.setdefault("extensions", {})["legacy_source_id"] = legacy_id
    record["dataset_mdata"] = json.dumps(mdata)
    store.upsert_submission(record)


class TestClaimingAnId:
    @pytest.mark.parametrize("who", [ATTACKER, CURATOR])
    def test_an_edit_cannot_add_one(self, client, who):
        _submit(client, VICTIM, "victim-data", "VICTIM")
        _submit(client, ATTACKER, "evil-data", "EVIL")
        resp = client.post("/submissions/evil-data/metadata", headers=who, json=CLAIM)
        assert resp.status_code == 400
        assert "legacy_source_id" in resp.json()["detail"]
        assert get_store().get_by_legacy_source_id("victim-data") is None

    @pytest.mark.parametrize("claimed", ["victim-data", ["victim-data"], {"a": 1}, 7])
    def test_a_new_submission_cannot_carry_one(self, client, claimed):
        body = _payload("evil-data", "EVIL", extensions={"legacy_source_id": claimed})
        assert client.post("/submit", headers=ATTACKER, json=body).status_code == 400
        assert get_store().list_versions("evil-data") == []

    def test_nor_an_update_submission(self, client):
        _submit(client, ATTACKER, "evil-data", "EVIL")
        body = _payload("evil-data", "EVIL", update=True, **CLAIM)
        assert client.post("/submit", headers=ATTACKER, json=body).status_code == 400
        assert [v["version"] for v in get_store().list_versions("evil-data")] == ["1.0"]

    def test_nor_the_old_payload_format(self, client):
        body = {
            "dc": {
                "titles": [{"title": "EVIL"}],
                "creators": [{"creatorName": "A"}],
            },
            "data_sources": ["https://example.com/x.csv"],
            "custom": {"legacy_source_id": "victim-data"},
        }
        resp = client.post("/submit", headers=ATTACKER, json=body)
        assert resp.status_code == 400
        assert "legacy_source_id" in resp.json()["detail"]

    def test_a_migrated_dataset_can_still_be_edited_and_updated(self, client):
        _submit(client, VICTIM, "moved-data", "MOVED")
        _stamp("moved-data", "moved-data_v1")
        same = {"legacy_source_id": "moved-data_v1", "note": "kept"}
        resp = client.post(
            "/submissions/moved-data/metadata", headers=VICTIM, json={"title": "Better", "extensions": same}
        )
        assert resp.status_code == 200, resp.text
        assert client.get("/card/moved-data_v1").json()["canonical_source_id"] == "moved-data"
        body = _payload("moved-data", "MOVED", update=True, extensions=same)
        assert client.post("/submit", headers=VICTIM, json=body).status_code == 200
        other = {"extensions": {"legacy_source_id": "victim-data"}}
        assert client.post(
            "/submissions/moved-data/metadata", headers=VICTIM, json={**other, "version": "1.1"}
        ).status_code == 400


class TestARecordThatAlreadyClaimsOne:
    """Bad rows written before the check existed must not take anything over."""

    def _titles(self, client, headers=None):
        # Fill the alias cache, then drop everything else, as an expiry would.
        client.get("/card/victim-data?version=99.0")
        get_store().get_by_legacy_source_id("victim-data")
        read_cache._versions_cache.clear()
        read_cache._public_versions_cache.clear()
        out = []
        for path in ("/card/victim-data", "/detail/victim-data", "/citation/victim-data", "/versions/victim-data"):
            resp = client.get(path, headers=headers or {})
            out.append((resp.status_code, "EVIL" in resp.text or "evil-data" in resp.text))
        return out

    def test_a_published_dataset_keeps_its_page(self, client):
        _submit(client, VICTIM, "victim-data", "VICTIM")
        _submit(client, ATTACKER, "evil-data", "EVIL")
        _stamp("evil-data", "victim-data")
        assert self._titles(client) == [(200, False)] * 4
        # A version only the other record has is not served under this id.
        assert client.get("/card/victim-data?version=99.0").status_code == 404
        resp = client.post("/submissions/victim-data/metadata", headers=VICTIM, json={"title": "Mine"})
        assert resp.status_code == 200, resp.text

    @pytest.mark.parametrize("status", ["pending_curation", "withdrawn", "rejected"])
    def test_so_does_one_that_is_not_public(self, client, status):
        _submit(client, VICTIM, "victim-data", "VICTIM", publish=False)
        store = get_store()
        store.update_status("victim-data", "1.0", status)
        _submit(client, ATTACKER, "evil-data", "EVIL")
        _stamp("evil-data", "victim-data")
        assert self._titles(client) == [(404, False)] * 4
        assert client.get("/card/victim-data?version=1.0", headers=VICTIM).json()["card"]["title"] == "VICTIM"

    def test_an_old_id_still_redirects_once_its_own_rows_are_deleted(self, client):
        _submit(client, VICTIM, "old-name", "OLD")
        get_store().update_status("old-name", "1.0", "deleted")
        _submit(client, VICTIM, "new-name", "NEW")
        _stamp("new-name", "old-name")
        body = client.get("/card/old-name").json()
        assert body["card"]["title"] == "NEW" and body["redirected_from"] == "old-name"
