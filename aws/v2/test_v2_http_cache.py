"""Tests for HTTP caching headers, ETag/304, Vary, GZip compression, and zero-leakage rules."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from v2.app import app
from v2.app.middleware import (
    CACHE_CONTROL_PRIVATE,
    CACHE_CONTROL_PUBLIC_DEFAULT,
    CACHE_CONTROL_PUBLIC_IMMUTABLE,
    CACHE_CONTROL_PUBLIC_SEARCH,
    etag_matches,
    merge_vary_header,
    reset_middleware_state,
)
from v2.app.models import AuthContext
from v2.app.routers.cards import _resolve_published
from v2.storage import reset_storage_backend
from v2.store import get_store

OWNER_ID = "owner-user-1"
READER_ID = "reader-user-2"

LARGE_DESCRIPTION = (
    "Comprehensive benchmark dataset for HTTP caching and gzip compression tests. " * 30
)

SAMPLE_PROFILE = {
    "total_files": 2,
    "total_bytes": 4096,
    "formats": {"csv": 2},
    "files": [
        {
            "path": "data/sample.csv",
            "filename": "sample.csv",
            "size_bytes": 2048,
            "content_type": "text/csv",
            "format": "csv",
            "columns": [{"name": "formula", "dtype": "str"}, {"name": "bandgap", "dtype": "float"}],
            "n_rows": 100,
            "sample_rows": [{"formula": "Si", "bandgap": 1.12}],
        },
        {
            "path": "data/extra.csv",
            "filename": "extra.csv",
            "size_bytes": 2048,
            "content_type": "text/csv",
            "format": "csv",
        },
    ],
}


def _assert_public_cacheable(resp, *, expected_cc: Optional[str] = None) -> None:
    cc = resp.headers.get("cache-control", "")
    assert "public" in cc.lower(), f"Expected public Cache-Control, got {cc!r}"
    assert "s-maxage=" in cc.lower(), f"Expected s-maxage in Cache-Control, got {cc!r}"
    if expected_cc:
        assert cc == expected_cc, f"Expected {expected_cc!r}, got {cc!r}"
    etag = resp.headers.get("etag")
    assert etag and etag.startswith('W/"') and etag.endswith('"'), f"Bad ETag: {etag!r}"
    vary_tokens = {t.strip().lower() for t in resp.headers.get("vary", "").split(",") if t.strip()}
    assert {"authorization", "x-groups-token"}.issubset(vary_tokens), f"Bad Vary: {resp.headers.get('vary')!r}"


def _assert_private_no_store(resp) -> None:
    cc = (resp.headers.get("cache-control") or "").lower()
    assert cc == CACHE_CONTROL_PRIVATE, f"Expected private, no-store, got {cc!r}"
    assert "public" not in cc and "s-maxage" not in cc
    assert "etag" not in resp.headers, f"Unexpected ETag on private response: {resp.headers.get('etag')!r}"


@pytest.fixture()
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_path = tmp_path / "store.db"
    monkeypatch.setenv("STORE_BACKEND", "sqlite")
    monkeypatch.setenv("SQLITE_PATH", str(db_path))
    monkeypatch.setenv("ASYNC_DISPATCH_MODE", "inline")
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.setenv("FILE_STORE_PATH", str(tmp_path / "files"))
    monkeypatch.setenv("AUTH_MODE", "dev")
    monkeypatch.setenv("LOCAL_DEV_AUTH", "true")
    monkeypatch.delenv("ALLOW_ALL_CURATORS", raising=False)
    monkeypatch.setenv("USE_MOCK_DATACITE", "true")
    monkeypatch.setenv("USE_MOCK_SEARCH", "true")
    reset_storage_backend()
    reset_middleware_state()
    yield
    reset_storage_backend()
    reset_middleware_state()


def _seed_dataset(
    source_id: str,
    version: str,
    *,
    status: str = "published",
    acl: Optional[List[str]] = None,
    user_id: str = OWNER_ID,
    title: str = "Cached Dataset",
    with_profile: bool = True,
) -> Dict[str, Any]:
    store = get_store()
    record: Dict[str, Any] = {
        "source_id": source_id,
        "version": version,
        "user_id": user_id,
        "user_email": f"{user_id}@example.org",
        "organization": "MDF",
        "status": status,
        "acl": ["public"] if acl is None else acl,
        "doi": f"10.18126/{source_id}-v{version}",
        "dataset_doi": f"10.18126/{source_id}",
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": f"2026-01-0{version[0]}T00:00:00Z",
        "published_at": "2026-01-01T00:00:00Z" if status == "published" else None,
        "file_count": 2,
        "total_bytes": 4096,
        "view_count": 0,
        "download_count": 0,
        "dataset_mdata": json.dumps({
            "title": title,
            "authors": [{"name": "Jane Researcher"}],
            "description": LARGE_DESCRIPTION,
            "data_sources": ["https://example.org/sample.csv"],
            "keywords": ["materials", "cache"],
            "publisher": "MDF",
            "publication_year": 2026,
            "latest": True,
        }),
    }
    if with_profile:
        record["dataset_profile"] = json.dumps(SAMPLE_PROFILE)
    store.upsert_submission(record)
    return record


def test_etag_and_vary_helpers():
    assert etag_matches('W/"abc123"', 'W/"abc123"')
    assert etag_matches('"abc123"', 'W/"abc123"')
    assert etag_matches('"other", W/"abc123"', 'W/"abc123"')
    assert etag_matches("*", 'W/"abc123"')
    assert not etag_matches('W/"nope"', 'W/"abc123"')
    assert not etag_matches(None, 'W/"abc123"')

    hdrs = {"Vary": "Accept-Encoding, authorization"}
    merge_vary_header(hdrs, ("Authorization", "X-Groups-Token"))
    assert hdrs["Vary"] == "Accept-Encoding, authorization, X-Groups-Token"


def test_public_endpoints_emit_cache_headers_and_304_in_production_mode(env, monkeypatch):
    _seed_dataset("pub_ds", "1.0", title="Public v1")
    _seed_dataset("pub_ds", "2.0", title="Public v2")

    monkeypatch.setenv("AUTH_MODE", "production")
    monkeypatch.delenv("LOCAL_DEV_AUTH", raising=False)

    client = TestClient(app)

    # Unpinned routes -> default 300s s-maxage
    for path in (
        "/card/pub_ds?track=false",
        "/card/pub_ds?format=agent&track=false",
        "/detail/pub_ds?track=false",
        "/citation/pub_ds?format=bibtex",
        "/versions/pub_ds",
        "/stats/pub_ds",
        "/datasets/pub_ds/related?by=author",
        "/preview/pub_ds?track=false",
        "/preview/pub_ds/files",
        "/preview/pub_ds/files/data/sample.csv",
        "/preview/pub_ds/sample",
    ):
        r = client.get(path)
        assert r.status_code == 200, f"{path}: {r.status_code} {r.text}"
        _assert_public_cacheable(r, expected_cc=CACHE_CONTROL_PUBLIC_DEFAULT)
        # Matching If-None-Match returns 304 Not Modified with empty body
        r304 = client.get(path, headers={"If-None-Match": r.headers["etag"]})
        assert r304.status_code == 304, f"{path} conditional returned {r304.status_code}"
        assert r304.content == b""
        _assert_public_cacheable(r304, expected_cc=CACHE_CONTROL_PUBLIC_DEFAULT)
        # Non-matching ETag returns 200
        r200 = client.get(path, headers={"If-None-Match": 'W/"mismatch"'})
        assert r200.status_code == 200

    # Pinned immutable versions -> longer 3600s s-maxage
    for path in (
        "/card/pub_ds?version=1.0&track=false",
        "/detail/pub_ds-1.0?track=false",
        "/detail/pub_ds?version=1.0&track=false",
        "/citation/pub_ds?version=1.0&format=apa",
        "/versions/pub_ds/diff?from=1.0&to=2.0",
    ):
        r = client.get(path)
        assert r.status_code == 200, f"{path}: {r.status_code} {r.text}"
        _assert_public_cacheable(r, expected_cc=CACHE_CONTROL_PUBLIC_IMMUTABLE)

    # Mutable ?version=latest -> default 300s s-maxage (never immutable 3600s)
    for path in (
        "/card/pub_ds?version=latest&track=false",
        "/card/pub_ds?version=LATEST&track=false",
        "/detail/pub_ds?version=latest&track=false",
        "/citation/pub_ds?version=latest&format=apa",
    ):
        r = client.get(path)
        assert r.status_code == 200, f"{path}: {r.status_code} {r.text}"
        _assert_public_cacheable(r, expected_cc=CACHE_CONTROL_PUBLIC_DEFAULT)

    # Search -> shorter 120s s-maxage
    rs = client.get("/search?limit=10")
    assert rs.status_code == 200
    _assert_public_cacheable(rs, expected_cc=CACHE_CONTROL_PUBLIC_SEARCH)
    rs304 = client.get("/search?limit=10", headers={"If-None-Match": rs.headers["etag"]})
    assert rs304.status_code == 304


def test_304_and_track_false_do_not_increment_view_count(env, monkeypatch):
    _seed_dataset("tracked_ds", "1.0")
    monkeypatch.setenv("AUTH_MODE", "production")
    monkeypatch.delenv("LOCAL_DEV_AUTH", raising=False)

    client = TestClient(app)
    store = get_store()

    r1 = client.get("/card/tracked_ds")
    assert r1.status_code == 200
    etag = r1.headers["etag"]
    assert store.get_submission("tracked_ds", "1.0")["view_count"] == 1

    # Conditional 304 must NOT double-count
    r304 = client.get("/card/tracked_ds", headers={"If-None-Match": etag})
    assert r304.status_code == 304
    assert store.get_submission("tracked_ds", "1.0")["view_count"] == 1

    # track=false must NOT increment
    r_nt = client.get("/card/tracked_ds?track=false")
    assert r_nt.status_code == 200
    assert store.get_submission("tracked_ds", "1.0")["view_count"] == 1

    # Preview 304 must NOT increment
    rp1 = client.get("/preview/tracked_ds")
    assert rp1.status_code == 200
    assert store.get_submission("tracked_ds", "1.0")["view_count"] == 2
    rp304 = client.get("/preview/tracked_ds", headers={"If-None-Match": rp1.headers["etag"]})
    assert rp304.status_code == 304
    assert store.get_submission("tracked_ds", "1.0")["view_count"] == 2


def test_private_auth_unpublished_and_errors_are_always_private_no_store(env, monkeypatch):
    _seed_dataset("pub_ds", "1.0", acl=["public"])
    _seed_dataset("priv_ds", "1.0", acl=[OWNER_ID])
    _seed_dataset("wd_ds", "1.0", status="withdrawn", acl=["public"])
    _seed_dataset("pend_ds", "1.0", status="pending_curation", acl=["public"])

    client = TestClient(app)

    # Dev mode with X-User-Id -> ALWAYS private, no-store
    for path, hdrs, expected_status in (
        ("/card/pub_ds?track=false", {"X-User-Id": READER_ID}, 200),
        ("/card/priv_ds?track=false", {}, 404),
        ("/card/priv_ds?track=false", {"X-User-Id": OWNER_ID}, 200),
        ("/card/wd_ds?track=false", {}, 404),
        ("/card/wd_ds?track=false", {"X-User-Id": OWNER_ID}, 200),
        ("/card/pend_ds?version=1.0&track=false", {}, 404),
        ("/card/pend_ds?version=1.0&track=false", {"X-User-Id": OWNER_ID}, 200),
        ("/card/does-not-exist", {}, 404),
        ("/card/pub_ds?format=bogus", {}, 400),
        ("/status/pub_ds", {}, 200),
        ("/status?source_id=pub_ds", {}, 200),
        ("/submissions", {"X-User-Id": OWNER_ID}, 200),
        ("/search?q=cache", {"X-User-Id": READER_ID}, 200),
        ("/preview/priv_ds?track=false", {}, 404),
        ("/preview/priv_ds?track=false", {"X-User-Id": OWNER_ID}, 200),
        ("/versions/priv_ds", {}, 404),
        ("/stats/priv_ds", {}, 404),
    ):
        r = client.get(path, headers=hdrs)
        assert r.status_code == expected_status, f"{path} hdrs={hdrs}: {r.status_code}"
        _assert_private_no_store(r)

    # Production mode: ANY auth header (even invalid bearer or standalone X-Groups-Token)
    monkeypatch.setenv("AUTH_MODE", "production")
    monkeypatch.delenv("LOCAL_DEV_AUTH", raising=False)

    fake_ctx = AuthContext(
        user_id=READER_ID,
        name="Reader",
        user_email="reader@example.org",
        identities=[],
        group_info={},
        dependent_token={},
    )
    for path, hdrs in (
        ("/card/pub_ds?track=false", {"Authorization": "Bearer invalid-token"}),
        ("/card/pub_ds?track=false", {"X-Groups-Token": "some-groups-token"}),
        ("/search?limit=5", {"Authorization": "Bearer invalid-token"}),
        ("/search?limit=5", {"X-Groups-Token": "some-groups-token"}),
        ("/datasets/pub_ds/related", {"Authorization": "Bearer invalid-token"}),
        ("/preview/pub_ds?track=false", {"Authorization": "Bearer invalid-token"}),
        ("/versions/pub_ds", {"Authorization": "Bearer invalid-token"}),
        ("/stats/pub_ds", {"Authorization": "Bearer invalid-token"}),
    ):
        r = client.get(path, headers=hdrs)
        _assert_private_no_store(r)

    # Authenticated valid user in production mode -> ALWAYS private, no-store
    with patch("v2.app.auth.get_auth", return_value=fake_ctx):
        r = client.get("/card/pub_ds?track=false", headers={"Authorization": "Bearer valid-token"})
        assert r.status_code == 200
        _assert_private_no_store(r)


def test_gzip_compression_preserves_cache_vary_and_cors_headers(env, monkeypatch):
    _seed_dataset("gzip_ds", "1.0")
    monkeypatch.setenv("AUTH_MODE", "production")
    monkeypatch.delenv("LOCAL_DEV_AUTH", raising=False)

    client = TestClient(app)
    r = client.get(
        "/card/gzip_ds?track=false",
        headers={
            "Accept-Encoding": "gzip",
            "Origin": "https://materialsdatafacility.org",
        },
    )
    assert r.status_code == 200
    assert r.headers.get("content-encoding") == "gzip"
    assert r.headers.get("access-control-allow-origin") == "*"
    _assert_public_cacheable(r, expected_cc=CACHE_CONTROL_PUBLIC_DEFAULT)
    vary_tokens = {t.strip().lower() for t in r.headers.get("vary", "").split(",") if t.strip()}
    assert "accept-encoding" in vary_tokens
    assert r.json()["card"]["source_id"] == "gzip_ds"


def test_anonymous_search_skips_stream_scan(env, monkeypatch):
    _seed_dataset("s_ds", "1.0")
    monkeypatch.setenv("AUTH_MODE", "production")
    monkeypatch.delenv("LOCAL_DEV_AUTH", raising=False)

    client = TestClient(app)
    with patch("v2.app.routers.search.search_all", wraps=__import__("v2.search", fromlist=["search_all"]).search_all) as spy:
        r = client.get("/search?q=materials")
        assert r.status_code == 200
        assert spy.call_count == 1
        assert spy.call_args.kwargs["include_streams"] is False


def test_resolve_published_legacy_fallback_avoids_redundant_list_versions(env):
    _seed_dataset("canon_ds", "1.0", status="published", acl=["public"])
    store = get_store()
    legacy_rec = store.get_submission("canon_ds", "1.0")
    legacy_rec["legacy_source_id"] = "old_v1_alias"
    # Make the legacy row itself pending so fallback must pick canonical_versions
    # (simulated via wrapper returning a non-published legacy stub).
    pending_stub = dict(legacy_rec, status="pending_curation")
    pub_rec = dict(legacy_rec, status="published")

    calls: List[str] = []

    class SpyStore:
        def get(self, source_id: str, version: Optional[str] = None):
            calls.append(f"get:{source_id}:{version}")
            return None

        def get_by_legacy_source_id(self, legacy_id: str):
            calls.append(f"legacy:{legacy_id}")
            return pending_stub if legacy_id == "old_v1_alias" else None

        def list_versions(self, source_id: str):
            calls.append(f"list_versions:{source_id}")
            return [pub_rec] if source_id == "canon_ds" else []

    rec, canon = _resolve_published(SpyStore(), "old_v1_alias", None, None)  # type: ignore[arg-type]
    assert rec is not None and rec["source_id"] == "canon_ds"
    assert canon == "canon_ds"
    assert calls.count("list_versions:canon_ds") == 1, f"Duplicate list_versions calls: {calls}"
    assert "get:canon_ds:None" not in calls, f"Redundant get on canonical: {calls}"
