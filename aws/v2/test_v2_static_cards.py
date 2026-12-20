"""Tests for pre-built static public dataset card JSON cache (v2.static_cards)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import MagicMock

import pytest

from v2.static_cards import (
    STATIC_CARD_CACHE_CONTROL,
    STATIC_CARD_SCHEMA_VERSION,
    LocalStaticCardStorage,
    NoopStaticCardStorage,
    S3StaticCardStorage,
    build_public_static_bundle,
    card_object_key,
    cloudfront_invalidation_path,
    delete_static_card,
    sync_static_card,
)
from v2.store import SqliteSubmissionStore


def _make_record(
    source_id: str = "perovskite_ds",
    version: str = "1.0",
    *,
    status: str = "published",
    acl: List[str] | None = None,
    title: str = "Perovskite Dataset",
    doi: str = "10.18126/test-1234",
) -> Dict[str, Any]:
    effective_acl = ["public"] if acl is None else acl
    mdata = {
        "title": title,
        "authors": [{"name": "Doe, Jane", "affiliations": ["UChicago"]}],
        "description": "Measured perovskite bandgaps.",
        "keywords": ["perovskite", "simulation"],
        "organization": "MDF Open",
        "license": {"name": "CC-BY-4.0"},
        "publication_year": 2026,
        "acl": effective_acl,
        "data_sources": ["https://data.materialsdatafacility.org/mdf_open/perovskite_ds/"],
    }
    return {
        "source_id": source_id,
        "version": version,
        "user_id": "owner-1",
        "status": status,
        "acl": effective_acl,
        "doi": doi,
        "dataset_doi": doi,
        "organization": "MDF Open",
        "dataset_mdata": json.dumps(mdata),
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-02T00:00:00Z",
        "published_at": "2026-01-02T00:00:00Z" if status == "published" else None,
    }


@pytest.fixture
def sqlite_store(tmp_path: Path) -> SqliteSubmissionStore:
    return SqliteSubmissionStore(str(tmp_path / "static_cards.db"))


def test_card_object_key_and_cloudfront_path_safety():
    assert card_object_key("mdf-7360e35686") == "cards/mdf-7360e35686.json"
    assert cloudfront_invalidation_path("levine abo2179") == "/cards/levine%20abo2179.json"

    for bad in ("", "  ", ".", "..", "../secret", "a/b", "a\\b", "bad\x00id"):
        with pytest.raises(ValueError):
            card_object_key(bad)


def test_sync_writes_public_bundle_with_stable_cover_urls_and_filtered_versions(
    sqlite_store: SqliteSubmissionStore, tmp_path: Path
):
    sqlite_store.upsert_submission(_make_record("ds_pub", "1.0", title="V1"))
    sqlite_store.upsert_submission(_make_record("ds_pub", "2.0", title="V2"))
    # Pending v3.0 and withdrawn v0.9 must NOT leak into public versions list
    sqlite_store.upsert_submission(
        _make_record("ds_pub", "3.0", status="pending_curation", title="Draft V3")
    )
    sqlite_store.upsert_submission(
        _make_record("ds_pub", "0.9", status="withdrawn", title="Withdrawn V0.9")
    )
    sqlite_store.put_cover(
        "ds_pub",
        {
            "status": "ready",
            "s3_key": "covers/ds_pub/full.jpg",
            "thumb_s3_key": "covers/ds_pub/thumb.jpg",
            "sha256": "abcdef1234567890fedcba",
            "width": 1200,
            "height": 800,
            "content_type": "image/jpeg",
            "alt": "Crystal slab",
            "caption": "Layered slab",
            "source_kind": "upload",
            "updated_at": "2026-01-03T00:00:00Z",
        },
    )

    storage = LocalStaticCardStorage(str(tmp_path / "static"))
    res = sync_static_card(sqlite_store, "ds_pub", storage=storage, include_related=False)

    assert res["action"] == "written"
    assert res["version"] == "2.0"

    written_path = tmp_path / "static" / "cards" / "ds_pub.json"
    assert written_path.exists()
    bundle = json.loads(written_path.read_text(encoding="utf-8"))

    assert bundle["schema_version"] == STATIC_CARD_SCHEMA_VERSION
    assert bundle["source_id"] == "ds_pub"
    assert bundle["version"] == "2.0"
    assert bundle["card"]["title"] == "V2"
    # Citations included
    assert "apa" in bundle["citations"]
    assert "bibtex" in bundle["citations"]
    # Versions list includes ONLY public published releases, numerically sorted
    assert [v["version"] for v in bundle["versions"]["versions"]] == ["1.0", "2.0"]
    assert bundle["versions"]["total_count"] == 2
    # Cover photo uses permanent stable redirect URLs with content-hash cache-buster,
    # NEVER an expiring presigned S3 URL
    cover = bundle["card"]["cover_photo"]
    assert cover["url"] == "/datasets/ds_pub/cover?v=abcdef123456"
    assert cover["thumb_url"] == "/datasets/ds_pub/cover?variant=thumb&v=abcdef123456"
    assert cover["stable_url"] == "/datasets/ds_pub/cover?v=abcdef123456"
    assert "X-Amz-Signature" not in cover["url"]


def test_d3_fail_closed_deletes_static_card_when_newest_published_is_restricted(
    sqlite_store: SqliteSubmissionStore, tmp_path: Path
):
    storage = LocalStaticCardStorage(str(tmp_path / "static"))
    sqlite_store.upsert_submission(_make_record("ds_acl", "1.0", acl=["public"]))
    res1 = sync_static_card(sqlite_store, "ds_acl", storage=storage, include_related=False)
    assert res1["action"] == "written"
    target_file = tmp_path / "static" / "cards" / "ds_acl.json"
    assert target_file.exists()

    # Publish a newer restricted version -> D3 fail-closed must DELETE the static file
    sqlite_store.upsert_submission(
        _make_record("ds_acl", "1.1", acl=["urn:globus:groups:id:private-team"])
    )
    res2 = sync_static_card(sqlite_store, "ds_acl", storage=storage, include_related=False)
    assert res2["action"] == "deleted"
    assert not target_file.exists()


def test_unpublished_and_withdrawn_records_never_write_static_card(
    sqlite_store: SqliteSubmissionStore, tmp_path: Path
):
    storage = LocalStaticCardStorage(str(tmp_path / "static"))
    sqlite_store.upsert_submission(
        _make_record("ds_draft", "1.0", status="pending_curation")
    )
    assert build_public_static_bundle(sqlite_store, "ds_draft", include_related=False) is None
    res = sync_static_card(sqlite_store, "ds_draft", storage=storage, include_related=False)
    assert res["action"] == "deleted"
    assert not (tmp_path / "static" / "cards" / "ds_draft.json").exists()


def test_s3_storage_sets_headers_and_invalidates_cloudfront(sqlite_store: SqliteSubmissionStore):
    sqlite_store.upsert_submission(_make_record("ds_s3", "1.0"))
    mock_s3 = MagicMock()
    mock_cf = MagicMock()
    storage = S3StaticCardStorage(
        "mdf-public-cards-staging-123",
        distribution_id="EDIST12345",
        s3_client=mock_s3,
        cf_client=mock_cf,
    )

    res = sync_static_card(sqlite_store, "ds_s3", storage=storage, include_related=False)
    assert res["action"] == "written"
    mock_s3.put_object.assert_called_once()
    put_kwargs = mock_s3.put_object.call_args.kwargs
    assert put_kwargs["Bucket"] == "mdf-public-cards-staging-123"
    assert put_kwargs["Key"] == "cards/ds_s3.json"
    assert put_kwargs["ContentType"] == "application/json; charset=utf-8"
    assert put_kwargs["CacheControl"] == STATIC_CARD_CACHE_CONTROL
    mock_cf.create_invalidation.assert_called_once()
    inv_kwargs = mock_cf.create_invalidation.call_args.kwargs
    assert inv_kwargs["DistributionId"] == "EDIST12345"
    assert inv_kwargs["InvalidationBatch"]["Paths"]["Items"] == ["/cards/ds_s3.json"]

    # Explicit delete also deletes from S3 and invalidates CloudFront
    mock_s3.reset_mock()
    mock_cf.reset_mock()
    del_res = delete_static_card("ds_s3", storage=storage)
    assert del_res["action"] == "deleted"
    mock_s3.delete_object.assert_called_once_with(
        Bucket="mdf-public-cards-staging-123", Key="cards/ds_s3.json"
    )
    mock_cf.create_invalidation.assert_called_once()


def test_noop_storage_skips_cleanly(sqlite_store: SqliteSubmissionStore):
    sqlite_store.upsert_submission(_make_record("ds_noop", "1.0"))
    res = sync_static_card(
        sqlite_store, "ds_noop", storage=NoopStaticCardStorage(), include_related=False
    )
    assert res["action"] == "skipped"
