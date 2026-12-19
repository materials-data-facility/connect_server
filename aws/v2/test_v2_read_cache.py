"""Unit tests for v2.read_cache: public-only isolation, TTL/LRU bounds,
invalidation, ETag/fingerprint stability, and coalesced view counting.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from v2 import read_cache


@pytest.fixture(autouse=True)
def _clean_cache():
    read_cache.clear_all()
    read_cache.reset_cache_stats()
    yield
    read_cache.clear_all()
    read_cache.reset_cache_stats()


def _public_record(
    source_id: str = "ds-pub",
    version: str = "1.0",
    *,
    title: str = "Public Dataset",
    status: str = "published",
    acl=None,
    legacy_source_id: str | None = None,
    updated_at: str = "2026-01-01T00:00:00Z",
    view_count: int = 0,
):
    rec = {
        "source_id": source_id,
        "version": version,
        "status": status,
        "organization": "MDF Open",
        "updated_at": updated_at,
        "view_count": view_count,
        "dataset_mdata": json.dumps({
            "title": title,
            "authors": [{"name": "Jane Doe"}],
            "data_sources": ["https://example.com/a.csv"],
        }),
    }
    if acl is not None:
        rec["acl"] = acl
    if legacy_source_id is not None:
        rec["legacy_source_id"] = legacy_source_id
    return rec


class TestPublicOnlyGating:
    def test_is_public_published_record_accepts_only_strict_public_published(self):
        assert read_cache.is_public_published_record(_public_record()) is True
        assert read_cache.is_public_published_record(_public_record(acl=["public"])) is True

        # Non-published statuses MUST be rejected
        for bad_status in (
            "pending_curation",
            "approved",
            "rejected",
            "withdrawn",
            "deleted",
            "draft",
            None,
            "",
        ):
            assert (
                read_cache.is_public_published_record(_public_record(status=bad_status))
                is False
            ), bad_status

        # Restricted, group, mixed, or unreadable ACLs MUST fail closed
        assert (
            read_cache.is_public_published_record(
                _public_record(acl=["urn:globus:auth:identity:user-1"])
            )
            is False
        )
        assert (
            read_cache.is_public_published_record(
                _public_record(acl=["urn:globus:groups:id:group-1"])
            )
            is False
        )
        assert (
            read_cache.is_public_published_record(
                _public_record(acl=["public", "urn:globus:auth:identity:user-1"])
            )
            is False
        )
        # Malformed dataset_mdata without top-level acl fails closed
        malformed = {
            "source_id": "bad",
            "version": "1.0",
            "status": "published",
            "dataset_mdata": "{not-json",
        }
        assert read_cache.is_public_published_record(malformed) is False
        assert read_cache.is_public_published_record(None) is False

    def test_private_restricted_unpublished_records_never_enter_any_cache(self):
        scope = ("test", "scope-1")
        restricted = _public_record(
            "ds-priv", "1.0", acl=["urn:globus:auth:identity:alice"], legacy_source_id="old-priv"
        )
        pending = _public_record("ds-pend", "1.0", status="pending_curation")
        withdrawn = _public_record("ds-wd", "1.0", status="withdrawn")

        for rec in (restricted, pending, withdrawn):
            sid = rec["source_id"]
            assert read_cache.set_cached_submission(scope, sid, "1.0", rec) is False
            assert read_cache.get_cached_submission(scope, sid, "1.0") is None
            assert read_cache.set_cached_versions(scope, sid, [rec]) is False
            assert read_cache.get_cached_versions(scope, sid) is None
            assert read_cache.set_cached_artifact("card", rec, "fp1", {"title": "secret"}) is False
            assert read_cache.get_cached_artifact("card", sid, "1.0", "fp1") is None

        assert read_cache.set_cached_legacy(scope, "old-priv", restricted) is False
        assert read_cache.get_cached_legacy(scope, "old-priv") is None

        # Mixed versions list (one public + one pending, or one public + one restricted) MUST NOT cache
        pub_v1 = _public_record("ds-mix", "1.0")
        pend_v2 = _public_record("ds-mix", "2.0", status="pending_curation")
        priv_v2 = _public_record("ds-mix", "2.0", acl=["urn:globus:auth:identity:alice"])
        assert read_cache.set_cached_versions(scope, "ds-mix", [pub_v1, pend_v2]) is False
        assert read_cache.set_cached_versions(scope, "ds-mix", [pub_v1, priv_v2]) is False
        assert read_cache.get_cached_versions(scope, "ds-mix") is None

        # public_versions cache: strips pending version when ALL versions are public,
        # and refuses to cache at all if ANY version (even pending) is restricted!
        assert read_cache.set_cached_public_versions(scope, "ds-mix-priv", [pub_v1, priv_v2]) is False
        assert read_cache.get_cached_public_versions(scope, "ds-mix-priv") is None
        pend_priv_v2 = _public_record(
            "ds-mix-pend-priv", "2.0", status="pending_curation", acl=["urn:globus:auth:identity:alice"]
        )
        assert (
            read_cache.set_cached_public_versions(scope, "ds-mix-pend-priv", [pub_v1, pend_priv_v2])
            is False
        )
        assert read_cache.set_cached_public_versions(scope, "ds-mix", [pub_v1, pend_v2]) is True
        cached_pub = read_cache.get_cached_public_versions(scope, "ds-mix")
        assert cached_pub is not None
        assert [r["version"] for r in cached_pub] == ["1.0"]
        assert all(r["status"] == "published" for r in cached_pub)
        read_cache.invalidate_source("ds-mix")
        assert read_cache.get_cached_public_versions(scope, "ds-mix") is None

        # Private preview MUST NOT cache
        assert (
            read_cache.set_cached_public_preview(
                "ds-priv", "1.0", "a.csv", "hash", {"rows": []}, is_public=False
            )
            is False
        )
        assert read_cache.get_cached_public_preview("ds-priv", "1.0", "a.csv", "hash") is None

        stats = read_cache.get_cache_stats()
        assert stats["submissions"]["size"] == 0
        assert stats["versions"]["size"] == 0
        assert stats["legacy"]["size"] == 0
        assert stats["artifacts"]["size"] == 0

    def test_defensive_cloning_prevents_cache_mutation(self):
        scope = ("test", "clone")
        rec = _public_record("ds-clone", "1.0")
        rec["extra"] = {"nested": [1, 2]}
        assert read_cache.set_cached_submission(scope, "ds-clone", "1.0", rec) is True

        # Mutate caller's input after write
        rec["extra"]["nested"].append(999)
        first = read_cache.get_cached_submission(scope, "ds-clone", "1.0")
        assert first["extra"]["nested"] == [1, 2]

        # Mutate returned copy
        first["extra"]["nested"].append(888)
        first["rejection_reason"] = "leaked"
        second = read_cache.get_cached_submission(scope, "ds-clone", "1.0")
        assert second["extra"]["nested"] == [1, 2]
        assert "rejection_reason" not in second


class TestInvalidationAndTTL:
    def test_invalidate_source_evicts_all_tiers_and_marks_recent_mutation(self):
        scope = ("test", "inv")
        rec = _public_record("ds-inv", "1.0", legacy_source_id="ds_inv_v1")
        fp = read_cache.record_fingerprint(rec)

        assert read_cache.set_cached_submission(scope, "ds-inv", "1.0", rec) is True
        assert read_cache.set_cached_versions(scope, "ds-inv", [rec]) is True
        assert read_cache.set_cached_legacy(scope, "ds_inv_v1", rec) is True
        assert read_cache.set_cached_artifact("card", rec, fp, {"title": "Public"}) is True
        assert (
            read_cache.set_cached_public_preview(
                "ds-inv", "1.0", "f.csv", "h1", {"ok": True}, is_public=True
            )
            is True
        )
        assert read_cache.was_recently_mutated("ds-inv") is False

        read_cache.invalidate_source("ds-inv")

        assert read_cache.get_cached_submission(scope, "ds-inv", "1.0") is None
        assert read_cache.get_cached_versions(scope, "ds-inv") is None
        assert read_cache.get_cached_legacy(scope, "ds_inv_v1") is None
        assert read_cache.get_cached_artifact("card", "ds-inv", "1.0", fp) is None
        assert read_cache.get_cached_public_preview("ds-inv", "1.0", "f.csv", "h1") is None
        assert read_cache.was_recently_mutated("ds-inv") is True

    def test_bounded_lru_eviction_and_ttl_expiration(self, monkeypatch):
        now = [1000.0]
        monkeypatch.setattr(read_cache.time, "monotonic", lambda: now[0])

        cache = read_cache._BoundedTTLCache(maxsize=2, default_ttl=10.0, name="unit")
        cache.set("a", {"v": 1})
        cache.set("b", {"v": 2})
        # Touch 'a' so 'b' becomes least-recently-used
        assert cache.get("a")[0] is True
        cache.set("c", {"v": 3})

        assert cache.get("b")[0] is False
        assert cache.get("a")[0] is True
        assert cache.get("c")[0] is True
        assert cache.stats()["size"] == 2
        assert cache.stats()["evictions"] == 1

        # Advance past TTL -> entries expire
        now[0] += 11.0
        assert cache.get("a")[0] is False
        assert cache.get("c")[0] is False
        assert cache.stats()["expirations"] == 2
        assert cache.stats()["size"] == 0

    def test_separate_immutable_vs_mutable_ttls_and_zero_disables(self, monkeypatch):
        now = [2000.0]
        monkeypatch.setattr(read_cache.time, "monotonic", lambda: now[0])
        monkeypatch.setenv("READ_CACHE_IMMUTABLE_TTL_SECONDS", "300")
        monkeypatch.setenv("READ_CACHE_TTL_SECONDS", "60")

        scope = ("test", "ttl")
        rec = _public_record("ds-ttl", "1.0")
        read_cache.set_cached_submission(scope, "ds-ttl", "1.0", rec)
        read_cache.set_cached_versions(scope, "ds-ttl", [rec])

        # After 90s: versions list (60s TTL) expired, pinned version (300s TTL) still warm
        now[0] += 90.0
        assert read_cache.get_cached_versions(scope, "ds-ttl") is None
        assert read_cache.get_cached_submission(scope, "ds-ttl", "1.0") is not None

        # After 301s total: pinned version also expired
        now[0] += 220.0
        assert read_cache.get_cached_submission(scope, "ds-ttl", "1.0") is None

        # TTL=0 disables caching cleanly
        monkeypatch.setenv("READ_CACHE_IMMUTABLE_TTL_SECONDS", "0")
        assert read_cache.set_cached_submission(scope, "ds-ttl", "1.0", rec) is False
        assert read_cache.get_cached_submission(scope, "ds-ttl", "1.0") is None


class TestFingerprintAndEtag:
    def test_fingerprint_ignores_counters_but_detects_metadata_and_status_changes(self):
        base = _public_record("ds-etag", "1.0", view_count=0)
        viewed = _public_record("ds-etag", "1.0", view_count=500)
        assert read_cache.record_fingerprint(base) == read_cache.record_fingerprint(viewed)
        assert read_cache.compute_record_etag(base, variant="card") == read_cache.compute_record_etag(
            viewed, variant="card"
        )

        edited = _public_record("ds-etag", "1.0", title="Updated Title")
        assert read_cache.record_fingerprint(base) != read_cache.record_fingerprint(edited)
        assert read_cache.compute_record_etag(base, variant="card") != read_cache.compute_record_etag(
            edited, variant="card"
        )
        assert read_cache.compute_record_etag(base, variant="card") != read_cache.compute_record_etag(
            base, variant="agent"
        )


class TestCoalescedViewBuffer:
    def test_thousand_views_coalesce_to_five_writes_and_exact_total(self, monkeypatch):
        monkeypatch.setenv("VIEW_COUNT_FLUSH_THRESHOLD", "200")
        monkeypatch.setenv("VIEW_COUNT_FLUSH_INTERVAL_SECONDS", "300")

        writes = []

        class _FakeStore:
            def _cache_scope(self):
                return ("fake", "views")

            def _apply_counter_delta(self, source_id, version, counter, delta):
                writes.append((source_id, version, counter, delta))

        store = _FakeStore()
        scope = store._cache_scope()
        rec = _public_record("ds-hot", "1.0", view_count=0)
        read_cache.set_cached_submission(scope, "ds-hot", "1.0", rec)
        read_cache.set_cached_versions(scope, "ds-hot", [rec])

        for _ in range(1000):
            read_cache.record_buffered_view(store, scope, "ds-hot", "1.0", delta=1)

        assert len(writes) == 5
        assert sum(w[3] for w in writes) == 1000
        assert read_cache.get_pending_views(scope, "ds-hot", "1.0") == 0
        # Cached base records were bumped in-place to stay accurate after flush
        assert read_cache.get_cached_submission(scope, "ds-hot", "1.0")["view_count"] == 1000
        assert read_cache.get_cached_versions(scope, "ds-hot")[0]["view_count"] == 1000

        # Add 37 more views (buffered, 0 DB writes yet), then flush deterministically
        for _ in range(37):
            read_cache.record_buffered_view(store, scope, "ds-hot", "1.0", delta=1)
        assert len(writes) == 5
        assert read_cache.get_pending_views(scope, "ds-hot", "1.0") == 37

        summary = read_cache.flush_pending_views(store)
        assert summary == {"flushed_entries": 1, "flushed_views": 37, "errors": 0}
        assert len(writes) == 6
        assert sum(w[3] for w in writes) == 1037
        assert read_cache.get_cached_submission(scope, "ds-hot", "1.0")["view_count"] == 1037

    def test_buffer_capacity_and_interval_trigger_bounded_flushes(self, monkeypatch):
        now = [5000.0]
        monkeypatch.setattr(read_cache.time, "monotonic", lambda: now[0])
        monkeypatch.setenv("VIEW_COUNT_FLUSH_THRESHOLD", "1000")
        monkeypatch.setenv("VIEW_COUNT_FLUSH_INTERVAL_SECONDS", "30")
        monkeypatch.setenv("VIEW_COUNT_BUFFER_MAX_ENTRIES", "4")

        writes = []

        class _FakeStore:
            def _cache_scope(self):
                return ("fake", "cap")

            def _apply_counter_delta(self, source_id, version, counter, delta):
                writes.append((source_id, version, delta))

        store = _FakeStore()
        scope = store._cache_scope()

        # Insert 5 distinct datasets when max_entries=4 -> forces bounded flush
        for i in range(5):
            read_cache.record_buffered_view(store, scope, f"ds-{i}", "1.0", delta=1)
        assert len(writes) >= 1
        assert read_cache.get_cache_stats()["view_buffer"]["pending_keys"] <= 4

        # Advance time past flush interval -> next view on ds-4 flushes it
        now[0] += 35.0
        before = len(writes)
        read_cache.record_buffered_view(store, scope, "ds-4", "1.0", delta=1)
        assert len(writes) == before + 1
        assert writes[-1] == ("ds-4", "1.0", 2)

        # Flush remainder and confirm zero counts lost
        read_cache.flush_pending_views(store)
        assert sum(w[2] for w in writes) == 6
