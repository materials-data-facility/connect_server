"""Database, search, card, citation, and preview performance & budget tests.

Verifies:
- DynamoDB read/write query-count budgets on warm read paths
- Adaptive ConsistentRead (eventually consistent on steady-state public reads,
  strongly consistent immediately after mutations)
- Strict public-only cache isolation & immediate write-time invalidation across
  every store mutation method
- Coalesced view-count accuracy and write amplification reduction
- Zero wasted streams scans on anonymous /search
- Projected scans omitting heavy embedding/profile blobs
- Public-only caching for Globus Search, fallback search, cards, citations, and profiles
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Dict, List

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from v2 import citation, dataset_card, preview, read_cache, search, search_client
from v2.store import DynamoSubmissionStore, SqliteSubmissionStore, get_store, reset_store


class _RecordingDynamoTable:
    """In-memory DynamoDB table double recording every operation and kwarg."""

    def __init__(self, name: str = "test-submissions"):
        self.name = name
        self.items: Dict[tuple, Dict[str, Any]] = {}
        self.calls: List[tuple] = []

    def _counts(self) -> Dict[str, int]:
        out: Dict[str, int] = {}
        for op, _ in self.calls:
            out[op] = out.get(op, 0) + 1
        return out

    def get_item(self, **kwargs):
        self.calls.append(("get_item", kwargs))
        key = kwargs["Key"]
        item = self.items.get((key["source_id"], key["version"]))
        return {"Item": dict(item)} if item is not None else {}

    def query(self, **kwargs):
        self.calls.append(("query", kwargs))
        index = kwargs.get("IndexName")
        # Extract target value from boto3 Key condition object
        cond = kwargs["KeyConditionExpression"]
        target = cond._values[1]
        if index:
            matched = [dict(v) for v in self.items.values() if v.get("legacy_source_id") == target]
            limit = kwargs.get("Limit")
            return {"Items": matched[:limit] if limit else matched}
        matched = [dict(v) for (sid, _), v in self.items.items() if sid == target]
        return {"Items": matched}

    def scan(self, **kwargs):
        self.calls.append(("scan", kwargs))
        items = [dict(v) for v in self.items.values()]
        # Apply simple FilterExpression for status == 'published' when present
        filt = kwargs.get("FilterExpression")
        if filt is not None and hasattr(filt, "_values") and len(filt._values) == 2:
            attr_name = getattr(filt._values[0], "name", None)
            expected = filt._values[1]
            if attr_name:
                items = [it for it in items if it.get(attr_name) == expected]
        # Apply ProjectionExpression if provided
        proj = kwargs.get("ProjectionExpression")
        names = kwargs.get("ExpressionAttributeNames") or {}
        if proj:
            projected_fields = [names.get(tok.strip(), tok.strip()) for tok in proj.split(",")]
            items = [
                {k: v for k, v in it.items() if k in projected_fields}
                for it in items
            ]
        limit = kwargs.get("Limit")
        return {"Items": items[:limit] if limit else items}

    def put_item(self, **kwargs):
        self.calls.append(("put_item", kwargs))
        item = dict(kwargs["Item"])
        self.items[(item["source_id"], item["version"])] = item
        return {}

    def update_item(self, **kwargs):
        self.calls.append(("update_item", kwargs))
        key = (kwargs["Key"]["source_id"], kwargs["Key"]["version"])
        item = self.items.setdefault(key, {"source_id": key[0], "version": key[1]})
        expr = kwargs.get("UpdateExpression", "")
        names = kwargs.get("ExpressionAttributeNames") or {}
        values = kwargs.get("ExpressionAttributeValues") or {}
        if expr.startswith("ADD "):
            parts = expr[4:].strip().split()
            field = names.get(parts[0], parts[0])
            delta = values[parts[1]]
            item[field] = int(item.get(field) or 0) + int(delta)
        elif expr.startswith("SET "):
            set_part = expr[4:].split(" REMOVE ")[0]
            for assign in set_part.split(","):
                lhs, rhs = [p.strip() for p in assign.split("=", 1)]
                field = names.get(lhs, lhs)
                item[field] = values[rhs]
            if " REMOVE " in expr:
                for rem in expr.split(" REMOVE ", 1)[1].split(","):
                    item.pop(rem.strip(), None)
        return {}


@pytest.fixture()
def dynamo_store(monkeypatch):
    read_cache.clear_all()
    read_cache.reset_cache_stats()
    reset_store()
    table = _RecordingDynamoTable()

    class _FakeResource:
        def Table(self, name):
            table.name = name
            return table

    import boto3

    monkeypatch.setattr(boto3, "resource", lambda *a, **kw: _FakeResource())
    monkeypatch.setenv("STORE_BACKEND", "dynamo")
    store = DynamoSubmissionStore()
    yield store, table
    read_cache.clear_all()
    reset_store()


def _make_record(
    source_id: str,
    version: str = "1.0",
    *,
    status: str = "published",
    acl=None,
    title: str = "Test Dataset",
    legacy_source_id: str | None = None,
    profile: dict | None = None,
    embedding: list | None = None,
):
    rec: Dict[str, Any] = {
        "source_id": source_id,
        "version": version,
        "status": status,
        "organization": "MDF Open",
        "created_at": "2026-01-01T00:00:00Z",
        "published_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:00:00Z",
        "view_count": 0,
        "dataset_mdata": json.dumps({
            "title": title,
            "authors": [{"name": "Blaiszik, Ben"}],
            "keywords": ["DFT", "perovskite"],
            "description": "Materials benchmark dataset.",
            "data_sources": ["https://example.com/data.csv"],
        }),
    }
    if acl is not None:
        rec["acl"] = acl
    if legacy_source_id is not None:
        rec["legacy_source_id"] = legacy_source_id
    if profile is not None:
        rec["dataset_profile"] = json.dumps(profile)
    if embedding is not None:
        rec["title_description_embedding"] = json.dumps(embedding)
    return rec


class TestDynamoReadCacheAndBudgets:
    def test_warm_public_reads_hit_cache_with_zero_extra_db_calls(self, dynamo_store):
        store, table = dynamo_store
        # Seed directly into table (simulating pre-existing cold table)
        rec = _make_record("ds-pub", "1.0", legacy_source_id="ds_pub_v1")
        table.items[("ds-pub", "1.0")] = rec

        # First list_versions -> 1 eventually-consistent query (not recently mutated)
        versions = store.list_versions("ds-pub")
        assert len(versions) == 1
        assert len(table.calls) == 1
        assert table.calls[0][0] == "query"
        assert table.calls[0][1]["ConsistentRead"] is False

        # 50 repeat list_versions + 50 pinned get_submission hits -> ZERO extra DB calls!
        for _ in range(50):
            assert len(store.list_versions("ds-pub")) == 1
            assert store.get_submission("ds-pub", "1.0")["source_id"] == "ds-pub"
        assert len(table.calls) == 1

        # Legacy lookup: 1 GSI query, then 20 warm hits -> ZERO extra DB calls
        assert store.get_by_legacy_source_id("ds_pub_v1")["source_id"] == "ds-pub"
        for _ in range(20):
            assert store.get_by_legacy_source_id("ds_pub_v1")["source_id"] == "ds-pub"
        assert len(table.calls) == 2

    def test_a_cached_alias_never_hides_the_dataset_that_holds_the_id(self, dynamo_store):
        store, table = dynamo_store
        table.items[("victim", "1.0")] = _make_record("victim", "1.0")
        table.items[("evil", "1.0")] = _make_record("evil", "1.0", legacy_source_id="victim")

        # The alias is cached first, then the real id is read cold.
        assert store.get_by_legacy_source_id("victim")["source_id"] == "evil"
        assert [v["source_id"] for v in store.list_versions("victim")] == ["victim"]
        assert store.get_latest_published("victim", public_only=True)["source_id"] == "victim"

    def test_public_only_versions_strips_pending_while_full_list_preserves_it(self, dynamo_store):
        store, table = dynamo_store
        table.items[("ds-upd", "1.0")] = _make_record("ds-upd", "1.0", status="published")
        table.items[("ds-upd", "2.0")] = _make_record("ds-upd", "2.0", status="pending_curation")

        # First public_only call queries DynamoDB once, strips pending v2.0 & caches v1.0
        pub_v = store.list_public_versions("ds-upd")
        assert [v["version"] for v in pub_v] == ["1.0"]
        assert len(table.calls) == 1

        # Subsequent anonymous public_only reads hit public_versions cache with ONLY v1.0 & 0 DB calls
        for _ in range(10):
            cached_pub = store.list_public_versions("ds-upd")
            assert [v["version"] for v in cached_pub] == ["1.0"]
        assert len(table.calls) == 1

        # Full list_versions (authenticated owner/curator) bypasses public_versions and sees v2.0
        full = store.list_versions("ds-upd")
        assert [v["version"] for v in full] == ["1.0", "2.0"]
        assert len(table.calls) == 2

    def test_private_and_unpublished_never_cached_in_dynamo_store(self, dynamo_store):
        store, table = dynamo_store
        table.items[("ds-priv", "1.0")] = _make_record(
            "ds-priv", "1.0", acl=["urn:globus:auth:identity:alice"]
        )
        table.items[("ds-pend", "1.0")] = _make_record(
            "ds-pend", "1.0", status="pending_curation"
        )

        for _ in range(3):
            assert store.get_submission("ds-priv", "1.0") is not None
            assert store.list_versions("ds-priv")
            assert store.get_submission("ds-pend", "1.0") is not None
        # Every single read hit DynamoDB directly (3 * 3 = 9 calls)
        assert len(table.calls) == 9

    def test_mutations_immediately_invalidate_and_use_consistent_read_after_write(
        self, dynamo_store
    ):
        store, table = dynamo_store
        table.items[("ds-mut", "1.0")] = _make_record("ds-mut", "1.0", legacy_source_id="old-mut")

        # Warm the cache
        assert store.get_submission("ds-mut", "1.0")["status"] == "published"
        assert store.list_versions("ds-mut")[0]["status"] == "published"
        assert store.get_by_legacy_source_id("old-mut")["status"] == "published"

        # Restrict ACL -> immediately evicts cache & next read uses ConsistentRead=True
        table.calls.clear()
        store.update_submission_acl(
            "ds-mut", "1.0", ["urn:globus:auth:identity:alice"], preserve_updated_at=True
        )
        # Preserve exact UpdateExpression contract
        update_call = [c for c in table.calls if c[0] == "update_item"][-1]
        assert update_call[1]["UpdateExpression"] == "SET acl = :acl"

        table.calls.clear()
        refreshed = store.get_submission("ds-mut", "1.0")
        assert refreshed["acl"] == ["urn:globus:auth:identity:alice"]
        assert table.calls[0][0] == "get_item"
        assert table.calls[0][1]["ConsistentRead"] is True

        # Withdraw -> immediately evicts cache
        store.update_status("ds-mut", "1.0", "withdrawn")
        assert store.get_submission("ds-mut", "1.0")["status"] == "withdrawn"

    def test_coalesced_view_counts_slash_update_item_writes(self, dynamo_store, monkeypatch):
        monkeypatch.setenv("VIEW_COUNT_FLUSH_THRESHOLD", "200")
        monkeypatch.setenv("VIEW_COUNT_FLUSH_INTERVAL_SECONDS", "300")
        store, table = dynamo_store
        table.items[("ds-pop", "1.0")] = _make_record("ds-pop", "1.0")

        # Warm the record
        assert store.get_submission("ds-pop", "1.0")["view_count"] == 0
        table.calls.clear()

        # 1,000 page views -> at most 5 DynamoDB update_item writes
        for _ in range(1000):
            store.increment_counter("ds-pop", "1.0", "view_count")
        update_calls = [c for c in table.calls if c[0] == "update_item"]
        assert len(update_calls) == 5
        assert table.items[("ds-pop", "1.0")]["view_count"] == 1000
        assert store.get_submission("ds-pop", "1.0")["view_count"] == 1000

        # 42 more views buffered -> live read overlays 1042 with 0 extra writes
        for _ in range(42):
            store.increment_counter("ds-pop", "1.0", "view_count")
        assert len([c for c in table.calls if c[0] == "update_item"]) == 5
        assert store.get_submission("ds-pop", "1.0")["view_count"] == 1042

        # Deterministic flush persists 1042 to DynamoDB
        store.flush_pending_views()
        assert table.items[("ds-pop", "1.0")]["view_count"] == 1042
        assert store.get_submission("ds-pop", "1.0")["view_count"] == 1042

    def test_projected_search_candidates_omit_embeddings_and_profiles(self, dynamo_store):
        store, table = dynamo_store
        table.items[("ds-1", "1.0")] = _make_record(
            "ds-1",
            "1.0",
            profile={"total_files": 5, "files": [{"filename": "a.csv"}]},
            embedding=[0.1] * 1536,
        )
        table.items[("ds-wd", "1.0")] = _make_record("ds-wd", "1.0", status="withdrawn")

        rows = store.list_public_search_candidates(limit=100)
        assert len(rows) == 1
        assert rows[0]["source_id"] == "ds-1"
        assert "title_description_embedding" not in rows[0]
        assert "dataset_profile" not in rows[0]
        scan_kwargs = table.calls[-1][1]
        assert "ProjectionExpression" in scan_kwargs
        assert "FilterExpression" in scan_kwargs


class TestSearchAndStreamsPerformance:
    def test_anonymous_search_streams_makes_zero_stream_store_scans(self, monkeypatch):
        class _FailStreamStore:
            def list_all(self, limit=2000):
                raise AssertionError("stream_store.list_all must not be called for anonymous callers")

        monkeypatch.setattr(search, "get_stream_store", lambda: _FailStreamStore())
        assert search.search_streams("perovskite", auth=None) == []

    def test_globus_search_caching_and_invalidation(self, monkeypatch):
        read_cache.clear_all()
        search_client.reset_search_client()
        monkeypatch.setenv("USE_MOCK_SEARCH", "true")

        client = search_client.get_search_client()
        client.ingest(_make_record("ds-s1", "1.0", title="Perovskite Bandgap"))

        calls = [0]
        orig = client.faceted_search

        def _counting(*args, **kwargs):
            calls[0] += 1
            return orig(*args, **kwargs)

        monkeypatch.setattr(client, "faceted_search", _counting)

        # 25 repeated browse/search queries -> 1 backend search call
        for _ in range(25):
            res = search.search_datasets("", limit=20, offset=0, sort="newest")
            assert res["total"] == 1
        assert calls[0] == 1

        # Ingesting a new entry invalidates search cache immediately
        client.ingest(_make_record("ds-s2", "1.0", title="Battery Cathode"))
        res2 = search.search_datasets("", limit=20, offset=0, sort="newest")
        assert res2["total"] == 2
        assert calls[0] == 2

        search_client.reset_search_client()

    def test_fallback_search_caches_projected_corpus_and_invalidates_on_write(
        self, dynamo_store, monkeypatch
    ):
        store, table = dynamo_store
        table.items[("ds-pub", "1.0")] = _make_record("ds-pub", "1.0", title="Perovskite Alloy")
        table.items[("ds-priv", "1.0")] = _make_record(
            "ds-priv", "1.0", title="Perovskite Secret", acl=["urn:globus:auth:identity:alice"]
        )

        class _DownSearch:
            def faceted_search(self, *args, **kwargs):
                return {"success": False, "error": "503 unavailable"}

        monkeypatch.setattr(search, "get_store", lambda: store)
        monkeypatch.setattr(search_client, "get_search_client", lambda: _DownSearch())

        table.calls.clear()
        for _ in range(20):
            res = search.search_datasets("Perovskite", limit=10, offset=0)
            assert [r["source_id"] for r in res["results"]] == ["ds-pub"]
        # 20 fallback searches -> ONLY 1 projected DynamoDB scan!
        assert len([c for c in table.calls if c[0] == "scan"]) == 1

        # Restricting ds-pub immediately invalidates fallback corpus cache
        store.update_submission_acl("ds-pub", "1.0", ["urn:globus:auth:identity:bob"])
        res_after = search.search_datasets("Perovskite", limit=10, offset=0)
        assert res_after["results"] == []

    def test_author_index_uses_projected_scan(self, dynamo_store, monkeypatch):
        store, table = dynamo_store
        table.items[("ds-a", "1.0")] = _make_record(
            "ds-a", "1.0", embedding=[0.1] * 1536
        )
        monkeypatch.setattr(search, "get_store", lambda: store)
        search.invalidate_author_index()
        table.calls.clear()

        idx = search.build_author_index()
        assert idx["counts"]["datasets"] == 1
        assert len(table.calls) == 1
        assert "ProjectionExpression" in table.calls[0][1]
        search.invalidate_author_index()


class TestArtifactCachingAndSqlitePooling:
    def test_card_citation_and_profile_cache_public_only(self, monkeypatch):
        read_cache.clear_all()
        pub = _make_record(
            "ds-art",
            "1.0",
            profile={"total_files": 2, "total_bytes": 100, "formats": {"csv": 2}, "files": []},
        )
        priv = _make_record(
            "ds-art-priv",
            "1.0",
            acl=["urn:globus:auth:identity:alice"],
            profile={"total_files": 1, "files": []},
        )

        parse_calls = [0]
        orig_parse = dataset_card.parse_metadata

        def _counting_parse(rec):
            parse_calls[0] += 1
            return orig_parse(rec)

        monkeypatch.setattr(dataset_card, "parse_metadata", _counting_parse)
        monkeypatch.setattr(citation, "parse_metadata", _counting_parse)

        # Public card: 1st call builds, next 10 hit cache (1 parse total)
        c1 = dataset_card.build_dataset_card(pub)
        for _ in range(10):
            assert dataset_card.build_dataset_card(pub) == c1
        assert parse_calls[0] == 1

        # Public agent card: 1 parse (reuses meta for APA)
        a1 = dataset_card.build_agent_card(pub)
        for _ in range(10):
            assert dataset_card.build_agent_card(pub) == a1
        assert parse_calls[0] == 2

        # Public citations bundle: 1 parse for all 4 formats, cached on repeat
        cit1 = citation.generate_all_citations(pub)
        for _ in range(10):
            assert citation.generate_all_citations(pub) == cit1
        assert parse_calls[0] == 3

        # Private card MUST NEVER cache (parses every time)
        for _ in range(3):
            dataset_card.build_dataset_card(priv)
        assert parse_calls[0] == 6

        # Public listing profile & preview caching
        loads = [0]

        def _loader():
            loads[0] += 1
            return {"total_files": 3, "files": []}

        assert preview.get_cached_listing_profile("ds-art", "1.0", _loader, is_public=True) is not None
        assert preview.get_cached_listing_profile("ds-art", "1.0", _loader, is_public=True) is not None
        assert loads[0] == 1

        # Private listing profile MUST bypass cache
        assert preview.get_cached_listing_profile("ds-art-priv", "1.0", _loader, is_public=False) is not None
        assert preview.get_cached_listing_profile("ds-art-priv", "1.0", _loader, is_public=False) is not None
        assert loads[0] == 3

        # Profile JSON parse helper
        p1 = preview.get_cached_profile(pub)
        p2 = preview.get_cached_profile(pub)
        assert p1 == p2 and p1 is not p2  # Defensive clone

        # Invalidating ds-art clears listing profile cache too
        read_cache.invalidate_source("ds-art")
        preview.get_cached_listing_profile("ds-art", "1.0", _loader, is_public=True)
        assert loads[0] == 4

    def test_sqlite_store_pooling_and_external_sql_change_detection(self, tmp_path, monkeypatch):
        read_cache.clear_all()
        reset_store()
        db1 = tmp_path / "one.db"
        db2 = tmp_path / "two.db"
        monkeypatch.setenv("STORE_BACKEND", "sqlite")
        monkeypatch.setenv("SQLITE_PATH", str(db1))

        s1 = get_store()
        s1_again = get_store()
        assert s1 is s1_again

        s1.put_submission(_make_record("ds-sql", "1.0"))
        assert s1.get_submission("ds-sql", "1.0")["search_synced_hash"] is None

        # Simulate out-of-band raw SQL update (like ingest_converted_datasets.py)
        with s1.conn:
            s1.conn.execute(
                "UPDATE submissions SET search_synced_hash = ? WHERE source_id = ?",
                ("abc123", "ds-sql"),
            )
        assert s1.get_submission("ds-sql", "1.0")["search_synced_hash"] == "abc123"

        # Switching SQLITE_PATH returns a distinct, isolated store
        monkeypatch.setenv("SQLITE_PATH", str(db2))
        s2 = get_store()
        assert isinstance(s2, SqliteSubmissionStore)
        assert s2 is not s1
        assert s2.get_submission("ds-sql", "1.0") is None
        reset_store()
