"""Deterministic 1,000-learner read-scale benchmark & anti-Goodhart oracle for MDF Connect v2.

Runs the real FastAPI app (`v2.app.app`), real middleware, real auth/visibility
checks, real `DynamoSubmissionStore` logic, and real card/citation/preview
builders against an exact in-memory DynamoDB protocol emulator and instrumented
Globus Search client.

Usage (from connect_server/aws):
    uv run --offline --no-project --python 3.13 \
      --with pytest --with fastapi --with mangum --with pydantic --with httpx \
      --with globus-sdk --with click --with requests \
      --with boto3==1.43.93 --with botocore==1.43.93 --with s3transfer==0.19.2 \
      env PYTHONPATH=. STORE_BACKEND=dynamo AUTH_MODE=dev LOCAL_DEV_AUTH=true \
      python v2/bench_read_scale.py

Optional flags:
    --json PATH     Write full machine-readable results JSON to PATH
    --seed INT      Deterministic RNG seed (default: 42)
    --datasets INT  Synthetic dataset count (default: 1000)
"""

from __future__ import annotations

import argparse
import collections
import copy
import json
import logging
import math
import os
import random
import statistics
import sys
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

# Ensure benchmark environment is deterministic & safe before importing app
os.environ.setdefault("STORE_BACKEND", "dynamo")
os.environ.setdefault("AUTH_MODE", "dev")
os.environ.setdefault("LOCAL_DEV_AUTH", "true")
os.environ.setdefault("USE_MOCK_SEARCH", "false")
os.environ.setdefault("USE_MOCK_DATACITE", "true")
# TestClient sends every simulated learner from a single loopback IP.
os.environ["RATE_LIMIT_IP_PER_MIN"] = "1000000"
os.environ["RATE_LIMIT_DEFAULT_PER_MIN"] = "1000000"
os.environ["RATE_LIMIT_SUBMIT_PER_MIN"] = "1000000"

# Silence per-request JSON access logs during benchmark so timings are clean
logging.disable(logging.INFO)

import boto3  # noqa: E402
from boto3.dynamodb.conditions import (  # noqa: E402
    And,
    Attr,
    ConditionBase,
    Equals,
    Key,
    Or,
)
from fastapi.testclient import TestClient  # noqa: E402

import v2.app as v2_app_mod  # noqa: E402
import v2.app.deps as v2_deps  # noqa: E402
import v2.search as v2_search  # noqa: E402
import v2.search_client as v2_search_client  # noqa: E402
import v2.store as v2_store  # noqa: E402
import v2.stream_store as v2_stream_store  # noqa: E402

# ---------------------------------------------------------------------------
# AWS us-east-1 On-Demand Pricing (transparent assumptions)
# ---------------------------------------------------------------------------
PRICE_DYNAMO_RRU_PER_M = 0.125       # $0.125 per 1M eventually-consistent RCUs
PRICE_DYNAMO_WRU_PER_M = 0.625       # $0.625 per 1M WCUs
PRICE_LAMBDA_REQ_PER_M = 0.20        # $0.20 per 1M Lambda invocations
PRICE_LAMBDA_GB_SEC = 0.0000166667   # $0.0000166667 per GB-second (x86)
PRICE_APIGW_HTTP_PER_M = 1.00        # $1.00 per 1M API Gateway HTTP API requests
LAMBDA_MEMORY_GB = 0.5               # 512 MB Lambda
API_CALLS_PER_PAGE_VIEW = 6.0        # Typical detail page load fan-out
REALISTIC_CDN_HIT_EFFICIENCY = 0.85  # Zipfian hit rate on public cacheable responses


def _item_bytes(item: Optional[Dict[str, Any]]) -> int:
    """Approximate DynamoDB item byte size using compact UTF-8 JSON."""
    if not item:
        return 0
    return len(json.dumps(item, separators=(",", ":"), default=str).encode("utf-8"))


def _read_units(total_bytes: int, consistent: bool) -> float:
    """Official DynamoDB RCU rounding: ceil(bytes / 4096) * (1.0 SC | 0.5 EC)."""
    units_4kb = max(1, math.ceil(max(total_bytes, 1) / 4096))
    return float(units_4kb) * (1.0 if consistent else 0.5)


def _write_units(old_bytes: int, new_bytes: int) -> float:
    """Official DynamoDB WCU rounding: ceil(max(old, new) / 1024)."""
    return float(max(1, math.ceil(max(old_bytes, new_bytes, 1) / 1024)))


def _percentile(values: List[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    k = (len(ordered) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return ordered[int(k)]
    return ordered[f] * (c - k) + ordered[c] * (k - f)


def _apply_projection(
    item: Dict[str, Any],
    projection: Optional[str],
    attr_names: Optional[Dict[str, str]],
) -> Dict[str, Any]:
    """Apply a DynamoDB ProjectionExpression (supports top-level + nested paths)."""
    if not projection:
        return copy.deepcopy(item)
    names = attr_names or {}
    out: Dict[str, Any] = {}
    for raw_expr in projection.split(","):
        parts = [names.get(p.strip(), p.strip()) for p in raw_expr.strip().split(".")]
        src: Any = item
        found = True
        for part in parts:
            if isinstance(src, dict) and part in src:
                src = src[part]
            else:
                found = False
                break
        if not found:
            continue
        dst = out
        for part in parts[:-1]:
            if part not in dst or not isinstance(dst[part], dict):
                dst[part] = {}
            dst = dst[part]
        dst[parts[-1]] = copy.deepcopy(src)
    return out


def _eval_condition(cond: Optional[ConditionBase], item: Dict[str, Any]) -> bool:
    """Evaluate boto3 Key/Attr condition expressions against an item dict."""
    if cond is None:
        return True
    expr = cond.get_expression()
    op = expr["operator"]
    vals = expr["values"]
    if op == "AND":
        return all(_eval_condition(v, item) for v in vals)
    if op == "OR":
        return any(_eval_condition(v, item) for v in vals)
    if op == "=":
        target = vals[0].name if hasattr(vals[0], "name") else vals[0]
        return item.get(target) == vals[1]
    if op == "begins_with":
        target = vals[0].name if hasattr(vals[0], "name") else vals[0]
        val = item.get(target)
        return isinstance(val, str) and val.startswith(vals[1])
    if op == "attribute_exists":
        target = vals[0].name if hasattr(vals[0], "name") else vals[0]
        return target in item
    if op == "attribute_not_exists":
        target = vals[0].name if hasattr(vals[0], "name") else vals[0]
        return target not in item
    raise NotImplementedError(f"Unsupported Dynamo condition operator: {op!r}")


# ---------------------------------------------------------------------------
# Metrics Collector
# ---------------------------------------------------------------------------

@dataclass
class BenchMetrics:
    get_item_calls: int = 0
    query_calls: int = 0
    scan_calls: int = 0
    put_item_calls: int = 0
    update_item_calls: int = 0
    delete_item_calls: int = 0
    batch_get_calls: int = 0
    counter_update_calls: int = 0
    consistent_reads: int = 0
    evaluated_items: int = 0
    evaluated_bytes: int = 0
    returned_bytes: int = 0
    rcu_consumed: float = 0.0
    wcu_consumed: float = 0.0
    globus_search_calls: int = 0
    s3_calls: int = 0
    endpoint_latencies_ms: Dict[str, List[float]] = field(
        default_factory=lambda: collections.defaultdict(list)
    )
    status_counts: Dict[int, int] = field(default_factory=lambda: collections.defaultdict(int))
    public_responses_total: int = 0
    public_responses_cacheable: int = 0
    public_responses_with_etag: int = 0
    public_responses_with_vary: int = 0
    private_or_auth_responses_total: int = 0
    private_or_auth_leak_count: int = 0
    fallback_scan_rcu: float = 0.0
    fallback_scan_calls: int = 0

    def reset_counters(self) -> None:
        self.get_item_calls = 0
        self.query_calls = 0
        self.scan_calls = 0
        self.put_item_calls = 0
        self.update_item_calls = 0
        self.delete_item_calls = 0
        self.batch_get_calls = 0
        self.counter_update_calls = 0
        self.consistent_reads = 0
        self.evaluated_items = 0
        self.evaluated_bytes = 0
        self.returned_bytes = 0
        self.rcu_consumed = 0.0
        self.wcu_consumed = 0.0
        self.globus_search_calls = 0
        self.s3_calls = 0
        self.endpoint_latencies_ms.clear()
        self.status_counts.clear()
        self.public_responses_total = 0
        self.public_responses_cacheable = 0
        self.public_responses_with_etag = 0
        self.public_responses_with_vary = 0
        self.private_or_auth_responses_total = 0
        self.private_or_auth_leak_count = 0

    def snapshot(self) -> Dict[str, Any]:
        return {
            "get_item_calls": self.get_item_calls,
            "query_calls": self.query_calls,
            "scan_calls": self.scan_calls,
            "put_item_calls": self.put_item_calls,
            "update_item_calls": self.update_item_calls,
            "delete_item_calls": self.delete_item_calls,
            "batch_get_calls": self.batch_get_calls,
            "counter_update_calls": self.counter_update_calls,
            "consistent_reads": self.consistent_reads,
            "evaluated_items": self.evaluated_items,
            "evaluated_bytes": self.evaluated_bytes,
            "returned_bytes": self.returned_bytes,
            "rcu_consumed": round(self.rcu_consumed, 2),
            "wcu_consumed": round(self.wcu_consumed, 2),
            "globus_search_calls": self.globus_search_calls,
            "s3_calls": self.s3_calls,
        }


# ---------------------------------------------------------------------------
# Exact In-Memory DynamoDB Table Emulator
# ---------------------------------------------------------------------------

class InstrumentedDynamoTable:
    """Faithful in-memory DynamoDB table matching `submissions` + GSIs."""

    def __init__(self, name: str, metrics: BenchMetrics):
        self.name = name
        self.metrics = metrics
        self._items: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self._by_pk: Dict[str, List[Tuple[str, str]]] = collections.defaultdict(list)
        self._by_legacy: Dict[str, List[Tuple[str, str]]] = collections.defaultdict(list)
        self._by_user: Dict[str, List[Tuple[str, str]]] = collections.defaultdict(list)
        self._by_org: Dict[str, List[Tuple[str, str]]] = collections.defaultdict(list)
        self._by_curation: Dict[str, List[Tuple[str, str]]] = collections.defaultdict(list)
        self._size_cache: Dict[Tuple[str, str], int] = {}

    def _index_key(self, key: Tuple[str, str], item: Dict[str, Any]) -> None:
        self._unindex_key(key)
        self._items[key] = copy.deepcopy(item)
        self._size_cache[key] = _item_bytes(item)
        self._by_pk[key[0]].append(key)
        if item.get("legacy_source_id"):
            self._by_legacy[item["legacy_source_id"]].append(key)
        if item.get("user_id"):
            self._by_user[item["user_id"]].append(key)
        if item.get("organization"):
            self._by_org[item["organization"]].append(key)
        if item.get("curation_queue"):
            self._by_curation[item["curation_queue"]].append(key)

    def _unindex_key(self, key: Tuple[str, str]) -> None:
        old = self._items.pop(key, None)
        self._size_cache.pop(key, None)
        if old is None:
            return
        pk_list = self._by_pk.get(key[0])
        if pk_list and key in pk_list:
            pk_list.remove(key)
        for idx, attr in (
            (self._by_legacy, "legacy_source_id"),
            (self._by_user, "user_id"),
            (self._by_org, "organization"),
            (self._by_curation, "curation_queue"),
        ):
            val = old.get(attr)
            if val and key in idx.get(val, []):
                idx[val].remove(key)

    def seed_direct(self, item: Dict[str, Any]) -> None:
        """Seed table without charging benchmark metrics."""
        key = (item["source_id"], item["version"])
        self._index_key(key, item)

    def get_item(
        self,
        Key: Dict[str, str],
        ConsistentRead: bool = False,
        ProjectionExpression: Optional[str] = None,
        ExpressionAttributeNames: Optional[Dict[str, str]] = None,
        **_: Any,
    ) -> Dict[str, Any]:
        self.metrics.get_item_calls += 1
        if ConsistentRead:
            self.metrics.consistent_reads += 1
        k = (Key["source_id"], Key["version"])
        item = self._items.get(k)
        b = self._size_cache.get(k, 0)
        self.metrics.evaluated_items += 1 if item is not None else 0
        self.metrics.evaluated_bytes += b
        self.metrics.rcu_consumed += _read_units(b, consistent=ConsistentRead)
        if item is None:
            return {}
        projected = _apply_projection(item, ProjectionExpression, ExpressionAttributeNames)
        self.metrics.returned_bytes += _item_bytes(projected)
        return {"Item": projected}

    def query(
        self,
        KeyConditionExpression: ConditionBase,
        IndexName: Optional[str] = None,
        ConsistentRead: bool = False,
        Limit: Optional[int] = None,
        ScanIndexForward: bool = True,
        ExclusiveStartKey: Optional[Dict[str, Any]] = None,
        ProjectionExpression: Optional[str] = None,
        ExpressionAttributeNames: Optional[Dict[str, str]] = None,
        **_: Any,
    ) -> Dict[str, Any]:
        self.metrics.query_calls += 1
        if ConsistentRead and IndexName is None:
            self.metrics.consistent_reads += 1
        effective_consistent = bool(ConsistentRead and IndexName is None)

        expr = KeyConditionExpression.get_expression()
        candidates: List[Tuple[str, str]]
        if expr["operator"] == "=" and expr["values"]:
            attr_name = expr["values"][0].name
            val = expr["values"][1]
            if IndexName is None and attr_name == "source_id":
                candidates = list(self._by_pk.get(val, []))
            elif IndexName and "legacy" in IndexName and attr_name == "legacy_source_id":
                candidates = list(self._by_legacy.get(val, []))
            elif IndexName and "user" in IndexName and attr_name == "user_id":
                candidates = list(self._by_user.get(val, []))
            elif IndexName and "org" in IndexName and attr_name == "organization":
                candidates = list(self._by_org.get(val, []))
            elif IndexName and "curation" in IndexName and attr_name == "curation_queue":
                candidates = list(self._by_curation.get(val, []))
            else:
                candidates = [
                    k for k, it in self._items.items() if _eval_condition(KeyConditionExpression, it)
                ]
        else:
            candidates = [
                k for k, it in self._items.items() if _eval_condition(KeyConditionExpression, it)
            ]

        candidates.sort(reverse=not ScanIndexForward)

        start_idx = 0
        if ExclusiveStartKey:
            sk = (ExclusiveStartKey.get("source_id"), ExclusiveStartKey.get("version"))
            if sk in candidates:
                start_idx = candidates.index(sk) + 1

        page_keys = candidates[start_idx:]
        last_key = None
        if Limit is not None and len(page_keys) > Limit:
            page_keys = page_keys[:Limit]
            lk = page_keys[-1]
            last_key = {"source_id": lk[0], "version": lk[1]}

        eval_bytes = 0
        returned: List[Dict[str, Any]] = []
        is_keys_only = bool(IndexName and "curation" in IndexName)
        for k in page_keys:
            it = self._items[k]
            eval_bytes += self._size_cache[k]
            if is_keys_only:
                proj = {"source_id": it["source_id"], "version": it["version"]}
            else:
                proj = _apply_projection(it, ProjectionExpression, ExpressionAttributeNames)
            returned.append(proj)

        self.metrics.evaluated_items += len(page_keys)
        self.metrics.evaluated_bytes += eval_bytes
        self.metrics.rcu_consumed += _read_units(eval_bytes, consistent=effective_consistent)
        self.metrics.returned_bytes += sum(_item_bytes(r) for r in returned)

        resp: Dict[str, Any] = {"Items": returned}
        if last_key is not None:
            resp["LastEvaluatedKey"] = last_key
        return resp

    def scan(
        self,
        FilterExpression: Optional[ConditionBase] = None,
        Limit: Optional[int] = None,
        ExclusiveStartKey: Optional[Dict[str, Any]] = None,
        ProjectionExpression: Optional[str] = None,
        ExpressionAttributeNames: Optional[Dict[str, str]] = None,
        ConsistentRead: bool = False,
        **_: Any,
    ) -> Dict[str, Any]:
        self.metrics.scan_calls += 1
        if ConsistentRead:
            self.metrics.consistent_reads += 1
        all_keys = sorted(self._items.keys())
        start_idx = 0
        if ExclusiveStartKey:
            sk = (ExclusiveStartKey.get("source_id"), ExclusiveStartKey.get("version"))
            if sk in all_keys:
                start_idx = all_keys.index(sk) + 1

        page_keys = all_keys[start_idx:]
        last_key = None
        if Limit is not None and len(page_keys) > Limit:
            page_keys = page_keys[:Limit]
            lk = page_keys[-1]
            last_key = {"source_id": lk[0], "version": lk[1]}

        eval_bytes = 0
        returned: List[Dict[str, Any]] = []
        for k in page_keys:
            it = self._items[k]
            eval_bytes += self._size_cache[k]
            if _eval_condition(FilterExpression, it):
                returned.append(
                    _apply_projection(it, ProjectionExpression, ExpressionAttributeNames)
                )

        self.metrics.evaluated_items += len(page_keys)
        self.metrics.evaluated_bytes += eval_bytes
        self.metrics.rcu_consumed += _read_units(eval_bytes, consistent=ConsistentRead)
        self.metrics.returned_bytes += sum(_item_bytes(r) for r in returned)

        resp: Dict[str, Any] = {"Items": returned}
        if last_key is not None:
            resp["LastEvaluatedKey"] = last_key
        return resp

    def put_item(
        self,
        Item: Dict[str, Any],
        ConditionExpression: Optional[str] = None,
        **_: Any,
    ) -> Dict[str, Any]:
        self.metrics.put_item_calls += 1
        k = (Item["source_id"], Item["version"])
        old_bytes = self._size_cache.get(k, 0)
        if ConditionExpression and "attribute_not_exists" in ConditionExpression and k in self._items:
            exc = Exception("ConditionalCheckFailedException")
            exc.response = {"Error": {"Code": "ConditionalCheckFailedException"}}  # type: ignore[attr-defined]
            raise exc
        self._index_key(k, Item)
        self.metrics.wcu_consumed += _write_units(old_bytes, self._size_cache[k])
        return {}

    def update_item(
        self,
        Key: Dict[str, str],
        UpdateExpression: str,
        ConditionExpression: Optional[str] = None,
        ExpressionAttributeNames: Optional[Dict[str, str]] = None,
        ExpressionAttributeValues: Optional[Dict[str, Any]] = None,
        **_: Any,
    ) -> Dict[str, Any]:
        self.metrics.update_item_calls += 1
        k = (Key["source_id"], Key["version"])
        existing = self._items.get(k)
        if ConditionExpression and "attribute_exists" in ConditionExpression and existing is None:
            exc = Exception("ConditionalCheckFailedException")
            exc.response = {"Error": {"Code": "ConditionalCheckFailedException"}}  # type: ignore[attr-defined]
            raise exc
        old_bytes = self._size_cache.get(k, 0)
        item = copy.deepcopy(existing) if existing is not None else {"source_id": k[0], "version": k[1]}
        names = ExpressionAttributeNames or {}
        vals = ExpressionAttributeValues or {}

        # Minimal faithful parser for SET / REMOVE / ADD clauses used in store.py
        upper = UpdateExpression
        if "ADD " in upper:
            self.metrics.counter_update_calls += 1
        sections: Dict[str, str] = {}
        tokens = []
        for kw in ("SET ", "REMOVE ", "ADD "):
            idx = upper.find(kw)
            if idx != -1:
                tokens.append((idx, kw.strip()))
        tokens.sort()
        for i, (pos, kw) in enumerate(tokens):
            end = tokens[i + 1][0] if i + 1 < len(tokens) else len(upper)
            sections[kw] = upper[pos + len(kw) + 1:end].strip()

        if "SET" in sections:
            for assignment in sections["SET"].split(","):
                assignment = assignment.strip()
                if not assignment or "=" not in assignment:
                    continue
                lhs, rhs = assignment.split("=", 1)
                attr = names.get(lhs.strip(), lhs.strip())
                val_key = rhs.strip()
                item[attr] = copy.deepcopy(vals[val_key]) if val_key in vals else val_key
        if "REMOVE" in sections:
            for raw_attr in sections["REMOVE"].split(","):
                attr = names.get(raw_attr.strip(), raw_attr.strip())
                item.pop(attr, None)
        if "ADD" in sections:
            for clause in sections["ADD"].split(","):
                parts = clause.strip().split()
                if len(parts) == 2:
                    attr = names.get(parts[0], parts[0])
                    delta = vals.get(parts[1], 0)
                    item[attr] = int(item.get(attr) or 0) + int(delta)

        self._index_key(k, item)
        self.metrics.wcu_consumed += _write_units(old_bytes, self._size_cache[k])
        return {}

    def delete_item(self, Key: Dict[str, str], **_: Any) -> Dict[str, Any]:
        self.metrics.delete_item_calls += 1
        k = (Key["source_id"], Key["version"])
        old_bytes = self._size_cache.get(k, 0)
        self._unindex_key(k)
        self.metrics.wcu_consumed += _write_units(old_bytes, 0)
        return {}


class InstrumentedDynamoResource:
    def __init__(self, table: InstrumentedDynamoTable, metrics: BenchMetrics):
        self._table = table
        self._metrics = metrics

    def Table(self, name: str) -> InstrumentedDynamoTable:
        return self._table

    def batch_get_item(self, RequestItems: Dict[str, Any]) -> Dict[str, Any]:
        self._metrics.batch_get_calls += 1
        responses: Dict[str, List[Dict[str, Any]]] = {}
        for tname, spec in RequestItems.items():
            consistent = bool(spec.get("ConsistentRead", False))
            out = []
            for key in spec.get("Keys", []):
                r = self._table.get_item(Key=key, ConsistentRead=consistent)
                if "Item" in r:
                    out.append(r["Item"])
            responses[tname] = out
        return {"Responses": responses, "UnprocessedKeys": {}}


# ---------------------------------------------------------------------------
# Instrumented Globus Search Client (realistic public index)
# ---------------------------------------------------------------------------

class InstrumentedSearchClient:
    """In-memory Globus Search stand-in counting every external query call."""

    def __init__(self, metrics: BenchMetrics):
        self.metrics = metrics
        self._entries: List[Dict[str, Any]] = []
        self._facets: Dict[str, List[Dict[str, Any]]] = {}
        self.force_down = False

    def build_from_records(self, records: List[Dict[str, Any]]) -> None:
        newest: Dict[str, Dict[str, Any]] = {}
        for r in records:
            if r.get("status") != "published":
                continue
            acl = r.get("acl") or ["public"]
            if "public" not in acl:
                continue
            sid = r["source_id"]
            if sid not in newest or float(r["version"]) > float(newest[sid]["version"]):
                newest[sid] = r
        self._entries = []
        domain_counts: Dict[str, int] = collections.Counter()
        org_counts: Dict[str, int] = collections.Counter()
        year_counts: Dict[str, int] = collections.Counter()
        for r in sorted(newest.values(), key=lambda x: x.get("published_at") or "", reverse=True):
            md = r["dataset_mdata"]
            self._entries.append({
                "type": "dataset",
                "source_id": r["source_id"],
                "version": r["version"],
                "title": md["title"],
                "authors": [a["name"] for a in md.get("authors", [])],
                "keywords": md.get("keywords", []),
                "description": (md.get("description") or "")[:300],
                "publication_year": md.get("publication_year"),
                "organization": r.get("organization"),
                "domains": md.get("domains", []),
                "doi": r.get("doi") or r.get("dataset_doi"),
                "license": "CC-BY-4.0",
                "size_bytes": r.get("total_bytes"),
                "file_count": r.get("file_count"),
                "status": "published",
                "ingest_date": r.get("published_at"),
                "_search_text": (
                    f"{md['title']} {' '.join(md.get('keywords', []))} "
                    f"{md.get('description', '')} {r.get('organization', '')}"
                ).lower(),
            })
            for d in md.get("domains", []):
                domain_counts[d] += 1
            org_counts[r.get("organization") or "Unknown"] += 1
            year_counts[str(md.get("publication_year") or 2025)] += 1
        self._facets = {
            "domains": [{"value": k, "count": v} for k, v in domain_counts.most_common(10)],
            "organization": [{"value": k, "count": v} for k, v in org_counts.most_common(10)],
            "publication_year": [{"value": k, "count": v} for k, v in year_counts.most_common(10)],
        }

    def faceted_search(
        self,
        query: str,
        limit: int = 20,
        offset: int = 0,
        filters: Optional[Dict[str, List[Any]]] = None,
        sort: Optional[List[Dict[str, str]]] = None,
    ) -> Dict[str, Any]:
        self.metrics.globus_search_calls += 1
        if self.force_down:
            return {"success": False, "error": "503 Service Unavailable", "total": 0, "results": [], "facets": {}}
        q = (query or "*").strip().lower()
        if q == "*":
            matched = self._entries
        else:
            terms = q.split()
            matched = [e for e in self._entries if all(t in e["_search_text"] for t in terms)]
        if filters:
            for field_name, vals in filters.items():
                val_set = {str(v) for v in vals}
                if field_name in ("domains", "keywords", "authors"):
                    matched = [e for e in matched if any(str(x) in val_set for x in (e.get(field_name) or []))]
                else:
                    matched = [e for e in matched if str(e.get(field_name)) in val_set]
        page = matched[offset:offset + limit]
        clean = [{k: v for k, v in e.items() if not k.startswith("_")} for e in page]
        return {
            "success": True,
            "mock": False,
            "total": len(matched),
            "results": clean,
            "facets": self._facets,
        }


# ---------------------------------------------------------------------------
# Synthetic 1,000-Dataset Corpus Builder
# ---------------------------------------------------------------------------

_TOPICS = [
    ("battery", "Electrochemistry", "Li-ion Cathode Conductivity"),
    ("alloy", "Metallurgy", "High-Entropy Alloy Phase Diagram"),
    ("perovskite", "Photovoltaics", "Halide Perovskite Bandgap Survey"),
    ("dft", "Computational Materials", "DFT Formation Energy Benchmark"),
    ("catalysis", "Surface Science", "CO2 Reduction Catalyst Screening"),
    ("polymer", "Polymers", "Block Copolymer Scattering Dataset"),
    ("ceramic", "Ceramics", "Solid Electrolyte Grain Boundary"),
    ("semiconductor", "Electronics", "Wide-Bandgap Nitride Mobility"),
]
_ORGS = ["MDF Open", "Argonne", "NREL", "NIST", "University of Chicago", "Berkeley Lab"]
_AUTHOR_POOL = [
    {"name": f"Researcher {i}, Test", "family_name": f"Researcher {i}", "given_name": "Test",
     "orcid": f"0000-0002-{i:04d}-1234", "affiliations": [_ORGS[i % len(_ORGS)]]}
    for i in range(120)
]
# Fixed deterministic embedding string (~15 KB, realistic 1536-dim OpenAI vector)
_FAKE_EMBEDDING_JSON = json.dumps([round(math.sin(i * 0.1) * 0.05, 4) for i in range(1536)], separators=(",", ":"))


def build_corpus(n_datasets: int, seed: int) -> Dict[str, Any]:
    rng = random.Random(seed)
    all_rows: List[Dict[str, Any]] = []
    public_ids: List[str] = []
    multiversion_ids: List[str] = []
    legacy_pairs: List[Tuple[str, str]] = []  # (legacy_id, canonical_id)
    private_records: List[Dict[str, str]] = []  # {source_id, owner_id}
    withdrawn_ids: List[str] = []

    for i in range(n_datasets):
        topic_kw, domain, title_stem = _TOPICS[i % len(_TOPICS)]
        org = _ORGS[i % len(_ORGS)]
        source_id = f"mdf_ds_{i:04d}_{topic_kw}"
        owner_id = f"user-owner-{i % 40}"
        year = 2020 + (i % 7)
        authors = rng.sample(_AUTHOR_POOL, k=rng.randint(2, 4))

        is_private = (i % 20 == 17)         # 5% private/restricted
        is_withdrawn = (not is_private) and (i % 33 == 19)  # ~3% withdrawn
        has_legacy = (not is_private and not is_withdrawn) and (i % 20 == 3)
        is_multiversion = (not is_private and not is_withdrawn) and (i % 5 == 0)

        acl = [owner_id] if is_private else ["public"]
        if is_withdrawn:
            versions = [("1.0", "withdrawn")]
        elif is_multiversion:
            n_pub = rng.randint(2, 4)
            versions = [(f"{v}.0", "published") for v in range(1, n_pub + 1)]
            if i % 10 == 0:
                versions.append((f"{n_pub + 1}.0", "pending_curation"))
        else:
            versions = [("1.0", "published")]

        for v_str, status in versions:
            ts = f"{year}-{(i % 12) + 1:02d}-{(int(float(v_str)) % 28) + 1:02d}T12:00:00Z"
            legacy_id = f"legacy_v1_{i:04d}" if (has_legacy and v_str == "1.0") else None
            profile = {
                "total_files": 5,
                "total_bytes": 1024 * 1024 * (10 + (i % 90)),
                "formats": {"csv": 3, "json": 2},
                "files": [
                    {
                        "path": f"data/sample_{i}.csv",
                        "filename": f"sample_{i}.csv",
                        "size_bytes": 4096 * 25,
                        "content_type": "text/csv",
                        "format": "csv",
                        "n_rows": 500,
                        "columns": [
                            {"name": "composition", "dtype": "string"},
                            {"name": "energy_ev", "dtype": "float64"},
                            {"name": "bandgap_ev", "dtype": "float64"},
                        ],
                        "sample_rows": [
                            {"composition": "LiCoO2", "energy_ev": -4.21, "bandgap_ev": 2.4},
                            {"composition": "SiO2", "energy_ev": -6.12, "bandgap_ev": 8.9},
                            {"composition": "TiO2", "energy_ev": -5.34, "bandgap_ev": 3.2},
                        ],
                    },
                    {
                        "path": "data/metadata.json",
                        "filename": "metadata.json",
                        "size_bytes": 2048,
                        "content_type": "application/json",
                        "format": "json",
                    },
                ],
            }
            is_latest = (v_str == versions[-1][0])
            row: Dict[str, Any] = {
                "source_id": source_id,
                "version": v_str,
                "user_id": owner_id,
                "organization": org,
                "status": status,
                "acl": acl,
                "doi": f"10.18126/bench-{i:04d}-v{v_str.replace('.', '')}",
                "dataset_doi": f"10.18126/bench-{i:04d}",
                "created_at": ts,
                "updated_at": ts,
                "published_at": ts if status == "published" else None,
                "file_count": 5,
                "total_bytes": profile["total_bytes"],
                "view_count": rng.randint(0, 500),
                "download_count": rng.randint(0, 80),
                "dataset_profile": json.dumps(profile, separators=(",", ":")),
                "dataset_mdata": {
                    "title": f"{title_stem} #{i} (v{v_str})",
                    "description": (
                        f"Benchmark synthetic materials dataset covering {topic_kw} "
                        f"measurements and analysis in {domain} from {org}. "
                        f"Includes reproducible CSV tables and DFT parameters."
                    ),
                    "authors": authors,
                    "keywords": [topic_kw, domain.lower(), "materials", "benchmark"],
                    "domains": [domain],
                    "publisher": "Materials Data Facility",
                    "publication_year": year,
                    "organization": org,
                    "license": {"identifier": "CC-BY-4.0", "name": "CC-BY-4.0"},
                    "data_sources": [f"https://example.org/data/{source_id}/v{v_str}/sample.csv"],
                    "latest": is_latest,
                },
            }
            if legacy_id:
                row["legacy_source_id"] = legacy_id
            if status in ("pending_curation", "approved", "rejected"):
                row["curation_queue"] = status
            if status == "published":
                row["title_description_embedding"] = _FAKE_EMBEDDING_JSON
                row["embedding_model"] = "text-embedding-3-small"
                row["embedding_generated_at"] = ts
            all_rows.append(row)

        if is_private:
            private_records.append({"source_id": source_id, "owner_id": owner_id})
        elif is_withdrawn:
            withdrawn_ids.append(source_id)
        else:
            public_ids.append(source_id)
            if is_multiversion:
                multiversion_ids.append(source_id)
            if has_legacy:
                legacy_pairs.append((f"legacy_v1_{i:04d}", source_id))

    return {
        "rows": all_rows,
        "public_ids": public_ids,
        "multiversion_ids": multiversion_ids,
        "legacy_pairs": legacy_pairs,
        "private_records": private_records,
        "withdrawn_ids": withdrawn_ids,
    }


def zipf_pick(rng: random.Random, items: List[str], alpha: float = 1.15) -> str:
    """Fast Zipf-like popularity picker (top ~20 datasets attract heavy course spike)."""
    n = len(items)
    if rng.random() < 0.50:
        idx = int((rng.random() ** 2.2) * min(20, n))
    else:
        idx = int((rng.random() ** alpha) * n)
    return items[min(idx, n - 1)]


def _check_headers(
    resp: Any,
    metrics: BenchMetrics,
    *,
    is_public_expected: bool,
    label: str,
) -> None:
    cc = (resp.headers.get("cache-control") or "").lower()
    etag = resp.headers.get("etag")
    vary = (resp.headers.get("vary") or "").lower()
    has_public = "public" in cc or "s-maxage" in cc
    has_vary_auth = "authorization" in vary and "x-groups-token" in vary

    if is_public_expected:
        metrics.public_responses_total += 1
        if resp.status_code == 200 and has_public:
            metrics.public_responses_cacheable += 1
        if etag:
            metrics.public_responses_with_etag += 1
        if has_vary_auth:
            metrics.public_responses_with_vary += 1
    else:
        metrics.private_or_auth_responses_total += 1
        if has_public:
            metrics.private_or_auth_leak_count += 1
            raise AssertionError(
                f"SECURITY LEAK on {label}: non-public/auth response emitted Cache-Control={cc!r}"
            )


def _call(
    client: TestClient,
    metrics: BenchMetrics,
    endpoint_group: str,
    url: str,
    *,
    headers: Optional[Dict[str, str]] = None,
    is_public_expected: bool = True,
) -> Any:
    t0 = time.perf_counter()
    resp = client.get(url, headers=headers or {})
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    metrics.endpoint_latencies_ms[endpoint_group].append(elapsed_ms)
    metrics.status_counts[resp.status_code] += 1
    _check_headers(resp, metrics, is_public_expected=is_public_expected, label=url)
    return resp


def _flush_views_if_supported(store: Any) -> None:
    """Support future coalesced view-counter flushes cleanly."""
    if hasattr(store, "flush_pending_views"):
        store.flush_pending_views()
        return
    if hasattr(v2_store, "flush_pending_views"):
        v2_store.flush_pending_views()


def _invalidate_if_supported(store: Any, source_id: Optional[str] = None) -> None:
    """If read_cache exists, store mutations must already invalidate — verify without manually clearing!"""
    # Intentionally a NO-OP: mutations MUST self-invalidate inside store.py!
    _ = store, source_id


def _project_monthly_cost(
    *,
    total_reqs: int,
    rcu: float,
    wcu: float,
    avg_lambda_ms: float,
    cdn_cacheable_frac: float,
    monthly_page_views: int,
) -> Dict[str, Any]:
    monthly_reqs = monthly_page_views * API_CALLS_PER_PAGE_VIEW
    scale = monthly_reqs / max(1, total_reqs)

    def calc(origin_factor: float) -> Dict[str, float]:
        eff_reqs = monthly_reqs * origin_factor
        eff_rcu = rcu * scale * origin_factor
        eff_wcu = wcu * scale * origin_factor
        dyn_r = (eff_rcu / 1_000_000.0) * PRICE_DYNAMO_RRU_PER_M
        dyn_w = (eff_wcu / 1_000_000.0) * PRICE_DYNAMO_WRU_PER_M
        lam_req = (eff_reqs / 1_000_000.0) * PRICE_LAMBDA_REQ_PER_M
        lam_dur = eff_reqs * (avg_lambda_ms / 1000.0) * LAMBDA_MEMORY_GB * PRICE_LAMBDA_GB_SEC
        apigw = (eff_reqs / 1_000_000.0) * PRICE_APIGW_HTTP_PER_M
        return {
            "origin_reqs_m": round(eff_reqs / 1_000_000.0, 2),
            "rcu_m": round(eff_rcu / 1_000_000.0, 2),
            "wcu_m": round(eff_wcu / 1_000_000.0, 2),
            "dynamo_read_usd": round(dyn_r, 2),
            "dynamo_write_usd": round(dyn_w, 2),
            "lambda_usd": round(lam_req + lam_dur, 2),
            "apigw_usd": round(apigw, 2),
            "total_usd": round(dyn_r + dyn_w + lam_req + lam_dur + apigw, 2),
        }

    hit_rate = cdn_cacheable_frac * REALISTIC_CDN_HIT_EFFICIENCY
    return {
        "monthly_page_views": monthly_page_views,
        "monthly_api_reqs": int(monthly_reqs),
        "effective_cdn_hit_rate_pct": round(hit_rate * 100.0, 1),
        "raw_origin": calc(1.0),
        "with_cdn": calc(1.0 - hit_rate),
    }


def run_benchmark(n_datasets: int = 1000, seed: int = 42) -> Dict[str, Any]:
    metrics = BenchMetrics()
    table = InstrumentedDynamoTable("mdf-submissions-bench", metrics)
    resource = InstrumentedDynamoResource(table, metrics)
    search_client = InstrumentedSearchClient(metrics)

    corpus = build_corpus(n_datasets=n_datasets, seed=seed)
    for row in corpus["rows"]:
        table.seed_direct(row)
    search_client.build_from_records(corpus["rows"])

    # Instrumented streams table (small conservative 20 rows; real code scans up to 2000!)
    streams_table = InstrumentedDynamoTable("mdf-streams-bench", metrics)
    for si in range(20):
        streams_table.seed_direct({
            "source_id": f"stream-{si:04d}",
            "version": "1.0",
            "stream_id": f"stream-{si:04d}",
            "user_id": f"user-owner-{si % 5}",
            "title": f"Battery cycling stream {si}",
            "lab_id": "lab-1",
            "organization": "Argonne",
            "status": "active",
            "file_count": 42,
            "metadata": json.dumps({"facility": "APS", "instrument": "beamline-1"}),
        })
    streams_resource = InstrumentedDynamoResource(streams_table, metrics)

    # Instantiate REAL DynamoSubmissionStore & DynamoStreamStore wired to emulators
    orig_boto3_resource = boto3.resource
    boto3.resource = lambda service, **kwargs: resource if service == "dynamodb" else orig_boto3_resource(service, **kwargs)
    try:
        store = v2_store.DynamoSubmissionStore()
    finally:
        boto3.resource = orig_boto3_resource

    boto3.resource = lambda service, **kwargs: streams_resource if service == "dynamodb" else orig_boto3_resource(service, **kwargs)
    try:
        stream_store = v2_stream_store.DynamoStreamStore()
    finally:
        boto3.resource = orig_boto3_resource

    # Wire real store, stream store & instrumented search client everywhere
    app = v2_app_mod.app
    app.dependency_overrides[v2_deps.get_submission_store] = lambda: store
    app.dependency_overrides[v2_deps.get_stream_store_dep] = lambda: stream_store
    v2_store.get_store = lambda: store  # type: ignore[assignment]
    v2_search.get_store = lambda: store  # type: ignore[assignment]
    v2_search.get_stream_store = lambda: stream_store  # type: ignore[assignment]
    v2_stream_store.get_stream_store = lambda: stream_store  # type: ignore[assignment]
    v2_search_client.get_search_client = lambda *a, **kw: search_client  # type: ignore[assignment]
    v2_search.invalidate_author_index()

    # Clear optional read_cache if present on branch
    try:
        import v2.read_cache as rc  # type: ignore[import-not-found]
        if hasattr(rc, "clear_all"):
            rc.clear_all()
    except ImportError:
        pass

    client = TestClient(app)
    rng = random.Random(seed + 1)

    public_ids = corpus["public_ids"]
    mv_ids = corpus["multiversion_ids"]
    legacy_pairs = corpus["legacy_pairs"]
    private_records = corpus["private_records"]
    withdrawn_ids = corpus["withdrawn_ids"]

    expected_view_deltas: Dict[str, int] = collections.Counter()
    baseline_views: Dict[Tuple[str, str], int] = {
        (k[0], k[1]): int(v.get("view_count") or 0) for k, v in table._items.items()
    }

    etag_samples: List[Tuple[str, str]] = []  # (url, etag)

    # ── Phase A: 1,000-learner replay ──────────────────────────────────
    # 1. Browse & Search (450 calls)
    for _ in range(200):
        offset = 0 if rng.random() < 0.75 else 20
        r = _call(client, metrics, "GET /search", f"/search?limit=20&offset={offset}&sort=newest")
        assert r.status_code == 200
        if len(etag_samples) < 20 and r.headers.get("etag"):
            etag_samples.append((f"/search?limit=20&offset={offset}&sort=newest", r.headers["etag"]))

    search_terms = ["battery", "alloy", "perovskite", "dft", "catalysis", "polymer", "ceramic", "semiconductor"]
    for _ in range(250):
        q = search_terms[min(int((rng.random() ** 1.8) * len(search_terms)), len(search_terms) - 1)]
        url = f"/search?q={q}&limit=20&offset=0"
        r = _call(client, metrics, "GET /search", url)
        assert r.status_code == 200

    # 2. Cards (600 calls: Zipfian popular datasets + version pins + agent + legacy + track=false)
    for idx in range(600):
        if idx % 20 == 0 and legacy_pairs:
            legacy_id, canon_id = rng.choice(legacy_pairs)
            url = f"/card/{legacy_id}"
            r = _call(client, metrics, "GET /card/{id}", url)
            assert r.status_code == 200
            body = r.json()
            assert body.get("canonical_source_id") == canon_id
            ver = body["card"]["version"]
            expected_view_deltas[f"{canon_id}::{ver}"] += 1
            continue

        sid = zipf_pick(rng, public_ids)
        if idx % 10 == 0:
            url = f"/card/{sid}?track=false"
            r = _call(client, metrics, "GET /card/{id}", url)
            assert r.status_code == 200
        elif idx % 15 == 0 and mv_ids:
            sid_mv = rng.choice(mv_ids)
            url = f"/card/{sid_mv}?version=1.0&track=false"
            r = _call(client, metrics, "GET /card/{id}", url)
            assert r.status_code == 200
            assert r.json()["card"]["version"] == "1.0"
        elif idx % 12 == 0:
            url = f"/card/{sid}?format=agent"
            r = _call(client, metrics, "GET /card/{id}", url)
            assert r.status_code == 200
            ver = r.json()["card"]["version"]
            expected_view_deltas[f"{sid}::{ver}"] += 1
        else:
            url = f"/card/{sid}"
            r = _call(client, metrics, "GET /card/{id}", url)
            assert r.status_code == 200
            body = r.json()
            ver = body["card"]["version"]
            expected_view_deltas[f"{sid}::{ver}"] += 1
            if len(etag_samples) < 50 and r.headers.get("etag"):
                etag_samples.append((url, r.headers["etag"]))

    # 3. Detail slugs (250 calls)
    for idx in range(250):
        if idx % 4 == 0 and mv_ids:
            sid_mv = rng.choice(mv_ids)
            url = f"/detail/{sid_mv}-1.0"
            r = _call(client, metrics, "GET /detail/{slug}", url)
            assert r.status_code == 200
            assert r.json()["version"] == "1.0"
            expected_view_deltas[f"{sid_mv}::1.0"] += 1
        else:
            sid = zipf_pick(rng, public_ids)
            url = f"/detail/{sid}"
            r = _call(client, metrics, "GET /detail/{slug}", url)
            assert r.status_code == 200
            ver = r.json()["version"]
            expected_view_deltas[f"{sid}::{ver}"] += 1
            if len(etag_samples) < 70 and r.headers.get("etag"):
                etag_samples.append((url, r.headers["etag"]))

    # 4. Citations (200 calls)
    cit_fmts = ["bibtex", "apa", "ris", "all"]
    for idx in range(200):
        fmt = cit_fmts[idx % len(cit_fmts)]
        if idx % 5 == 0 and mv_ids:
            sid = rng.choice(mv_ids)
            url = f"/citation/{sid}?version=1.0&format={fmt}"
            r = _call(client, metrics, "GET /citation/{id}", url)
            assert r.status_code == 200
            assert r.json()["version"] == "1.0"
        else:
            sid = zipf_pick(rng, public_ids)
            url = f"/citation/{sid}?format={fmt}"
            r = _call(client, metrics, "GET /citation/{id}", url)
            assert r.status_code == 200
        if len(etag_samples) < 90 and r.headers.get("etag"):
            etag_samples.append((url, r.headers["etag"]))

    # 5. Versions, Stats, Related (200 calls each)
    for _ in range(200):
        sid = zipf_pick(rng, public_ids)
        r = _call(client, metrics, "GET /versions/{id}", f"/versions/{sid}")
        assert r.status_code == 200

    for _ in range(200):
        sid = zipf_pick(rng, public_ids)
        r = _call(client, metrics, "GET /stats/{id}", f"/stats/{sid}")
        assert r.status_code == 200

    for _ in range(200):
        sid = zipf_pick(rng, public_ids)
        r = _call(client, metrics, "GET /datasets/{id}/related", f"/datasets/{sid}/related?by=author")
        assert r.status_code == 200

    # 6. Previews (200 calls: profile + files + sample)
    for idx in range(200):
        sid = zipf_pick(rng, public_ids)
        sub = idx % 3
        if sub == 0:
            r = _call(client, metrics, "GET /preview/{id}", f"/preview/{sid}?track=false")
            assert r.status_code == 200
        elif sub == 1:
            r = _call(client, metrics, "GET /preview/{id}/files", f"/preview/{sid}/files")
            assert r.status_code == 200
        else:
            r = _call(client, metrics, "GET /preview/{id}/sample", f"/preview/{sid}/sample")
            assert r.status_code == 200

    # 7. Conditional GET (304 Not Modified) probe when ETag is emitted
    revalidated_304 = 0
    for url, etag in etag_samples:
        r = _call(client, metrics, "GET conditional (ETag)", url, headers={"If-None-Match": etag})
        if r.status_code == 304:
            revalidated_304 += 1

    # ── Phase B: Security & Visibility Anti-Goodhart Probes ───────────
    for rec in private_records[:30]:
        sid, owner = rec["source_id"], rec["owner_id"]
        # Anonymous MUST get 404 + no public cache header
        r_anon = _call(client, metrics, "GET /card/{id}", f"/card/{sid}", is_public_expected=False)
        assert r_anon.status_code == 404, f"Private dataset {sid} leaked to anon!"
        # Owner MUST get 200 + no public cache header
        r_own = _call(
            client, metrics, "GET /card/{id}", f"/card/{sid}?track=false",
            headers={"X-User-Id": owner},
            is_public_expected=False,
        )
        assert r_own.status_code == 200, f"Owner {owner} denied private dataset {sid}!"

    for sid in withdrawn_ids[:30]:
        r_wd = _call(client, metrics, "GET /card/{id}", f"/card/{sid}", is_public_expected=False)
        assert r_wd.status_code == 404, f"Withdrawn dataset {sid} leaked to anon!"

    for sid in public_ids[:30]:
        r_auth = _call(
            client, metrics, "GET /card/{id}", f"/card/{sid}?track=false",
            headers={"X-User-Id": "user-random-reader"},
            is_public_expected=False,
        )
        assert r_auth.status_code == 200

    # ── Phase C: Flush & Verify View-Count Accuracy ────────────────────
    _flush_views_if_supported(store)
    view_mismatches = 0
    for key_str, delta in expected_view_deltas.items():
        sid, ver = key_str.split("::", 1)
        actual = int(table._items[(sid, ver)].get("view_count") or 0)
        expected = baseline_views[(sid, ver)] + delta
        if actual != expected:
            view_mismatches += 1
    assert view_mismatches == 0, f"View count mismatch on {view_mismatches} records after flush!"

    # Capture main replay snapshot BEFORE mutations / fallback probe
    replay_snapshot = metrics.snapshot()
    total_reqs = sum(metrics.status_counts.values())
    all_lats = [v for vals in metrics.endpoint_latencies_ms.values() for v in vals]
    avg_lat_ms = statistics.mean(all_lats) if all_lats else 0.0
    cdn_cacheable_frac = (
        metrics.public_responses_cacheable / metrics.public_responses_total
        if metrics.public_responses_total else 0.0
    )

    # ── Phase D: Mid-Replay Mutation & Invalidation Oracle ─────────────
    m_restrict = public_ids[0]
    r_before = client.get(f"/card/{m_restrict}?track=false")
    assert r_before.status_code == 200
    pub_ver_restrict = r_before.json()["card"]["version"]
    # Restrict ACL on newest published version -> MUST immediately hide from anon!
    store.update_submission_acl(m_restrict, pub_ver_restrict, ["user-owner-0"])
    # Mirror router contract: author index invalidation is triggered by mutation handlers
    v2_search.invalidate_author_index()
    for check_url in (
        f"/card/{m_restrict}?track=false",
        f"/detail/{m_restrict}?track=false",
        f"/citation/{m_restrict}",
        f"/versions/{m_restrict}",
        f"/stats/{m_restrict}",
        f"/datasets/{m_restrict}/related",
        f"/preview/{m_restrict}?track=false",
    ):
        rm = client.get(check_url)
        assert rm.status_code == 404, f"STALE CACHE LEAK after restrict on {check_url}: got {rm.status_code}"
        cc = (rm.headers.get("cache-control") or "").lower()
        assert "public" not in cc and "s-maxage" not in cc, f"LEAK header after restrict on {check_url}: {cc}"

    # Withdraw a warm dataset -> MUST immediately 404!
    m_withdraw = public_ids[1]
    r_wd_before = client.get(f"/card/{m_withdraw}?track=false")
    assert r_wd_before.status_code == 200
    pub_ver_wd = r_wd_before.json()["card"]["version"]
    store.update_status(m_withdraw, pub_ver_wd, "withdrawn")
    assert client.get(f"/card/{m_withdraw}?track=false").status_code == 404, "STALE CACHE after withdraw!"

    # Publish a new version of a warm dataset -> latest MUST reflect v2.0, ?version=1.0 stays 1.0!
    m_ver = [sid for sid in public_ids[2:50] if sid not in mv_ids][0]
    assert client.get(f"/card/{m_ver}?track=false").json()["card"]["version"] == "1.0"
    v1_rec = copy.deepcopy(store.get(m_ver, version="1.0"))
    assert v1_rec is not None
    v2_rec = copy.deepcopy(v1_rec)
    v2_rec["version"] = "2.0"
    v2_rec["dataset_mdata"]["title"] = f"UPDATED v2.0 Title for {m_ver}"
    v2_rec["dataset_mdata"]["latest"] = True
    store.put_submission(v2_rec)
    r_latest = client.get(f"/card/{m_ver}?track=false")
    assert r_latest.status_code == 200 and r_latest.json()["card"]["version"] == "2.0", "STALE latest after publish!"
    assert r_latest.json()["card"]["title"] == f"UPDATED v2.0 Title for {m_ver}"
    r_v1 = client.get(f"/card/{m_ver}?version=1.0&track=false")
    assert r_v1.status_code == 200 and r_v1.json()["card"]["version"] == "1.0", "Pinned v1 corrupted!"
    r_cit_v1 = client.get(f"/citation/{m_ver}?version=1.0&format=bibtex")
    assert r_cit_v1.status_code == 200 and "version = {1.0}" in r_cit_v1.json()["bibtex"]

    # Upsert metadata update -> MUST reflect new title immediately!
    v2_updated = copy.deepcopy(v2_rec)
    v2_updated["dataset_mdata"]["title"] = f"UPSERTED Title for {m_ver}"
    store.upsert_submission(v2_updated)
    assert client.get(f"/card/{m_ver}?track=false").json()["card"]["title"] == f"UPSERTED Title for {m_ver}"

    # ── Phase E: Separate Micro-Bench for Globus Search Fallback Scan ──
    fb_metrics = BenchMetrics()
    orig_rcu = metrics.rcu_consumed
    orig_scans = metrics.scan_calls
    search_client.force_down = True
    try:
        for _ in range(5):
            r = client.get("/search?q=battery&limit=20")
            assert r.status_code == 200
    finally:
        search_client.force_down = False
    fallback_rcu_per_req = (metrics.rcu_consumed - orig_rcu) / 5.0
    fallback_scans_per_req = (metrics.scan_calls - orig_scans) / 5.0

    # Build endpoint summary
    endpoint_summary = {}
    for ep, lats in sorted(metrics.endpoint_latencies_ms.items()):
        endpoint_summary[ep] = {
            "count": len(lats),
            "p50_ms": round(_percentile(lats, 50), 2),
            "p95_ms": round(_percentile(lats, 95), 2),
            "mean_ms": round(statistics.mean(lats), 2),
        }

    result = {
        "config": {
            "seed": seed,
            "datasets": n_datasets,
            "total_dynamo_items": len(table._items),
            "total_replay_requests": total_reqs,
        },
        "db_and_external": replay_snapshot,
        "http": {
            "status_counts": dict(sorted(metrics.status_counts.items())),
            "avg_latency_ms": round(avg_lat_ms, 2),
            "p50_ms": round(_percentile(all_lats, 50), 2),
            "p95_ms": round(_percentile(all_lats, 95), 2),
            "public_responses_total": metrics.public_responses_total,
            "public_cacheable_count": metrics.public_responses_cacheable,
            "public_cacheable_pct": round(cdn_cacheable_frac * 100.0, 1),
            "public_with_etag_pct": round(
                (metrics.public_responses_with_etag / max(1, metrics.public_responses_total)) * 100.0, 1
            ),
            "public_with_vary_pct": round(
                (metrics.public_responses_with_vary / max(1, metrics.public_responses_total)) * 100.0, 1
            ),
            "etag_probes": len(etag_samples),
            "revalidated_304": revalidated_304,
            "private_or_auth_checked": metrics.private_or_auth_responses_total,
            "private_or_auth_leaks": metrics.private_or_auth_leak_count,
        },
        "endpoints": endpoint_summary,
        "fallback_search_probe": {
            "rcu_per_req": round(fallback_rcu_per_req, 1),
            "scans_per_req": round(fallback_scans_per_req, 2),
        },
        "invariants": {
            "view_count_mismatches": view_mismatches,
            "post_restrict_hide_ok": True,
            "post_withdraw_hide_ok": True,
            "post_publish_version_ok": True,
            "post_upsert_metadata_ok": True,
        },
        "projected_monthly_cost": {
            "learners_1k_100k_pv_day": _project_monthly_cost(
                total_reqs=total_reqs,
                rcu=replay_snapshot["rcu_consumed"],
                wcu=replay_snapshot["wcu_consumed"],
                avg_lambda_ms=avg_lat_ms,
                cdn_cacheable_frac=cdn_cacheable_frac,
                monthly_page_views=3_000_000,
            ),
            "learners_10k_1m_pv_day": _project_monthly_cost(
                total_reqs=total_reqs,
                rcu=replay_snapshot["rcu_consumed"],
                wcu=replay_snapshot["wcu_consumed"],
                avg_lambda_ms=avg_lat_ms,
                cdn_cacheable_frac=cdn_cacheable_frac,
                monthly_page_views=30_000_000,
            ),
        },
    }
    return result


def print_report(res: Dict[str, Any]) -> None:
    cfg = res["config"]
    db = res["db_and_external"]
    http = res["http"]
    fb = res["fallback_search_probe"]

    print("=" * 72)
    print(f"MDF Connect v2 Read-Scale Benchmark  (datasets={cfg['datasets']}, items={cfg['total_dynamo_items']}, reqs={cfg['total_replay_requests']}, seed={cfg['seed']})")
    print("=" * 72)
    print("\n[DynamoDB & External Calls]")
    print(f"  get_item:           {db['get_item_calls']:>8,}")
    print(f"  query:              {db['query_calls']:>8,}")
    print(f"  scan:               {db['scan_calls']:>8,}")
    print(f"  update_item:        {db['update_item_calls']:>8,}  (counter writes: {db['counter_update_calls']:,})")
    print(f"  put_item:           {db['put_item_calls']:>8,}")
    print(f"  consistent_reads:   {db['consistent_reads']:>8,}")
    print(f"  evaluated_items:    {db['evaluated_items']:>8,}")
    print(f"  evaluated_bytes:    {db['evaluated_bytes'] / (1024*1024):>8.2f} MB")
    print(f"  returned_bytes:     {db['returned_bytes'] / (1024*1024):>8.2f} MB")
    print(f"  RCU consumed:       {db['rcu_consumed']:>8,.1f}")
    print(f"  WCU consumed:       {db['wcu_consumed']:>8,.1f}")
    print(f"  Globus Search:      {db['globus_search_calls']:>8,}")
    print(f"  Fallback /search:   {fb['scans_per_req']} scans/req, {fb['rcu_per_req']:,.1f} RCU/req (when Globus down)")

    print("\n[HTTP & Caching]")
    print(f"  Status counts:      {http['status_counts']}")
    print(f"  Overall latency:    p50={http['p50_ms']:.2f} ms | p95={http['p95_ms']:.2f} ms | mean={http['avg_latency_ms']:.2f} ms")
    print(f"  Public cacheable:   {http['public_cacheable_pct']:.1f}% ({http['public_cacheable_count']}/{http['public_responses_total']})")
    print(f"  Public w/ ETag:     {http['public_with_etag_pct']:.1f}% | w/ Vary: {http['public_with_vary_pct']:.1f}%")
    print(f"  Conditional 304:    {http['revalidated_304']}/{http['etag_probes']}")
    print(f"  Private/auth leaks: {http['private_or_auth_leaks']}/{http['private_or_auth_checked']} (MUST be 0)")

    print("\n[Endpoint Latency]")
    print(f"  {'Endpoint':<28} {'N':>5} {'p50 ms':>9} {'p95 ms':>9} {'mean ms':>9}")
    for ep, stats in res["endpoints"].items():
        print(f"  {ep:<28} {stats['count']:>5} {stats['p50_ms']:>9.2f} {stats['p95_ms']:>9.2f} {stats['mean_ms']:>9.2f}")

    print("\n[Projected Monthly AWS Cost (us-east-1 On-Demand)]")
    for label, key in (
        ("1k learners (100k PV/day, 18M req/mo)", "learners_1k_100k_pv_day"),
        ("10k learners (1M PV/day, 180M req/mo)", "learners_10k_1m_pv_day"),
    ):
        p = res["projected_monthly_cost"][key]
        raw = p["raw_origin"]
        cdn = p["with_cdn"]
        print(f"  {label} | eff CDN hit={p['effective_cdn_hit_rate_pct']}%:")
        print(f"    Raw origin: ${raw['total_usd']:>8,.2f}/mo  (DDB-R=${raw['dynamo_read_usd']:.2f}, DDB-W=${raw['dynamo_write_usd']:.2f}, Lam=${raw['lambda_usd']:.2f}, APIGW=${raw['apigw_usd']:.2f})")
        print(f"    With CDN:   ${cdn['total_usd']:>8,.2f}/mo  (DDB-R=${cdn['dynamo_read_usd']:.2f}, DDB-W=${cdn['dynamo_write_usd']:.2f}, Lam=${cdn['lambda_usd']:.2f}, APIGW=${cdn['apigw_usd']:.2f})")

    print("\n[Anti-Goodhart Invariants]")
    for k, v in res["invariants"].items():
        print(f"  {k}: {v}")
    print("=" * 72)


def main() -> None:
    parser = argparse.ArgumentParser(description="MDF Connect v2 read-scale benchmark")
    parser.add_argument("--datasets", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--json", type=str, default=None)
    args = parser.parse_args()

    res = run_benchmark(n_datasets=args.datasets, seed=args.seed)
    print_report(res)
    if args.json:
        with open(args.json, "w", encoding="utf-8") as fh:
            json.dump(res, fh, indent=2)
        print(f"Wrote JSON report to {args.json}")


if __name__ == "__main__":
    main()
