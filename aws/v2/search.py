"""Search for MDF v2.

Provides full-text search across datasets and streams.
Tries Globus Search first (when configured), falls back to local DynamoDB scan.
Pure helper functions imported by the search router.

Also hosts the semantic (vector) search path and a lightweight in-memory
author index for "related by author" lookups.
"""

import json
import logging
import math
import os
import re
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from fastapi import HTTPException

from v2.metadata import license_display, parse_metadata
from v2.read_cache import get_cached_search, get_pending_views, set_cached_search
from v2.submission_utils import dataset_mdata_dict, latest_version, resolve_record_acl
from v2.store import get_store
from v2.stream_store import get_stream_store

# v2.app.models / v2.app.auth are imported lazily inside _stream_visible_to_auth
# to avoid circular imports — the app package pulls the search router, which
# in turn imports this module.
if False:  # type-checker only
    from v2.app.models import AuthContext  # noqa: F401

logger = logging.getLogger(__name__)


def _env_int(name: str, default: int, minimum: int = 1) -> int:
    value = os.environ.get(name)
    if value is None:
        return default
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return max(minimum, parsed)


SEARCH_MAX_DATASET_SCAN = _env_int("SEARCH_MAX_DATASET_SCAN", 1000)
SEARCH_MAX_STREAM_SCAN = _env_int("SEARCH_MAX_STREAM_SCAN", 2000)

# Globus Search's "match every entry" query. Used for browse requests, where the
# caller supplied no query terms and just wants the newest datasets.
BROWSE_QUERY = "*"

# --- Result ranking ---------------------------------------------------------
#
# One place defines every ordering the API can serve. A strategy says how Globus
# Search should sort (None = leave the engine's own relevance scoring alone) and
# the DynamoDB fallback mirrors it via _record_recency, so both paths agree on
# what "newest" means. Adding a ranking is a new entry here plus its backing
# field — the router, search_all and the clients need no changes.
# Field name is the FLAT index field written by search_client.build_gmeta_entry
# (it was mdf.ingest_date before the content flatten).
_RECENCY_SORT = [{"field_name": "ingest_date", "order": "desc"}]

# Most-viewed ordering. build_gmeta_entry mirrors submissions.view_count into
# the entry, but only when an entry is (re)written: entries ingested before the
# mirror existed have no view_count, and a live count drifts from the index
# between reindexes because increment_counter never touches Search. So this is
# OFF until (1) the index has been reindexed from the store so every entry
# carries the field and (2) something refreshes it on a schedule. Turn it on
# with SEARCH_MOST_VIEWED_FROM_INDEX=true; until then most_viewed falls back to
# recency, which keeps the option selectable and honest instead of returning an
# arbitrary order. Ties (most datasets have 0 views) break newest-first.
_MOST_VIEWED_SORT = [
    {"field_name": "view_count", "order": "desc"},
    {"field_name": "ingest_date", "order": "desc"},
]


def _most_viewed_strategy() -> List[Dict[str, str]]:
    """The most_viewed clause for this process (read once, at import)."""
    flag = (os.environ.get("SEARCH_MOST_VIEWED_FROM_INDEX") or "").strip().lower()
    return _MOST_VIEWED_SORT if flag in ("1", "true", "yes") else _RECENCY_SORT


SORT_STRATEGIES: Dict[str, Optional[List[Dict[str, str]]]] = {
    "relevance": None,
    "newest": _RECENCY_SORT,
    "most_viewed": _most_viewed_strategy(),
}

DEFAULT_SORT = "relevance"


def resolve_sort(sort: Optional[str]) -> Optional[List[Dict[str, str]]]:
    """Translate an API sort name into a Globus Search sort clause."""
    return SORT_STRATEGIES.get(sort or DEFAULT_SORT, SORT_STRATEGIES[DEFAULT_SORT])


def _record_recency(record: Dict[str, Any]) -> str:
    """Recency key for a stored submission, mirroring the index's ingest_date.

    ISO-8601 timestamps sort correctly as strings. Missing timestamps sort last.
    """
    for field in ("published_at", "created_at", "updated_at"):
        value = record.get(field)
        if value:
            return str(value)
    return ""


def _newest_published_per_dataset(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The newest *published* version of each dataset, one record per source_id.

    Selected by version order rather than the ``latest`` flag: an update that is
    still pending curation flips the published version to ``latest=False``
    before it is approved, and the published version must stay searchable until
    its successor is actually published. Superseded published versions are
    never returned, so the fallback cannot surface stale metadata either.
    """
    by_source: Dict[str, List[Dict[str, Any]]] = {}
    for record in records:
        if record.get("status") != "published":
            continue
        by_source.setdefault(str(record.get("source_id") or ""), []).append(record)

    newest: List[Dict[str, Any]] = []
    for versions in by_source.values():
        target = latest_version(versions)
        chosen = next((r for r in versions if r.get("version") == target), None)
        newest.append(chosen if chosen is not None else versions[-1])
    return newest


def dataset_is_public(record: Dict[str, Any]) -> bool:
    """True only when a dataset is publicly visible (acl empty/absent or "public").

    This is the single definition of "anyone may see this dataset".
    ``search_client.resolve_visible_to`` derives the ``visible_to`` it writes
    into Globus Search from this function rather than re-deriving the rule, so
    the index and the server can never disagree. Everything that serves dataset
    content to a possibly anonymous caller — the local search fallback, the
    author index behind /related, the embedding snapshot behind semantic and
    similar-dataset search, cards, citations, detail pages, previews — must
    apply this same rule, or a restricted-but-published dataset leaks whenever
    the caller takes a path Globus Search does not gate.

    Reads the TOP-LEVEL ``acl`` record attribute (v2.1 shape) and falls back to
    the legacy ``dataset_mdata.acl`` for rows the backfill has not reached, so
    an authorization decision no longer depends on JSON-parsing a user-editable
    blob. See ``submission_utils.resolve_record_acl``.

    Fails closed: a record whose ACL cannot be read is treated as non-public.
    The previous ``parse_metadata(record).acl or ["public"]`` swallowed
    malformed metadata into an empty acl, which read as "public" — exactly the
    wrong default for a record we cannot inspect.
    """
    if not isinstance(record, dict):
        return False
    try:
        acl = resolve_record_acl(record)
    except Exception:
        return False
    if acl is None:
        return False
    return "public" in acl


# Backwards-compatible private alias (used by the fallback scan below).
_is_public_dataset = dataset_is_public


def _extract_searchable_text(record: Dict[str, Any]) -> str:
    """Extract all searchable text from a submission record."""
    parts = []

    # Basic fields
    parts.append(record.get("source_id", ""))
    parts.append(record.get("organization", ""))

    # Parse metadata using the canonical parser
    meta = parse_metadata(record)

    parts.append(meta.title)
    for author in meta.authors:
        parts.append(author.name)
        if author.given_name:
            parts.append(author.given_name)
        if author.family_name:
            parts.append(author.family_name)
    parts.append(meta.publisher)
    if meta.description:
        parts.append(meta.description)
    parts.extend(meta.keywords)
    parts.extend(meta.methods)
    if meta.facility:
        parts.append(meta.facility)
    parts.extend(meta.fields_of_science)
    parts.extend(meta.tags)
    parts.extend(meta.domains)
    if meta.external_source:
        parts.append(meta.external_source)

    # ML metadata
    if meta.ml:
        parts.append(meta.ml.data_format)
        parts.extend(meta.ml.task_type)
        parts.extend(meta.ml.domain)
        if meta.ml.short_name:
            parts.append(meta.ml.short_name)
        for key in meta.ml.keys:
            parts.append(key.name)
            if key.description:
                parts.append(key.description)

    # Extensions (flatten for full-text)
    if meta.extensions:
        parts.append(json.dumps(meta.extensions))

    return " ".join(str(p) for p in parts if p)


def _extract_stream_text(stream: Dict[str, Any]) -> str:
    """Extract searchable text from a stream record."""
    parts = []
    parts.append(stream.get("stream_id", ""))
    parts.append(stream.get("title", ""))
    parts.append(stream.get("lab_id", ""))
    parts.append(stream.get("organization", ""))

    metadata = stream.get("metadata") or {}
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except Exception:
            metadata = {}
    if metadata is None:
        metadata = {}

    parts.append(metadata.get("run_id", ""))
    parts.append(metadata.get("facility", ""))
    parts.append(metadata.get("operator", ""))
    if metadata.get("instruments"):
        instr = metadata["instruments"]
        parts.extend(instr if isinstance(instr, list) else [str(instr)])

    return " ".join(str(p) for p in parts if p)


def _simple_match(text: str, query: str) -> float:
    """Simple relevance scoring - count query term matches."""
    text_lower = text.lower()
    query_terms = re.split(r'\s+', query.lower().strip())

    score = 0.0
    for term in query_terms:
        if term in text_lower:
            score += text_lower.count(term)

    return score


def _format_dataset_result(record: Dict[str, Any], score: float) -> Dict[str, Any]:
    """Format a dataset record for search results."""
    meta = parse_metadata(record)

    description = meta.description or ""
    return {
        "type": "dataset",
        "source_id": record.get("source_id"),
        "version": record.get("version"),
        "title": meta.title,
        "authors": [a.name for a in meta.authors],
        "keywords": meta.keywords,
        "description": description[:300] if len(description) > 300 else description,
        "publication_year": meta.publication_year,
        "organization": record.get("organization"),
        "domains": meta.domains,
        "doi": record.get("doi") or record.get("dataset_doi"),
        "license": license_display(meta.license),
        "size_bytes": record.get("total_bytes"),
        "file_count": record.get("file_count"),
        "status": record.get("status"),
        "score": score,
    }


def _format_stream_result(stream: Dict[str, Any], score: float) -> Dict[str, Any]:
    """Format a stream record for search results."""
    return {
        "type": "stream",
        "stream_id": stream.get("stream_id"),
        "title": stream.get("title"),
        "lab_id": stream.get("lab_id"),
        "status": stream.get("status"),
        "file_count": stream.get("file_count", 0),
        "created_at": stream.get("created_at"),
        "score": score,
    }


def _canonical_search_cache_key(
    client: Any,
    engine_query: str,
    limit: int,
    offset: int,
    filters: Optional[Dict[str, list]],
    sort_clause: Optional[List[Dict[str, str]]],
) -> Tuple[Any, ...]:
    """Deterministic cache key for public dataset search/browse queries."""
    if type(client).__name__ == "GlobusSearchClient":
        client_scope: Any = (
            "globus",
            getattr(client, "index_id", ""),
            bool(getattr(client, "test_mode", False)),
        )
    else:
        client_scope = (type(client).__name__, id(client))

    norm_filters = (
        tuple(
            (str(k), tuple(sorted(str(v) for v in (vals or []))))
            for k, vals in sorted(filters.items())
        )
        if filters
        else ()
    )
    norm_sort = (
        tuple((str(c.get("field_name") or ""), str(c.get("order") or "")) for c in sort_clause)
        if sort_clause
        else ()
    )
    return ("search", client_scope, engine_query.strip(), norm_filters, norm_sort, int(offset), int(limit))


def _load_fallback_public_datasets(store: Any, limit: int) -> List[Dict[str, Any]]:
    """Load newest published public records for DynamoDB fallback search.

    Uses the projected scan (omitting 15KB embeddings & profiles) and caches
    the filtered public corpus in ``read_cache`` for real ``SubmissionStore``
    instances so a Globus Search outage does not trigger a full-table scan on
    every incoming learner request.
    """
    cache_key = None
    if hasattr(store, "_cache_scope"):
        cache_key = ("fallback_corpus", store._cache_scope(), int(limit))
        cached = get_cached_search(cache_key)
        if cached is not None:
            return cached

    if hasattr(store, "list_public_search_candidates"):
        all_submissions = store.list_public_search_candidates(limit=limit)
    else:
        all_submissions = store.list_all(limit=limit)

    public_newest = [
        record
        for record in _newest_published_per_dataset(all_submissions)
        if _is_public_dataset(record)
    ]
    if cache_key is not None:
        set_cached_search(cache_key, public_newest)
    return public_newest


def _hydrate_search_covers(results: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Batch-attach cover photo thumbnails to dataset search results via one store read.

    Always produces fresh shallow copies so cached search payloads are never
    mutated and presigned S3 URLs are freshly signed per response.
    """
    source_ids = [
        str(r["source_id"])
        for r in results
        if isinstance(r, dict)
        and r.get("source_id")
        and r.get("type", "dataset") == "dataset"
    ]
    if not source_ids:
        return results
    try:
        from v2.covers import build_cover_photo_view

        covers = get_store().get_covers(source_ids)
    except Exception:
        logger.debug("Cover hydration for search results failed", exc_info=True)
        return results

    if not covers:
        return results

    hydrated: List[Dict[str, Any]] = []
    for row in results:
        sid = row.get("source_id") if isinstance(row, dict) else None
        cover = covers.get(str(sid)) if sid else None
        view = build_cover_photo_view(cover, str(sid), search_only=True) if cover else None
        if view:
            copy_row = dict(row)
            copy_row["cover_photo"] = view
            hydrated.append(copy_row)
        else:
            hydrated.append(row)
    return hydrated


def search_datasets(
    query: str,
    limit: int = 20,
    offset: int = 0,
    filters: Optional[Dict[str, list]] = None,
    sort: Optional[str] = None,
) -> Dict[str, Any]:
    """Search across all datasets, returning results and facets.

    An empty ``query`` is a browse request: every published dataset matches and
    the ordering comes entirely from ``sort``.

    Tries Globus Search faceted_search first (with bounded public-only TTL
    caching for repeated browse/query traffic). Falls back to local DynamoDB
    projected scan if Globus Search is unavailable. The fallback only returns
    published public datasets and does not support facets or filters.
    """
    browsing = not (query or "").strip()
    engine_query = BROWSE_QUERY if browsing else query
    sort_clause = resolve_sort(sort)

    # Try Globus Search first (faceted)
    try:
        from v2.search_client import get_search_client
        client = get_search_client()
        cache_key = _canonical_search_cache_key(
            client, engine_query, limit, offset, filters, sort_clause
        )
        cached = get_cached_search(cache_key)
        if cached is not None:
            return {
                **cached,
                "results": _hydrate_search_covers(cached.get("results", [])),
            }

        result = client.faceted_search(
            engine_query, limit=limit, offset=offset, filters=filters,
            sort=sort_clause,
        )
        if result.get("success"):
            # For mock clients (no data ingested), fall through to DynamoDB
            # so dev/test can search SQLite records. For real Globus Search,
            # trust the result even when empty (e.g. offset past all results).
            if result.get("results") or not result.get("mock"):
                payload = {
                    "results": result.get("results", []),
                    "total": result.get("total", 0),
                    "facets": result.get("facets", {}),
                }
                set_cached_search(cache_key, payload)
                return {
                    **payload,
                    "results": _hydrate_search_covers(payload["results"]),
                }
        else:
            error = str(result.get("error") or "")
            # GlobusSearchClient returns a stringified SDK error, rather than
            # raising it or preserving a structured status code.
            status_match = re.search(r"(?<!\d)[45]\d{2}(?!\d)", error)
            if status_match and status_match.group()[0] == "4":
                raise HTTPException(502, "Globus Search rejected the query")
            logger.warning("Globus Search failed, falling back to local scan: %s", error)
    except HTTPException:
        raise
    except Exception:
        logger.warning("Globus Search unavailable, falling back to local scan", exc_info=True)

    # Fallback: local DynamoDB projected scan (no faceting), cached per TTL
    if filters:
        raise HTTPException(503, "Filtered search is unavailable while Globus Search is down")
    store = get_store()
    # A fixed ceiling: the router caps offset+limit, and scoring/sorting needs
    # the whole (bounded) candidate set, not just the first page's worth.
    public_datasets = _load_fallback_public_datasets(store, limit=SEARCH_MAX_DATASET_SCAN)

    results = []
    for record in public_datasets:
        # Defense-in-depth ACL parity with the Globus path.
        if not _is_public_dataset(record):
            continue
        if browsing:
            # No query terms to score against — every published dataset matches.
            results.append((0.0, record))
            continue
        text = _extract_searchable_text(record)
        score = _simple_match(text, query)
        if score > 0:
            results.append((score, record))

    if sort_clause is _MOST_VIEWED_SORT:
        # The store holds the live counter (plus any buffered pending views).
        store_scope = store._cache_scope() if hasattr(store, "_cache_scope") else None

        def _effective_views(rec: Dict[str, Any]) -> int:
            base = int(rec.get("view_count") or 0)
            if store_scope is None:
                return base
            return base + get_pending_views(
                store_scope, str(rec.get("source_id") or ""), str(rec.get("version") or "")
            )

        results.sort(
            key=lambda x: (_effective_views(x[1]), _record_recency(x[1])),
            reverse=True,
        )
    elif browsing or sort_clause is _RECENCY_SORT:
        results.sort(key=lambda x: _record_recency(x[1]), reverse=True)
    else:
        results.sort(key=lambda x: x[0], reverse=True)
    total = len(results)
    page = results[offset:offset + limit]

    return {
        "results": _hydrate_search_covers([_format_dataset_result(r, s) for s, r in page]),
        "total": total,
        "facets": {},
    }


def _stream_visible_to_auth(stream: Dict[str, Any], auth: Optional[Any]) -> bool:
    if not auth:
        return False
    from v2.app.auth import is_curator

    if is_curator(auth):
        return True
    owner_id = stream.get("user_id")
    return bool(owner_id and owner_id == auth.user_id)


def search_streams(
    query: str,
    limit: int = 20,
    auth: Optional[Any] = None,
) -> List[Dict[str, Any]]:
    """Search across streams visible to the current caller."""
    # Streams are owner/curator-only (_stream_visible_to_auth always returns
    # False for anonymous callers), so skip the full-table streams scan entirely
    # on unauthenticated searches.
    if not auth:
        return []
    stream_store = get_stream_store()
    all_streams = stream_store.list_all(limit=max(limit, SEARCH_MAX_STREAM_SCAN))

    results = []
    for stream in all_streams:
        if not _stream_visible_to_auth(stream, auth):
            continue
        text = _extract_stream_text(stream)
        score = _simple_match(text, query)
        if score > 0:
            results.append((score, stream))

    results.sort(key=lambda x: x[0], reverse=True)

    return [_format_stream_result(r, s) for s, r in results[:limit]]


# ---------------------------------------------------------------------------
# Semantic search (vectors + cosine over the S3 snapshot)
# ---------------------------------------------------------------------------

def search_semantic(query: str, limit: int = 20) -> Dict[str, Any]:
    """Embed the query and return top-k datasets by cosine similarity.

    Reads from the pre-built embedding snapshot (S3 in prod, filesystem in dev).
    Returns {"available": False, ...} when no snapshot has been built yet so
    callers can fall back cleanly.
    """
    from v2.embedding_snapshot import load_snapshot
    from v2.embeddings import EmbeddingError, embed_text

    snapshot = load_snapshot()
    if snapshot is None or snapshot.count == 0:
        return {
            "available": False,
            "reason": "No embedding snapshot found. Run `mdf admin rebuild-embeddings`.",
            "results": [],
            "total": 0,
        }

    try:
        query_vec = embed_text(query)
    except EmbeddingError:
        logger.warning("Semantic search query embedding failed", exc_info=True)
        return {
            "available": False,
            "reason": "Semantic search is temporarily unavailable.",
            "results": [],
            "total": 0,
        }

    scores = _cosine_scores(query_vec, snapshot.vectors)
    ranked = sorted(enumerate(scores), key=lambda ix: ix[1], reverse=True)

    results = []
    for idx, score in ranked[: max(1, limit)]:
        row = snapshot.rows[idx]
        description = row.get("description") or ""
        results.append({
            "type": "dataset",
            "source_id": row.get("source_id"),
            "version": row.get("version"),
            "title": row.get("title"),
            "authors": row.get("authors") or [],
            "keywords": row.get("keywords") or [],
            "description": description[:300] if len(description) > 300 else description,
            "publication_year": row.get("publication_year"),
            "organization": row.get("organization"),
            "doi": row.get("doi"),
            "score": float(score),
        })

    return {
        "available": True,
        "query": query,
        "model": snapshot.model,
        "snapshot_built_at": snapshot.built_at,
        "snapshot_count": snapshot.count,
        "total": len(results),
        "results": _hydrate_search_covers(results),
    }


def find_similar_by_embedding(source_id: str, limit: int = 10) -> Dict[str, Any]:
    """Top-k nearest neighbors of `source_id` from the embedding snapshot.

    Used by the dataset detail page to recommend "you might also like" rows.
    Reads only the in-memory cached snapshot — no OpenAI call needed since the
    anchor's vector is already part of the snapshot.
    """
    from v2.embedding_snapshot import load_snapshot

    snapshot = load_snapshot()
    if snapshot is None or snapshot.count == 0:
        return {
            "available": False,
            "reason": "No embedding snapshot found. Run `mdf admin rebuild-embeddings`.",
            "source_id": source_id,
            "results": [],
            "total": 0,
        }

    anchor_idx: Optional[int] = None
    for idx, row in enumerate(snapshot.rows):
        if row.get("source_id") == source_id:
            anchor_idx = idx
            break

    if anchor_idx is None:
        return {
            "available": True,
            "reason": (
                f"Dataset '{source_id}' is not in the current snapshot — it may "
                "be unpublished, superseded, or missing an embedding."
            ),
            "source_id": source_id,
            "results": [],
            "total": 0,
            "snapshot_built_at": snapshot.built_at,
        }

    matrix = snapshot.vectors
    try:
        import numpy as np

        if hasattr(matrix, "shape"):
            anchor_vec = matrix[anchor_idx].tolist()
        else:
            anchor_vec = list(matrix[anchor_idx])
    except ImportError:
        anchor_vec = list(matrix[anchor_idx])

    scores = _cosine_scores(anchor_vec, matrix)

    ranked = sorted(enumerate(scores), key=lambda ix: ix[1], reverse=True)

    results: List[Dict[str, Any]] = []
    for idx, score in ranked:
        if idx == anchor_idx:
            continue
        row = snapshot.rows[idx]
        description = row.get("description") or ""
        results.append({
            "type": "dataset",
            "source_id": row.get("source_id"),
            "version": row.get("version"),
            "title": row.get("title"),
            "authors": row.get("authors") or [],
            "keywords": row.get("keywords") or [],
            "description": description[:300] if len(description) > 300 else description,
            "publication_year": row.get("publication_year"),
            "organization": row.get("organization"),
            "doi": row.get("doi"),
            "score": float(score),
        })
        if len(results) >= max(1, limit):
            break

    return {
        "available": True,
        "source_id": source_id,
        "model": snapshot.model,
        "snapshot_built_at": snapshot.built_at,
        "snapshot_count": snapshot.count,
        "total": len(results),
        "results": results,
    }


def _cosine_scores(query_vec: List[float], matrix: Any) -> List[float]:
    """Cosine similarity between the query vector and each row of `matrix`.

    `matrix` is a numpy 2-D array when numpy is available (normal case), and a
    list[list[float]] as a fallback. Shapes are trusted — the snapshot loader
    already validates dimensions.
    """
    try:
        import numpy as np

        q = np.asarray(query_vec, dtype="float32")
        q_norm = float(np.linalg.norm(q))
        if q_norm == 0.0:
            return [0.0] * (matrix.shape[0] if hasattr(matrix, "shape") else len(matrix))

        if not hasattr(matrix, "shape"):
            matrix = np.asarray(matrix, dtype="float32")

        row_norms = np.linalg.norm(matrix, axis=1)
        dots = matrix @ q
        with np.errstate(divide="ignore", invalid="ignore"):
            scores = dots / (row_norms * q_norm)
        scores = np.nan_to_num(scores, nan=0.0)
        return scores.astype("float32").tolist()
    except ImportError:
        # Pure-Python fallback (slow — ok for dev with a handful of vectors)
        q_norm = math.sqrt(sum(x * x for x in query_vec)) or 1.0
        out = []
        for row in matrix:
            dot = 0.0
            rn = 0.0
            for a, b in zip(query_vec, row):
                dot += a * b
                rn += b * b
            denom = (math.sqrt(rn) or 1.0) * q_norm
            out.append(dot / denom)
        return out


# ---------------------------------------------------------------------------
# Author linking (in-memory index rebuilt on demand)
# ---------------------------------------------------------------------------

_author_index_lock = threading.Lock()
_cached_author_index: Optional[Dict[str, Any]] = None
_cached_author_index_at = 0.0


def normalize_author_key(author: Dict[str, Any]) -> Optional[str]:
    """Collapse a raw author dict to a comparable key.

    Preference order:
    1. ORCID (stripped of URL prefix) — `orcid:0000-0002-...`
    2. "family, given" lowercased — `name:smith, jane`
    3. raw name lowercased       — `name:jane smith`
    """
    if not author:
        return None
    orcid = (author.get("orcid") or "").strip()
    if orcid:
        orcid = orcid.replace("https://orcid.org/", "").replace("http://orcid.org/", "")
        return f"orcid:{orcid.lower()}"

    family = (author.get("family_name") or "").strip().lower()
    given = (author.get("given_name") or "").strip().lower()
    if family and given:
        return f"name:{family}, {given}"

    name = (author.get("name") or "").strip().lower()
    if name:
        return f"name:{name}"
    return None


def _author_keys_for_record(record: Dict[str, Any]) -> List[str]:
    meta = parse_metadata(record)
    keys = []
    for author in meta.authors:
        key = normalize_author_key(author.model_dump())
        if key:
            keys.append(key)
    return keys


def build_author_index(limit: int = 100000) -> Dict[str, Any]:
    """Scan published, publicly visible submissions into an author_key -> [row...] index.

    The index is a single process-wide cache shared by every caller of
    ``GET /datasets/{id}/related``, an endpoint that serves anonymous requests —
    so a restricted dataset in here is a leak to everyone, not just to whoever
    triggered the rebuild. Published is therefore not sufficient:
    ``dataset_is_public`` gates entry, exactly as it does for the local search
    fallback and the Globus index's ``visible_to``.
    """
    store = get_store()
    if hasattr(store, "list_public_search_candidates"):
        all_subs = store.list_public_search_candidates(limit=limit)
    else:
        all_subs = store.list_all(limit=limit)

    author_to_rows: Dict[str, List[Dict[str, Any]]] = {}
    source_to_authors: Dict[str, List[str]] = {}

    for record in all_subs:
        if record.get("status") != "published":
            continue
        if not dataset_is_public(record):
            continue
        if dataset_mdata_dict(record).get("latest") is False:
            continue

        meta = parse_metadata(record)
        keys = []
        for author in meta.authors:
            key = normalize_author_key(author.model_dump())
            if key:
                keys.append(key)
        if not keys:
            continue

        source_id = record.get("source_id")
        if source_id:
            source_to_authors[source_id] = keys

        row = {
            "source_id": source_id,
            "version": record.get("version"),
            "title": meta.title,
            "authors": [a.name for a in meta.authors],
            "publication_year": meta.publication_year,
            "organization": record.get("organization"),
            "doi": record.get("doi") or record.get("dataset_doi"),
        }
        for key in keys:
            author_to_rows.setdefault(key, []).append(row)

    return {
        "author_to_rows": author_to_rows,
        "source_to_authors": source_to_authors,
        "counts": {
            "datasets": len(source_to_authors),
            "authors": len(author_to_rows),
        },
    }


def get_author_index(force_rebuild: bool = False) -> Dict[str, Any]:
    global _cached_author_index, _cached_author_index_at
    with _author_index_lock:
        ttl = _env_int("AUTHOR_INDEX_TTL_SECONDS", 600, minimum=0)
        if (_cached_author_index is None or force_rebuild
                or time.monotonic() - _cached_author_index_at >= ttl):
            _cached_author_index = build_author_index()
            _cached_author_index_at = time.monotonic()
        return _cached_author_index


def invalidate_author_index() -> None:
    global _cached_author_index, _cached_author_index_at
    with _author_index_lock:
        _cached_author_index = None
        _cached_author_index_at = 0.0


def find_related_by_author(source_id: str, limit: int = 20) -> Dict[str, Any]:
    """Return datasets that share at least one author with `source_id`."""
    index = get_author_index()
    author_keys = index["source_to_authors"].get(source_id) or []
    if not author_keys:
        return {"source_id": source_id, "authors": [], "results": [], "total": 0}

    seen: set = {source_id}
    results: List[Dict[str, Any]] = []
    shared_by_source: Dict[str, int] = {}

    for key in author_keys:
        for row in index["author_to_rows"].get(key, []):
            sid = row.get("source_id")
            if not sid or sid == source_id:
                continue
            shared_by_source[sid] = shared_by_source.get(sid, 0) + 1
            if sid in seen:
                continue
            seen.add(sid)
            results.append(dict(row))

    for row in results:
        row["shared_authors"] = shared_by_source.get(row.get("source_id"), 0)

    results.sort(key=lambda r: (-r["shared_authors"], r.get("title") or ""))

    return {
        "source_id": source_id,
        "authors": author_keys,
        "total": len(results),
        "results": results[:limit],
    }


# ---------------------------------------------------------------------------
# Unified entry point
# ---------------------------------------------------------------------------

def search_all(
    query: str,
    include_datasets: bool = True,
    include_streams: bool = True,
    limit: int = 20,
    offset: int = 0,
    filters: Optional[Dict[str, list]] = None,
    sort: Optional[str] = None,
    auth: Optional[Any] = None,
) -> Dict[str, Any]:
    """Search across datasets and streams, with faceted results.

    An empty ``query`` browses: it returns every published dataset ordered by
    ``sort`` (newest first by default) in the same shape as a keyword search.
    """
    results = []
    facets: Dict[str, Any] = {}
    total = 0
    browsing = not (query or "").strip()

    if include_datasets:
        ds = search_datasets(query, limit=limit, offset=offset, filters=filters, sort=sort)
        results.extend(ds["results"])
        facets = ds.get("facets", {})
        total += ds.get("total", 0)

    if include_streams and not browsing:
        # Browse has no query terms for _simple_match to score streams against,
        # and streams are owner/curator-only, so browsing stays datasets-only.
        streams = search_streams(query, limit=limit, auth=auth)
        results.extend(streams)

    if not browsing and resolve_sort(sort) is None:
        # Relevance: re-rank the merged dataset+stream list by score. Any other
        # strategy already came back ordered, so re-sorting would undo it.
        results.sort(key=lambda x: x.get("score", 0), reverse=True)

    return {
        "query": query,
        "total": total,
        "offset": offset,
        "limit": limit,
        "results": results[:limit],
        "facets": facets,
    }
