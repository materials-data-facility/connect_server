"""Bounded, public-only in-process read cache and coalesced view-counter buffer.

Designed for warm AWS Lambda containers serving high-concurrency read/discovery
workloads (thousands of learners browsing ``/search``, ``/card``, ``/detail``,
``/citation``, ``/versions``, ``/preview``) while keeping DynamoDB, Globus
Search, and S3 read/write costs minimal.

Security & correctness invariants:
- **Public + published ONLY**: Every record, version list, legacy alias, card,
  citation, and profile stored here MUST satisfy ``is_public_published_record``
  (``status == "published"`` and ``acl == ["public"]``; fail-closed on
  unreadable or restricted ACLs). Private, restricted, pending, approved,
  rejected, withdrawn, deleted, and caller-specific records NEVER enter any
  shared cache.
- **Strictly bounded memory**: Every cache tier uses an ``OrderedDict`` LRU
  with an explicit ``maxsize`` cap and monotonic TTL expiration.
- **Immediate write-time invalidation**: Store mutations call
  ``invalidate_source(source_id)`` (and ``invalidate_search()``) so edits,
  approvals, ACL restrictions, withdrawals, and deletions take effect
  immediately, and record ``source_id`` in a short read-your-own-writes window
  so follow-up DynamoDB reads use ``ConsistentRead=True``.
- **Defensive cloning**: Cached dicts/lists are cloned on write and on read so
  callers mutating returned structures can never corrupt shared cache entries.
- **Coalesced view counting**: ``record_view`` buffers ``view_count`` increments
  in a bounded map and flushes via atomic ``ADD`` on count threshold, age
  interval, buffer pressure, process exit, or explicit ``flush_pending_views``.
"""

from __future__ import annotations

import atexit
import hashlib
import json
import logging
import os
import threading
import time
from collections import OrderedDict
from decimal import Decimal
from typing import Any, Callable, Dict, Hashable, List, Optional, Set, Tuple

from v2.submission_utils import resolve_record_acl

logger = logging.getLogger(__name__)


def _env_int(name: str, default: int, minimum: int = 0) -> int:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        return max(minimum, int(raw))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float, minimum: float = 0.0) -> float:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        return max(minimum, float(raw))
    except (TypeError, ValueError):
        return default


# Default TTLs (seconds). Setting an env var to 0 disables that cache tier.
DEFAULT_READ_CACHE_TTL_SECONDS = 60.0
DEFAULT_IMMUTABLE_TTL_SECONDS = 300.0
DEFAULT_ARTIFACT_TTL_SECONDS = 300.0
DEFAULT_SEARCH_CACHE_TTL_SECONDS = 60.0
DEFAULT_READ_YOUR_WRITES_SECONDS = 10.0

# Default size caps (strict memory ceilings per Lambda container).
DEFAULT_SUBMISSION_MAXSIZE = 2048
DEFAULT_VERSIONS_MAXSIZE = 2048
DEFAULT_PUBLIC_VERSIONS_MAXSIZE = 2048
DEFAULT_LEGACY_MAXSIZE = 512
DEFAULT_ARTIFACT_MAXSIZE = 4096
DEFAULT_SEARCH_MAXSIZE = 256
DEFAULT_RECENT_MUTATIONS_MAXSIZE = 512

# View-counter coalescing defaults (1,000 views -> ~4-5 DynamoDB writes).
DEFAULT_VIEW_FLUSH_THRESHOLD = 200
DEFAULT_VIEW_FLUSH_INTERVAL_SECONDS = 30.0
DEFAULT_VIEW_BUFFER_MAX_ENTRIES = 2048


def _clone(value: Any) -> Any:
    """Fast defensive copy for JSON-shaped dicts/lists/tuples/primitives."""
    if isinstance(value, dict):
        return {k: _clone(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_clone(v) for v in value]
    if isinstance(value, tuple):
        return tuple(_clone(v) for v in value)
    return value


def _json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        as_int = int(value)
        return as_int if as_int == value else float(value)
    return str(value)


def _has_strict_public_acl(record: Any) -> bool:
    if not isinstance(record, dict):
        return False
    try:
        acl = resolve_record_acl(record)
    except Exception:
        return False
    return isinstance(acl, list) and acl == ["public"]


def is_public_published_record(record: Any) -> bool:
    """Return True ONLY when ``record`` is published and strictly public.

    Fails closed on any malformed, missing, mixed, or restricted ACL.
    Non-published statuses (pending_curation, approved, rejected, withdrawn,
    deleted, draft, None) always return False.
    """
    if not isinstance(record, dict):
        return False
    if record.get("status") != "published":
        return False
    return _has_strict_public_acl(record)


def extract_safe_public_published_versions(records: Any) -> Optional[List[Dict[str, Any]]]:
    """Return the strictly public+published subset of ``records``, or None if unsafe.

    Safe to cache for anonymous (``auth is None``) reads ONLY when:
    1. ``records`` is a non-empty list,
    2. EVERY record in ``records`` has a strictly public ACL (if ANY version —
       even an unpublished pending update — carries a restricted or unreadable
       ACL, fail closed and return None so nothing is cached),
    3. At least one version is ``published`` and strictly public.

    Unpublished versions (e.g. an in-flight ``pending_curation`` update) are
    STRIPPED and NEVER stored in any shared cache.
    """
    if not isinstance(records, list) or not records:
        return None
    for item in records:
        if not _has_strict_public_acl(item):
            return None
    public_published = [item for item in records if is_public_published_record(item)]
    return public_published if public_published else None


def are_all_public_published(records: Any) -> bool:
    """True when ``records`` is a non-empty list of strictly public published rows."""
    if not isinstance(records, list) or not records:
        return False
    return all(is_public_published_record(r) for r in records)


def _hash_blob(value: Any) -> str:
    if value is None or value == "":
        return ""
    if isinstance(value, str):
        raw = value.encode("utf-8", errors="replace")
    elif isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
    else:
        raw = json.dumps(value, sort_keys=True, separators=(",", ":"), default=_json_default).encode(
            "utf-8", errors="replace"
        )
    return hashlib.blake2b(raw, digest_size=8).hexdigest()


def record_fingerprint(record: Dict[str, Any]) -> str:
    """Fast deterministic content fingerprint for a dataset record.

    Incorporates identity, lifecycle, timestamps, file totals, DOI, and fast
    BLAKE2b digests of ``dataset_mdata``, ``dataset_profile``, and
    ``link_health`` so even in-place edits without timestamp bumps produce a
    distinct fingerprint. Deliberately excludes ``view_count`` /
    ``download_count`` because cards, citations, and previews do not render
    counters.
    """
    parts = (
        str(record.get("source_id") or ""),
        str(record.get("version") or ""),
        str(record.get("status") or ""),
        str(record.get("organization") or ""),
        str(record.get("doi") or ""),
        str(record.get("dataset_doi") or ""),
        str(record.get("root_version") or ""),
        str(record.get("previous_version") or ""),
        str(record.get("file_count") if record.get("file_count") is not None else ""),
        str(record.get("total_bytes") if record.get("total_bytes") is not None else ""),
        str(record.get("created_at") or ""),
        str(record.get("updated_at") or ""),
        str(record.get("metadata_updated_at") or ""),
        str(record.get("link_health_checked_at") or ""),
        _hash_blob(record.get("dataset_mdata")),
        _hash_blob(record.get("dataset_profile")),
        _hash_blob(record.get("link_health")),
    )
    return hashlib.blake2b("\x1f".join(parts).encode("utf-8"), digest_size=12).hexdigest()


def compute_record_etag(record: Dict[str, Any], *, variant: str = "") -> str:
    """Deterministic quoted HTTP ETag for a dataset record + response variant."""
    material = f"{variant}\x1f{record_fingerprint(record)}"
    digest = hashlib.sha256(material.encode("utf-8")).hexdigest()[:24]
    return f'"{digest}"'


def compute_payload_etag(payload: Any, *, prefix: str = "") -> str:
    """Deterministic quoted HTTP ETag for any JSON-serializable payload."""
    encoded = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), default=_json_default
    ).encode("utf-8", errors="replace")
    hasher = hashlib.sha256()
    if prefix:
        hasher.update(prefix.encode("utf-8"))
        hasher.update(b"\x1f")
    hasher.update(encoded)
    return f'"{hasher.hexdigest()[:24]}"'


class _BoundedTTLCache:
    """Thread-safe bounded LRU cache with per-entry monotonic TTL expiration."""

    def __init__(self, *, maxsize: int, default_ttl: float, name: str):
        self.name = name
        self._maxsize = max(0, int(maxsize))
        self._default_ttl = max(0.0, float(default_ttl))
        self._lock = threading.RLock()
        self._data: OrderedDict[Hashable, Tuple[float, Any]] = OrderedDict()
        self._hits = 0
        self._misses = 0
        self._evictions = 0
        self._expirations = 0
        self._on_remove: Optional[Callable[[Hashable], None]] = None

    def set_remove_hook(self, hook: Optional[Callable[[Hashable], None]]) -> None:
        with self._lock:
            self._on_remove = hook

    def _notify_removed(self, key: Hashable) -> None:
        if self._on_remove is not None:
            try:
                self._on_remove(key)
            except Exception:
                pass

    def get(self, key: Hashable, *, clone: bool = True) -> Tuple[bool, Any]:
        now = time.monotonic()
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                self._misses += 1
                return False, None
            expires_at, value = entry
            if now >= expires_at:
                self._data.pop(key, None)
                self._expirations += 1
                self._misses += 1
                self._notify_removed(key)
                return False, None
            self._data.move_to_end(key)
            self._hits += 1
            return True, (_clone(value) if clone else value)

    def set(
        self,
        key: Hashable,
        value: Any,
        *,
        ttl_seconds: Optional[float] = None,
        clone: bool = True,
    ) -> bool:
        ttl = self._default_ttl if ttl_seconds is None else float(ttl_seconds)
        if ttl <= 0.0 or self._maxsize <= 0:
            return False
        stored = _clone(value) if clone else value
        expires_at = time.monotonic() + ttl
        with self._lock:
            self._data[key] = (expires_at, stored)
            self._data.move_to_end(key)
            while len(self._data) > self._maxsize:
                old_key, _ = self._data.popitem(last=False)
                self._evictions += 1
                self._notify_removed(old_key)
        return True

    def delete(self, key: Hashable) -> bool:
        with self._lock:
            removed = self._data.pop(key, None)
            if removed is not None:
                self._notify_removed(key)
                return True
            return False

    def clear(self) -> None:
        with self._lock:
            keys = list(self._data.keys())
            self._data.clear()
            for key in keys:
                self._notify_removed(key)

    def stats(self) -> Dict[str, int]:
        with self._lock:
            return {
                "size": len(self._data),
                "maxsize": self._maxsize,
                "hits": self._hits,
                "misses": self._misses,
                "evictions": self._evictions,
                "expirations": self._expirations,
            }

    def reset_stats(self) -> None:
        with self._lock:
            self._hits = 0
            self._misses = 0
            self._evictions = 0
            self._expirations = 0


class _SourceIndexedCache:
    """Bounded TTL/LRU cache with an O(1) secondary index by ``source_id``."""

    def __init__(self, *, maxsize: int, default_ttl: float, name: str):
        self._cache = _BoundedTTLCache(maxsize=maxsize, default_ttl=default_ttl, name=name)
        self._index_lock = threading.RLock()
        self._source_to_keys: Dict[str, Set[Hashable]] = {}
        self._key_to_source: Dict[Hashable, str] = {}
        self._cache.set_remove_hook(self._unlink_key)

    def _unlink_key(self, key: Hashable) -> None:
        with self._index_lock:
            source_id = self._key_to_source.pop(key, None)
            if source_id is not None:
                bucket = self._source_to_keys.get(source_id)
                if bucket is not None:
                    bucket.discard(key)
                    if not bucket:
                        self._source_to_keys.pop(source_id, None)

    def get(self, key: Hashable, *, clone: bool = True) -> Tuple[bool, Any]:
        return self._cache.get(key, clone=clone)

    def set(
        self,
        key: Hashable,
        value: Any,
        *,
        source_id: str,
        ttl_seconds: Optional[float] = None,
        clone: bool = True,
    ) -> bool:
        if not source_id:
            return False
        stored = self._cache.set(key, value, ttl_seconds=ttl_seconds, clone=clone)
        if stored:
            with self._index_lock:
                prev_source = self._key_to_source.get(key)
                if prev_source and prev_source != source_id:
                    old_bucket = self._source_to_keys.get(prev_source)
                    if old_bucket is not None:
                        old_bucket.discard(key)
                        if not old_bucket:
                            self._source_to_keys.pop(prev_source, None)
                self._key_to_source[key] = source_id
                self._source_to_keys.setdefault(source_id, set()).add(key)
        return stored

    def invalidate_source(self, source_id: str) -> int:
        if not source_id:
            return 0
        with self._index_lock:
            keys = list(self._source_to_keys.get(source_id, ()))
        removed = 0
        for key in keys:
            if self._cache.delete(key):
                removed += 1
        return removed

    def delete(self, key: Hashable) -> bool:
        return self._cache.delete(key)

    def clear(self) -> None:
        self._cache.clear()
        with self._index_lock:
            self._source_to_keys.clear()
            self._key_to_source.clear()

    def stats(self) -> Dict[str, int]:
        return self._cache.stats()

    def reset_stats(self) -> None:
        self._cache.reset_stats()


# ---------------------------------------------------------------------------
# Process-local cache singletons (bounded, TTL-enforced)
# ---------------------------------------------------------------------------

def _read_cache_ttl() -> float:
    return _env_float("READ_CACHE_TTL_SECONDS", DEFAULT_READ_CACHE_TTL_SECONDS)


def _immutable_cache_ttl() -> float:
    return _env_float("READ_CACHE_IMMUTABLE_TTL_SECONDS", DEFAULT_IMMUTABLE_TTL_SECONDS)


def _artifact_cache_ttl() -> float:
    return _env_float("READ_CACHE_ARTIFACT_TTL_SECONDS", DEFAULT_ARTIFACT_TTL_SECONDS)


def _search_cache_ttl() -> float:
    return _env_float("SEARCH_CACHE_TTL_SECONDS", DEFAULT_SEARCH_CACHE_TTL_SECONDS)


def _read_your_writes_window() -> float:
    return _env_float("READ_YOUR_WRITES_WINDOW_SECONDS", DEFAULT_READ_YOUR_WRITES_SECONDS)


_submission_cache = _SourceIndexedCache(
    maxsize=_env_int("READ_CACHE_SUBMISSION_MAXSIZE", DEFAULT_SUBMISSION_MAXSIZE),
    default_ttl=_immutable_cache_ttl(),
    name="submissions",
)
_versions_cache = _SourceIndexedCache(
    maxsize=_env_int("READ_CACHE_VERSIONS_MAXSIZE", DEFAULT_VERSIONS_MAXSIZE),
    default_ttl=_read_cache_ttl(),
    name="versions",
)
_public_versions_cache = _SourceIndexedCache(
    maxsize=_env_int(
        "READ_CACHE_PUBLIC_VERSIONS_MAXSIZE", DEFAULT_PUBLIC_VERSIONS_MAXSIZE
    ),
    default_ttl=_read_cache_ttl(),
    name="public_versions",
)
_legacy_cache = _SourceIndexedCache(
    maxsize=_env_int("READ_CACHE_LEGACY_MAXSIZE", DEFAULT_LEGACY_MAXSIZE),
    default_ttl=_immutable_cache_ttl(),
    name="legacy",
)
_artifact_cache = _SourceIndexedCache(
    maxsize=_env_int("READ_CACHE_ARTIFACT_MAXSIZE", DEFAULT_ARTIFACT_MAXSIZE),
    default_ttl=_artifact_cache_ttl(),
    name="artifacts",
)
_search_cache = _BoundedTTLCache(
    maxsize=_env_int("SEARCH_CACHE_MAXSIZE", DEFAULT_SEARCH_MAXSIZE),
    default_ttl=_search_cache_ttl(),
    name="search",
)

# Short-lived tracker of recently mutated source_ids so DynamoDB cold reads
# immediately following a write use ConsistentRead=True while steady-state
# public reads use Eventually Consistent reads (half the RCU cost).
_recent_mutations_lock = threading.RLock()
_recent_mutations: OrderedDict[str, float] = OrderedDict()
_RECENT_MUTATIONS_MAXSIZE = _env_int(
    "READ_YOUR_WRITES_MAXSIZE", DEFAULT_RECENT_MUTATIONS_MAXSIZE, minimum=1
)


def mark_source_mutated(source_id: str) -> None:
    """Record ``source_id`` as recently mutated for read-your-own-write consistency."""
    if not source_id:
        return
    window = _read_your_writes_window()
    if window <= 0.0:
        return
    expires_at = time.monotonic() + window
    with _recent_mutations_lock:
        _recent_mutations[source_id] = expires_at
        _recent_mutations.move_to_end(source_id)
        while len(_recent_mutations) > _RECENT_MUTATIONS_MAXSIZE:
            _recent_mutations.popitem(last=False)


def was_recently_mutated(source_id: str) -> bool:
    """True if ``source_id`` was mutated within the read-your-own-write window."""
    if not source_id:
        return False
    now = time.monotonic()
    with _recent_mutations_lock:
        expires_at = _recent_mutations.get(source_id)
        if expires_at is None:
            return False
        if now >= expires_at:
            _recent_mutations.pop(source_id, None)
            return False
        return True


# ---------------------------------------------------------------------------
# Public store-layer cache helpers
# ---------------------------------------------------------------------------

def get_cached_submission(
    store_scope: Hashable, source_id: str, version: str
) -> Optional[Dict[str, Any]]:
    """Fetch a cached public+published pinned version, or None on miss."""
    if _immutable_cache_ttl() <= 0.0:
        return None
    hit, value = _submission_cache.get((store_scope, source_id, version))
    if hit:
        return value
    # Secondary hit: if the full public versions list is cached, satisfy the
    # pinned lookup with zero DynamoDB reads.
    v_hit, versions = _versions_cache.get((store_scope, source_id), clone=False)
    if v_hit and isinstance(versions, list):
        for item in versions:
            if item.get("version") == version and is_public_published_record(item):
                return _clone(item)
    return None


def set_cached_submission(
    store_scope: Hashable,
    source_id: str,
    version: str,
    record: Dict[str, Any],
    *,
    ttl_seconds: Optional[float] = None,
) -> bool:
    """Cache a pinned version record ONLY if it is published and strictly public."""
    if not is_public_published_record(record):
        return False
    ttl = _immutable_cache_ttl() if ttl_seconds is None else ttl_seconds
    return _submission_cache.set(
        (store_scope, source_id, version),
        record,
        source_id=source_id,
        ttl_seconds=ttl,
    )


def get_cached_versions(
    store_scope: Hashable, source_id: str
) -> Optional[List[Dict[str, Any]]]:
    """Fetch a cached version list (only populated when all versions are public+published)."""
    if _read_cache_ttl() <= 0.0:
        return None
    hit, value = _versions_cache.get((store_scope, source_id))
    return value if hit else None


def set_cached_versions(
    store_scope: Hashable,
    source_id: str,
    versions: List[Dict[str, Any]],
    *,
    ttl_seconds: Optional[float] = None,
) -> bool:
    """Cache ``versions`` ONLY when non-empty and EVERY version is published + public."""
    if not are_all_public_published(versions):
        return False
    ttl = _read_cache_ttl() if ttl_seconds is None else ttl_seconds
    return _versions_cache.set(
        (store_scope, source_id),
        versions,
        source_id=source_id,
        ttl_seconds=ttl,
    )


def get_cached_public_versions(
    store_scope: Hashable, source_id: str
) -> Optional[List[Dict[str, Any]]]:
    """Fetch cached strictly public+published versions for anonymous (auth=None) reads."""
    if _read_cache_ttl() <= 0.0:
        return None
    hit, value = _versions_cache.get((store_scope, source_id))
    if hit:
        return value
    p_hit, p_value = _public_versions_cache.get((store_scope, source_id))
    return p_value if p_hit else None


def set_cached_public_versions(
    store_scope: Hashable,
    source_id: str,
    versions: List[Dict[str, Any]],
    *,
    ttl_seconds: Optional[float] = None,
) -> bool:
    """Cache ONLY the strictly public+published subset for anonymous reads.

    Refuses to cache if ANY version in ``versions`` has a restricted or
    unreadable ACL, and strips all unpublished versions before storing.
    """
    safe_subset = extract_safe_public_published_versions(versions)
    if not safe_subset:
        return False
    ttl = _read_cache_ttl() if ttl_seconds is None else ttl_seconds
    return _public_versions_cache.set(
        (store_scope, source_id),
        safe_subset,
        source_id=source_id,
        ttl_seconds=ttl,
    )


def get_cached_legacy(
    store_scope: Hashable, legacy_source_id: str
) -> Optional[Dict[str, Any]]:
    """Fetch a cached public+published legacy-ID target record, or None on miss."""
    if _immutable_cache_ttl() <= 0.0:
        return None
    hit, value = _legacy_cache.get((store_scope, legacy_source_id))
    return value if hit else None


def set_cached_legacy(
    store_scope: Hashable,
    legacy_source_id: str,
    record: Dict[str, Any],
    *,
    ttl_seconds: Optional[float] = None,
) -> bool:
    """Cache a legacy-ID mapping ONLY when the target record is published + public."""
    if not legacy_source_id or not is_public_published_record(record):
        return False
    canonical_id = str(record.get("source_id") or "")
    if not canonical_id:
        return False
    ttl = _immutable_cache_ttl() if ttl_seconds is None else ttl_seconds
    return _legacy_cache.set(
        (store_scope, legacy_source_id),
        record,
        source_id=canonical_id,
        ttl_seconds=ttl,
    )


# ---------------------------------------------------------------------------
# Derived public artifacts (cards, agent cards, citations, profiles, previews)
# ---------------------------------------------------------------------------

def get_cached_artifact(
    kind: str,
    source_id: str,
    version: str,
    fingerprint: str,
    variant: str = "",
) -> Optional[Any]:
    """Fetch a cached derived public artifact (card, citation, profile, etc.)."""
    if _artifact_cache_ttl() <= 0.0:
        return None
    hit, value = _artifact_cache.get((kind, source_id, version, fingerprint, variant))
    return value if hit else None


def set_cached_artifact(
    kind: str,
    record: Dict[str, Any],
    fingerprint: str,
    value: Any,
    *,
    variant: str = "",
    ttl_seconds: Optional[float] = None,
) -> bool:
    """Cache a derived artifact ONLY when ``record`` is published + strictly public."""
    if not is_public_published_record(record):
        return False
    source_id = str(record.get("source_id") or "")
    version = str(record.get("version") or "")
    if not source_id:
        return False
    ttl = _artifact_cache_ttl() if ttl_seconds is None else ttl_seconds
    return _artifact_cache.set(
        (kind, source_id, version, fingerprint, variant),
        value,
        source_id=source_id,
        ttl_seconds=ttl,
    )


def get_cached_public_preview(
    source_id: str,
    version: str,
    path: str,
    content_hash: str,
    variant: str = "",
) -> Optional[Any]:
    """Fetch a cached public file preview / listing profile."""
    if _artifact_cache_ttl() <= 0.0:
        return None
    hit, value = _artifact_cache.get(("preview", source_id, version, path, content_hash, variant))
    return value if hit else None


def set_cached_public_preview(
    source_id: str,
    version: str,
    path: str,
    content_hash: str,
    value: Any,
    *,
    is_public: bool,
    variant: str = "",
    ttl_seconds: Optional[float] = None,
) -> bool:
    """Cache a file preview / listing profile ONLY when ``is_public=True``."""
    if not is_public or not source_id:
        return False
    ttl = _artifact_cache_ttl() if ttl_seconds is None else ttl_seconds
    return _artifact_cache.set(
        ("preview", source_id, version, path, content_hash, variant),
        value,
        source_id=source_id,
        ttl_seconds=ttl,
    )


# ---------------------------------------------------------------------------
# Public search / browse / fallback corpus cache
# ---------------------------------------------------------------------------

def get_cached_search(key: Hashable) -> Optional[Any]:
    """Fetch a cached public search/browse result or fallback corpus."""
    if _search_cache_ttl() <= 0.0:
        return None
    hit, value = _search_cache.get(key)
    return value if hit else None


def set_cached_search(
    key: Hashable, value: Any, *, ttl_seconds: Optional[float] = None
) -> bool:
    """Store a public search/browse result or public-only fallback corpus."""
    ttl = _search_cache_ttl() if ttl_seconds is None else ttl_seconds
    return _search_cache.set(key, value, ttl_seconds=ttl)


# ---------------------------------------------------------------------------
# Explicit invalidation hooks
# ---------------------------------------------------------------------------

def _evict_legacy_alias_key(alias: str) -> None:
    if not alias:
        return
    with _legacy_cache._cache._lock:
        matching = [
            k for k in list(_legacy_cache._cache._data.keys())
            if isinstance(k, tuple) and len(k) == 2 and k[1] == alias
        ]
    for key in matching:
        _legacy_cache.delete(key)


def invalidate_source(source_id: str, *, legacy_source_id: Optional[str] = None) -> None:
    """Immediately evict all cached data for ``source_id`` across every tier.

    Also marks ``source_id`` in the read-your-own-write tracker so the next
    DynamoDB read uses ``ConsistentRead=True``.
    """
    if source_id:
        _submission_cache.invalidate_source(source_id)
        _versions_cache.invalidate_source(source_id)
        _public_versions_cache.invalidate_source(source_id)
        _legacy_cache.invalidate_source(source_id)
        _evict_legacy_alias_key(source_id)
        _artifact_cache.invalidate_source(source_id)
        mark_source_mutated(source_id)
    if legacy_source_id:
        _legacy_cache.invalidate_source(legacy_source_id)
        _evict_legacy_alias_key(legacy_source_id)


def invalidate_search() -> None:
    """Evict all cached public search/browse/facet and fallback corpus entries."""
    _search_cache.clear()


def clear_all(*, clear_pending_views: bool = True) -> None:
    """Clear every cache tier (and optionally pending view buffers) for tests."""
    _submission_cache.clear()
    _versions_cache.clear()
    _public_versions_cache.clear()
    _legacy_cache.clear()
    _artifact_cache.clear()
    _search_cache.clear()
    with _recent_mutations_lock:
        _recent_mutations.clear()
    if clear_pending_views:
        _view_buffer.clear()


# ---------------------------------------------------------------------------
# Coalesced in-memory view-counter buffer
# ---------------------------------------------------------------------------

def _bump_cached_counter(
    store_scope: Hashable,
    source_id: str,
    version: str,
    counter: str,
    delta: int,
) -> None:
    """Keep cached base records' counter in sync after an atomic DB increment.

    Avoids evicting hot public records (which would trigger unnecessary DynamoDB
    re-reads) while guaranteeing ``/stats`` and ``get_submission`` never see a
    counter drop after a coalesced flush.
    """
    if delta == 0:
        return
    sub_key = (store_scope, source_id, version)
    with _submission_cache._cache._lock:
        entry = _submission_cache._cache._data.get(sub_key)
        if entry is not None and isinstance(entry[1], dict):
            entry[1][counter] = int(entry[1].get(counter) or 0) + delta

    ver_key = (store_scope, source_id)
    for cache_obj in (_versions_cache, _public_versions_cache):
        with cache_obj._cache._lock:
            entry = cache_obj._cache._data.get(ver_key)
            if entry is not None and isinstance(entry[1], list):
                for item in entry[1]:
                    if isinstance(item, dict) and item.get("version") == version:
                        item[counter] = int(item.get(counter) or 0) + delta

    with _legacy_cache._cache._lock:
        with _legacy_cache._index_lock:
            legacy_keys = list(_legacy_cache._source_to_keys.get(source_id, ()))
        for lkey in legacy_keys:
            if isinstance(lkey, tuple) and len(lkey) == 2 and lkey[0] == store_scope:
                entry = _legacy_cache._cache._data.get(lkey)
                if (
                    entry is not None
                    and isinstance(entry[1], dict)
                    and entry[1].get("version") == version
                ):
                    entry[1][counter] = int(entry[1].get(counter) or 0) + delta


def bump_cached_counter(
    store_scope: Hashable,
    source_id: str,
    version: str,
    counter: str,
    delta: int = 1,
) -> None:
    """Public helper to update cached counter values after direct DB increments."""
    _bump_cached_counter(store_scope, source_id, version, counter, delta)


class _PendingViewEntry:
    __slots__ = ("store", "store_scope", "source_id", "version", "count", "first_at")

    def __init__(
        self,
        store: Any,
        store_scope: Hashable,
        source_id: str,
        version: str,
        count: int,
        first_at: float,
    ):
        self.store = store
        self.store_scope = store_scope
        self.source_id = source_id
        self.version = version
        self.count = count
        self.first_at = first_at


class _ViewCountBuffer:
    """Bounded, thread-safe coalescing buffer for ``view_count`` increments.

    Absorbs bursty page views on popular datasets in memory and flushes via
    single atomic ``ADD view_count :delta`` updates on count threshold, age
    interval, buffer capacity pressure, process exit, or explicit flush.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._pending: OrderedDict[Tuple[Hashable, str, str], _PendingViewEntry] = OrderedDict()
        self._flushed_writes = 0
        self._coalesced_views = 0

    @staticmethod
    def _threshold() -> int:
        return _env_int("VIEW_COUNT_FLUSH_THRESHOLD", DEFAULT_VIEW_FLUSH_THRESHOLD, minimum=1)

    @staticmethod
    def _interval() -> float:
        return _env_float(
            "VIEW_COUNT_FLUSH_INTERVAL_SECONDS", DEFAULT_VIEW_FLUSH_INTERVAL_SECONDS, minimum=0.0
        )

    @staticmethod
    def _maxsize() -> int:
        return _env_int(
            "VIEW_COUNT_BUFFER_MAX_ENTRIES", DEFAULT_VIEW_BUFFER_MAX_ENTRIES, minimum=1
        )

    def record(
        self,
        store: Any,
        store_scope: Hashable,
        source_id: str,
        version: str,
        delta: int = 1,
    ) -> int:
        """Buffer ``delta`` views; flush if threshold, age, or capacity triggers.

        Returns the number of DynamoDB/SQLite write operations executed (0 or more).
        """
        if delta <= 0:
            return 0
        threshold = self._threshold()
        interval = self._interval()
        maxsize = self._maxsize()

        # Threshold == 1 means immediate unbuffered mode.
        if threshold <= 1:
            self._write_delta(store, store_scope, source_id, version, delta)
            return 1

        now = time.monotonic()
        to_flush: List[_PendingViewEntry] = []
        key = (store_scope, source_id, version)

        with self._lock:
            entry = self._pending.get(key)
            if entry is not None:
                entry.count += delta
                entry.store = store
                self._pending.move_to_end(key)
            else:
                # Enforce strict memory bound BEFORE adding a new key: flush
                # the oldest quarter of pending entries rather than dropping counts.
                if len(self._pending) >= maxsize:
                    evict_n = max(1, maxsize // 4)
                    for _ in range(min(evict_n, len(self._pending))):
                        _, evicted = self._pending.popitem(last=False)
                        to_flush.append(evicted)
                entry = _PendingViewEntry(store, store_scope, source_id, version, delta, now)
                self._pending[key] = entry

            self._coalesced_views += delta

            should_flush_current = entry.count >= threshold or (
                interval > 0.0 and (now - entry.first_at) >= interval
            )
            if should_flush_current:
                popped = self._pending.pop(key, None)
                if popped is not None:
                    to_flush.append(popped)

        return self._flush_entries(to_flush)

    def pending_for(self, store_scope: Hashable, source_id: str, version: str) -> int:
        with self._lock:
            entry = self._pending.get((store_scope, source_id, version))
            return entry.count if entry is not None else 0

    def discard(
        self,
        *,
        store_scope: Optional[Hashable] = None,
        source_id: Optional[str] = None,
        version: Optional[str] = None,
    ) -> int:
        """Remove buffered counts without writing (used when a whole-row upsert
        already persisted the overlaid ``view_count``)."""
        removed = 0
        with self._lock:
            for key in list(self._pending.keys()):
                k_scope, k_sid, k_ver = key
                if store_scope is not None and k_scope != store_scope:
                    continue
                if source_id is not None and k_sid != source_id:
                    continue
                if version is not None and k_ver != version:
                    continue
                entry = self._pending.pop(key, None)
                if entry is not None:
                    removed += entry.count
        return removed

    def flush(
        self,
        *,
        store: Optional[Any] = None,
        store_scope: Optional[Hashable] = None,
        source_id: Optional[str] = None,
        version: Optional[str] = None,
    ) -> Dict[str, int]:
        """Deterministically flush matching pending view counts to storage."""
        if store is not None and store_scope is None and hasattr(store, "_cache_scope"):
            store_scope = store._cache_scope()

        to_flush: List[_PendingViewEntry] = []
        with self._lock:
            for key in list(self._pending.keys()):
                k_scope, k_sid, k_ver = key
                if store_scope is not None and k_scope != store_scope:
                    continue
                if source_id is not None and k_sid != source_id:
                    continue
                if version is not None and k_ver != version:
                    continue
                entry = self._pending.pop(key, None)
                if entry is not None:
                    if store is not None:
                        entry.store = store
                    to_flush.append(entry)

        flushed_entries = 0
        flushed_views = 0
        errors = 0
        for entry in to_flush:
            try:
                self._write_delta(
                    entry.store, entry.store_scope, entry.source_id, entry.version, entry.count
                )
                flushed_entries += 1
                flushed_views += entry.count
            except Exception:
                errors += 1
                logger.debug(
                    "Failed to flush %d buffered views for %s v%s",
                    entry.count,
                    entry.source_id,
                    entry.version,
                    exc_info=True,
                )
        return {
            "flushed_entries": flushed_entries,
            "flushed_views": flushed_views,
            "errors": errors,
        }

    def _flush_entries(self, entries: List[_PendingViewEntry]) -> int:
        writes = 0
        for entry in entries:
            try:
                self._write_delta(
                    entry.store, entry.store_scope, entry.source_id, entry.version, entry.count
                )
                writes += 1
            except Exception:
                logger.debug(
                    "Failed to flush %d buffered views for %s v%s",
                    entry.count,
                    entry.source_id,
                    entry.version,
                    exc_info=True,
                )
        return writes

    def _write_delta(
        self,
        store: Any,
        store_scope: Hashable,
        source_id: str,
        version: str,
        delta: int,
    ) -> None:
        if hasattr(store, "_apply_counter_delta"):
            store._apply_counter_delta(source_id, version, "view_count", delta)
        else:
            store.increment_counter(source_id, version, "view_count")
        _bump_cached_counter(store_scope, source_id, version, "view_count", delta)
        with self._lock:
            self._flushed_writes += 1

    def clear(self) -> None:
        with self._lock:
            self._pending.clear()

    def stats(self) -> Dict[str, int]:
        with self._lock:
            return {
                "pending_keys": len(self._pending),
                "pending_views": sum(e.count for e in self._pending.values()),
                "flushed_writes": self._flushed_writes,
                "coalesced_views": self._coalesced_views,
                "threshold": self._threshold(),
                "maxsize": self._maxsize(),
            }


_view_buffer = _ViewCountBuffer()


def record_buffered_view(
    store: Any,
    store_scope: Hashable,
    source_id: str,
    version: str,
    delta: int = 1,
) -> int:
    """Buffer a ``view_count`` increment and flush if threshold/TTL/cap triggers."""
    return _view_buffer.record(store, store_scope, source_id, version, delta=delta)


def get_pending_views(store_scope: Hashable, source_id: str, version: str) -> int:
    """Return unflushed buffered ``view_count`` delta for ``(store_scope, source_id, version)``."""
    return _view_buffer.pending_for(store_scope, source_id, version)


def discard_pending_views(
    *,
    store_scope: Optional[Hashable] = None,
    source_id: Optional[str] = None,
    version: Optional[str] = None,
) -> int:
    """Drop buffered views without writing (used after whole-row upserts)."""
    return _view_buffer.discard(store_scope=store_scope, source_id=source_id, version=version)


def flush_pending_views(
    store: Optional[Any] = None,
    *,
    source_id: Optional[str] = None,
    version: Optional[str] = None,
) -> Dict[str, int]:
    """Deterministically flush pending buffered ``view_count`` increments to storage."""
    return _view_buffer.flush(store=store, source_id=source_id, version=version)


def _atexit_flush_views() -> None:  # pragma: no cover - interpreter shutdown best-effort
    try:
        flush_pending_views()
    except Exception:
        pass


atexit.register(_atexit_flush_views)


def get_cache_stats() -> Dict[str, Any]:
    """Return hit/miss/eviction/size metrics for all cache tiers and view buffer."""
    return {
        "submissions": _submission_cache.stats(),
        "versions": _versions_cache.stats(),
        "public_versions": _public_versions_cache.stats(),
        "legacy": _legacy_cache.stats(),
        "artifacts": _artifact_cache.stats(),
        "search": _search_cache.stats(),
        "view_buffer": _view_buffer.stats(),
    }


def reset_cache_stats() -> None:
    """Reset hit/miss/eviction counters without dropping cached entries."""
    _submission_cache.reset_stats()
    _versions_cache.reset_stats()
    _public_versions_cache.reset_stats()
    _legacy_cache.reset_stats()
    _artifact_cache.reset_stats()
    _search_cache.reset_stats()
