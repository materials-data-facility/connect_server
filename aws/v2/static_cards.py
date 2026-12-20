"""Per-dataset static public JSON card cache (S3 + CloudFront).

Published datasets change infrequently, so we maintain one pre-built public
JSON bundle per published public dataset at ``cards/{source_id}.json``.

Each bundle combines the exact payloads a detail page needs on first load:
- ``card`` (anonymous ``build_dataset_card`` + stable cover photo URLs)
- ``citations`` (APA, BibTeX, RIS, DataCite XML)
- ``versions`` (public published versions only, numerically sorted)
- ``related`` (optional co-author related public datasets)

Security & freshness invariants:
- **Public + published ONLY**: Every record written here must satisfy
  ``is_public_published_record`` (``status == "published"`` and
  ``acl == ["public"]``). Private, restricted, pending, rejected, withdrawn,
  and deleted records are NEVER written.
- **D3 fail-closed**: If the newest published version is restricted or no
  published version remains, ``sync_static_card`` immediately deletes
  ``cards/{source_id}.json`` and issues a CloudFront invalidation.
- **No expiring URLs**: Cover photo blocks use ``stable_urls_only=True`` so
  short-lived S3 presigned URLs are never baked into static JSON files.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional, Protocol
from urllib.parse import quote

from v2.app.middleware import is_public_published_record
from v2.citation import generate_all_citations
from v2.covers import build_cover_photo_view
from v2.dataset_card import build_dataset_card
from v2.store import SubmissionStore
from v2.submission_utils import (
    latest_version,
    record_previous_version,
    record_root_version,
)

logger = logging.getLogger(__name__)

STATIC_CARD_SCHEMA_VERSION = 1
STATIC_CARD_PREFIX = "cards/"
STATIC_CARD_CACHE_CONTROL = "public, max-age=300, stale-while-revalidate=86400"

# Reject path traversal, slashes, backslashes, or control chars in S3 keys.
_UNSAFE_KEY_CHARS_RE = re.compile(r"[/\\\x00-\x1f\x7f]")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _json_default(obj: Any) -> Any:
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def card_object_key(source_id: str) -> str:
    """Return the S3 key ``cards/{source_id}.json`` after safety validation."""
    sid = (source_id or "").strip()
    if not sid or sid in (".", "..") or ".." in sid or _UNSAFE_KEY_CHARS_RE.search(sid):
        raise ValueError(f"Invalid source_id for static card key: {source_id!r}")
    return f"{STATIC_CARD_PREFIX}{sid}.json"


def cloudfront_invalidation_path(source_id: str) -> str:
    """Return the CloudFront invalidation path ``/cards/{url_encoded_id}.json``."""
    # Validate first via card_object_key
    card_object_key(source_id)
    return f"/{STATIC_CARD_PREFIX}{quote(source_id.strip(), safe='-_.~')}.json"


class StaticCardStorage(Protocol):
    @property
    def enabled(self) -> bool: ...

    def put_json(self, key: str, payload: bytes, *, source_id: str) -> None: ...

    def delete_key(self, key: str, *, source_id: str) -> None: ...


class NoopStaticCardStorage:
    @property
    def enabled(self) -> bool:
        return False

    def put_json(self, key: str, payload: bytes, *, source_id: str) -> None:
        return None

    def delete_key(self, key: str, *, source_id: str) -> None:
        return None


class LocalStaticCardStorage:
    """Filesystem-backed static card cache for local development and tests."""

    def __init__(self, base_dir: str):
        self.base_dir = Path(base_dir).resolve()

    @property
    def enabled(self) -> bool:
        return True

    def _path(self, key: str) -> Path:
        target = (self.base_dir / key).resolve()
        if self.base_dir not in target.parents:
            raise ValueError(f"Unsafe static card path: {key}")
        return target

    def put_json(self, key: str, payload: bytes, *, source_id: str) -> None:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_bytes(payload)
        tmp.replace(path)

    def delete_key(self, key: str, *, source_id: str) -> None:
        path = self._path(key)
        try:
            path.unlink()
        except FileNotFoundError:
            pass


class S3StaticCardStorage:
    """S3-backed static card cache with optional CloudFront edge invalidation."""

    def __init__(
        self,
        bucket: str,
        *,
        distribution_id: Optional[str] = None,
        s3_client: Any = None,
        cf_client: Any = None,
    ):
        self.bucket = bucket
        self.distribution_id = (distribution_id or "").strip() or None
        self._s3 = s3_client
        self._cf = cf_client

    @property
    def enabled(self) -> bool:
        return bool(self.bucket)

    def _get_s3(self) -> Any:
        if self._s3 is None:
            import boto3

            self._s3 = boto3.client("s3")
        return self._s3

    def _get_cf(self) -> Any:
        if self._cf is None:
            import boto3

            self._cf = boto3.client("cloudfront")
        return self._cf

    def _invalidate(self, source_id: str) -> None:
        if not self.distribution_id:
            return
        try:
            path = cloudfront_invalidation_path(source_id)
            caller_ref = f"card-{int(time.time() * 1000)}-{source_id[:24]}"
            self._get_cf().create_invalidation(
                DistributionId=self.distribution_id,
                InvalidationBatch={
                    "Paths": {"Quantity": 1, "Items": [path]},
                    "CallerReference": caller_ref,
                },
            )
        except Exception:
            logger.warning(
                "CloudFront invalidation failed for static card %s (distribution=%s)",
                source_id,
                self.distribution_id,
                exc_info=True,
            )

    def put_json(self, key: str, payload: bytes, *, source_id: str) -> None:
        self._get_s3().put_object(
            Bucket=self.bucket,
            Key=key,
            Body=payload,
            ContentType="application/json; charset=utf-8",
            CacheControl=STATIC_CARD_CACHE_CONTROL,
        )
        self._invalidate(source_id)

    def delete_key(self, key: str, *, source_id: str) -> None:
        self._get_s3().delete_object(Bucket=self.bucket, Key=key)
        self._invalidate(source_id)


def get_static_card_storage() -> StaticCardStorage:
    """Resolve the active static card storage backend from environment vars."""
    bucket = (os.environ.get("PUBLIC_CARDS_BUCKET") or "").strip()
    if bucket:
        dist_id = (os.environ.get("PUBLIC_CARDS_DISTRIBUTION_ID") or "").strip() or None
        return S3StaticCardStorage(bucket, distribution_id=dist_id)
    local_dir = (os.environ.get("PUBLIC_CARDS_LOCAL_DIR") or "").strip()
    if local_dir:
        return LocalStaticCardStorage(local_dir)
    return NoopStaticCardStorage()


def _parse_mdata(record: Dict[str, Any]) -> Dict[str, Any]:
    raw = record.get("dataset_mdata")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                return parsed
        except Exception:
            pass
    return {}


def _version_sort_key(record: Dict[str, Any]):
    parts = []
    for part in str(record.get("version") or "0").split("."):
        if part.isdigit():
            parts.append((0, int(part), ""))
        else:
            parts.append((1, 0, part))
    return parts


def _build_versions_block(
    source_id: str, public_published: List[Dict[str, Any]]
) -> Dict[str, Any]:
    sorted_versions = sorted(public_published, key=_version_sort_key)
    items: List[Dict[str, Any]] = []
    for v in sorted_versions:
        mdata = _parse_mdata(v)
        items.append(
            {
                "version": v.get("version"),
                "title": mdata.get("title", ""),
                "status": v.get("status", ""),
                "doi": v.get("dataset_doi") or v.get("doi") or mdata.get("doi"),
                "created_at": v.get("created_at", ""),
                "updated_at": v.get("updated_at", ""),
                "root_version": record_root_version(v),
                "previous_version": record_previous_version(v),
            }
        )
    return {
        "source_id": source_id,
        "versions": items,
        "total_count": len(items),
    }


def build_public_static_bundle(
    store: SubmissionStore,
    source_id: str,
    *,
    include_related: bool = True,
) -> Optional[Dict[str, Any]]:
    """Build the anonymous public static JSON bundle for ``source_id``.

    Returns ``None`` if the dataset has no published versions OR if its newest
    published version is not public (D3 fail-closed).
    """
    try:
        versions = store.list_versions(source_id)
    except Exception:
        logger.warning("Failed to list versions for static card %s", source_id, exc_info=True)
        return None

    all_published = [v for v in versions if v.get("status") == "published"]
    if not all_published:
        return None

    newest_ver = latest_version(all_published)
    newest_pub = next(
        (v for v in all_published if v.get("version") == newest_ver),
        None,
    )
    if newest_pub is None or not is_public_published_record(newest_pub):
        # D3 fail-closed: if the newest published release is restricted, the
        # entire dataset must stay absent from public static caches.
        return None

    canonical_id = str(newest_pub.get("source_id") or source_id)
    card = build_dataset_card(newest_pub)

    # Attach dataset-level cover photo using permanent stable redirect URLs
    # (never expiring presigned URLs).
    try:
        cover = store.get_cover(canonical_id)
    except Exception:
        cover = None
    cover_view = build_cover_photo_view(
        cover,
        canonical_id,
        is_owner_or_curator=False,
        stable_urls_only=True,
    )
    if cover_view:
        card["cover_photo"] = cover_view

    citations = generate_all_citations(newest_pub)

    public_versions = [v for v in all_published if is_public_published_record(v)]
    versions_payload = _build_versions_block(canonical_id, public_versions)

    related_payload: Optional[Dict[str, Any]] = None
    if include_related:
        try:
            from v2.search import find_related_by_author

            related_resp = find_related_by_author(canonical_id, limit=6)
            if isinstance(related_resp, dict) and isinstance(related_resp.get("results"), list):
                related_payload = {
                    "source_id": canonical_id,
                    "total": int(related_resp.get("total", len(related_resp["results"]))),
                    "results": related_resp["results"],
                }
        except Exception:
            logger.debug(
                "Skipping related datasets in static card %s", canonical_id, exc_info=True
            )

    bundle: Dict[str, Any] = {
        "schema_version": STATIC_CARD_SCHEMA_VERSION,
        "generated_at": _utc_now(),
        "source_id": canonical_id,
        "version": str(newest_pub.get("version") or ""),
        "card": card,
        "citations": citations,
        "versions": versions_payload,
    }
    if related_payload is not None:
        bundle["related"] = related_payload
    return bundle


def sync_static_card(
    store: SubmissionStore,
    source_id: str,
    *,
    storage: Optional[StaticCardStorage] = None,
    include_related: bool = True,
) -> Dict[str, Any]:
    """Write or delete ``cards/{source_id}.json`` to match current store state.

    Never raises on transient storage failures so write-through hooks do not
    break dataset publishing, editing, or cover updates.
    """
    target_storage = storage if storage is not None else get_static_card_storage()
    if not target_storage.enabled:
        return {"action": "skipped", "reason": "not_configured", "source_id": source_id}

    try:
        key = card_object_key(source_id)
    except ValueError as exc:
        logger.warning("Skipping static card sync for invalid id %r: %s", source_id, exc)
        return {"action": "skipped", "reason": "invalid_source_id", "source_id": source_id}

    try:
        bundle = build_public_static_bundle(
            store, source_id, include_related=include_related
        )
        if bundle is None:
            target_storage.delete_key(key, source_id=source_id)
            return {"action": "deleted", "key": key, "source_id": source_id}

        payload = json.dumps(
            bundle, default=_json_default, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")
        target_storage.put_json(key, payload, source_id=bundle["source_id"])
        return {
            "action": "written",
            "key": key,
            "source_id": bundle["source_id"],
            "version": bundle["version"],
            "bytes": len(payload),
        }
    except Exception as exc:
        logger.warning("Failed to sync static card for %s: %s", source_id, exc, exc_info=True)
        return {"action": "error", "source_id": source_id, "error": str(exc)}


def delete_static_card(
    source_id: str,
    *,
    storage: Optional[StaticCardStorage] = None,
) -> Dict[str, Any]:
    """Immediately delete ``cards/{source_id}.json`` from S3/CDN."""
    target_storage = storage if storage is not None else get_static_card_storage()
    if not target_storage.enabled:
        return {"action": "skipped", "reason": "not_configured", "source_id": source_id}
    try:
        key = card_object_key(source_id)
        target_storage.delete_key(key, source_id=source_id)
        return {"action": "deleted", "key": key, "source_id": source_id}
    except Exception as exc:
        logger.warning("Failed to delete static card for %s: %s", source_id, exc, exc_info=True)
        return {"action": "error", "source_id": source_id, "error": str(exc)}
