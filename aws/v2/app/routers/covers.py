"""Dataset cover photo endpoints (non-versioned).

Endpoints:
  - POST   /covers/upload-url
  - PUT    /covers/local-upload/{upload_id}   (dev/local storage mode only)
  - POST   /datasets/{source_id}/cover
  - DELETE /datasets/{source_id}/cover
  - GET    /datasets/{source_id}/cover
  - GET    /datasets/{source_id}/cover/candidates
"""

from __future__ import annotations

import logging
from typing import Any, Dict, Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from fastapi.responses import RedirectResponse, Response
from pydantic import BaseModel, Field

from v2.app.auth import (
    ensure_submission_owner_or_curator,
    get_auth,
    get_optional_auth,
    require_submitter,
)
from v2.app.deps import get_submission_store, guard_source_id_path
from v2.app.models import AuthContext
from v2.app.routers.cards import _resolve_published
from v2.covers import (
    MAX_UPLOAD_BYTES,
    CoverError,
    LocalCoverStorage,
    build_cover_photo_view,
    finalize_uploaded_cover,
    get_cover_storage,
    ingest_dataset_cover,
    list_cover_candidates,
    remove_cover,
    update_cover_metadata,
    validate_upload_content_type,
    validate_upload_id,
)
from v2.search import dataset_is_public
from v2.store import SubmissionStore
from v2.submission_utils import latest_version, resolve_legacy_alias

logger = logging.getLogger(__name__)

router = APIRouter(dependencies=[Depends(guard_source_id_path)])

_COVER_EDITABLE_STATUSES = frozenset({
    "pending_curation",
    "rejected",
    "approved",
    "published",
})


class CoverUploadUrlRequest(BaseModel):
    content_type: str = Field(..., description="Image MIME type (image/jpeg, image/png, image/webp)")
    size_bytes: Optional[int] = Field(default=None, ge=1, le=MAX_UPLOAD_BYTES)
    filename: Optional[str] = None


class SetCoverRequest(BaseModel):
    upload_id: Optional[str] = None
    dataset_path: Optional[str] = None
    source_path: Optional[str] = None
    alt: Optional[str] = None
    caption: Optional[str] = None


def _resolve_cover_target(
    store: SubmissionStore, source_id: str
) -> Dict[str, Any]:
    """Resolve the newest submission version for ``source_id`` (including legacy aliases)."""
    versions = store.list_versions(source_id)
    if not versions:
        legacy = resolve_legacy_alias(store, source_id)
        if legacy and legacy.get("source_id"):
            canonical = legacy["source_id"]
            versions = store.list_versions(canonical)
            if not versions:
                versions = [legacy]
    if not versions:
        raise HTTPException(404, f"Dataset not found: {source_id}")

    target_ver = latest_version(versions)
    record = next((v for v in versions if v.get("version") == target_ver), versions[-1])
    return record


@router.post("/covers/upload-url")
async def create_cover_upload_url(
    payload: CoverUploadUrlRequest,
    auth: AuthContext = Depends(require_submitter),
):
    """Mint a short-lived direct upload URL for a cover photo (pre-publish or post-publish)."""
    try:
        content_type = validate_upload_content_type(payload.content_type)
        if payload.size_bytes is not None and payload.size_bytes > MAX_UPLOAD_BYTES:
            raise CoverError(
                f"Cover image exceeds maximum size of {MAX_UPLOAD_BYTES // (1024 * 1024)} MB",
                413,
            )
        storage = get_cover_storage()
        upload_info = storage.create_staging_upload(
            user_id=auth.user_id,
            content_type=content_type,
            size_bytes=payload.size_bytes,
        )
    except CoverError as exc:
        raise HTTPException(exc.status_code, str(exc))

    return {
        "success": True,
        **upload_info,
    }


@router.put("/covers/local-upload/{upload_id}")
async def upload_cover_local(
    upload_id: str,
    request: Request,
    auth: AuthContext = Depends(require_submitter),
):
    """Accept direct PUT bytes in local dev/test mode (disabled when S3 bucket is configured)."""
    storage = get_cover_storage()
    if not isinstance(storage, LocalCoverStorage):
        raise HTTPException(404, "Local cover upload is not enabled")

    try:
        uid = validate_upload_id(upload_id)
    except CoverError as exc:
        raise HTTPException(exc.status_code, str(exc))

    body = await request.body()
    if not body:
        raise HTTPException(400, "Empty upload body")
    if len(body) > MAX_UPLOAD_BYTES:
        raise HTTPException(
            413,
            f"Cover image exceeds maximum size of {MAX_UPLOAD_BYTES // (1024 * 1024)} MB",
        )

    storage.write_staging_upload(auth.user_id, uid, body)
    return {"success": True, "upload_id": uid, "size_bytes": len(body)}


@router.post("/datasets/{source_id}/cover")
async def set_dataset_cover(
    source_id: str,
    payload: SetCoverRequest,
    auth: AuthContext = Depends(get_auth),
    store: SubmissionStore = Depends(get_submission_store),
    x_globus_token: Optional[str] = Header(None),
):
    """Set, replace, or update a dataset's cover photo without creating a new version."""
    record = _resolve_cover_target(store, source_id)
    ensure_submission_owner_or_curator(auth, record)

    status = record.get("status", "")
    if status not in _COVER_EDITABLE_STATUSES:
        raise HTTPException(
            400, f"Cannot edit cover photo when dataset status is '{status}'"
        )

    canonical_id = record["source_id"]
    if payload.upload_id and payload.dataset_path:
        raise HTTPException(
            400, "Specify either 'upload_id' or 'dataset_path', not both"
        )

    storage = get_cover_storage()
    try:
        if payload.upload_id:
            cover = finalize_uploaded_cover(
                store,
                canonical_id,
                auth.user_id,
                payload.upload_id,
                alt=payload.alt,
                caption=payload.caption,
                source_path=payload.source_path,
                storage=storage,
            )
        elif payload.dataset_path:
            cover = ingest_dataset_cover(
                store,
                record,
                auth.user_id,
                payload.dataset_path,
                alt=payload.alt,
                caption=payload.caption,
                globus_token=x_globus_token,
                storage=storage,
            )
        elif "alt" in payload.model_fields_set or "caption" in payload.model_fields_set:
            cover = update_cover_metadata(
                store,
                canonical_id,
                auth.user_id,
                alt=payload.alt,
                alt_provided="alt" in payload.model_fields_set,
                caption=payload.caption,
                caption_provided="caption" in payload.model_fields_set,
            )
        else:
            raise CoverError(
                "Provide 'upload_id', 'dataset_path', or 'alt'/'caption' to update",
                400,
            )
    except CoverError as exc:
        raise HTTPException(exc.status_code, str(exc))

    from v2.static_cards import sync_static_card

    sync_static_card(store, canonical_id, include_related=False)

    return {
        "success": True,
        "source_id": canonical_id,
        "cover_photo": build_cover_photo_view(
            cover, canonical_id, is_owner_or_curator=True, storage=storage
        ),
    }


@router.delete("/datasets/{source_id}/cover")
async def delete_dataset_cover(
    source_id: str,
    auth: AuthContext = Depends(get_auth),
    store: SubmissionStore = Depends(get_submission_store),
):
    """Remove a dataset's cover photo without creating a new version."""
    record = _resolve_cover_target(store, source_id)
    ensure_submission_owner_or_curator(auth, record)

    status = record.get("status", "")
    if status not in _COVER_EDITABLE_STATUSES:
        raise HTTPException(
            400, f"Cannot remove cover photo when dataset status is '{status}'"
        )

    canonical_id = record["source_id"]
    removed = remove_cover(store, canonical_id, storage=get_cover_storage())
    from v2.static_cards import sync_static_card

    sync_static_card(store, canonical_id, include_related=False)
    return {
        "success": True,
        "source_id": canonical_id,
        "removed": removed,
    }


@router.get("/datasets/{source_id}/cover")
async def get_dataset_cover(
    source_id: str,
    variant: str = Query("full", description="'full' or 'thumb'"),
    v: Optional[str] = Query(None, description="Optional cache-busting content hash"),
    auth: Optional[AuthContext] = Depends(get_optional_auth),
    store: SubmissionStore = Depends(get_submission_store),
):
    """Stable ACL-checked endpoint serving the dataset cover image.

    Returns 302 to a freshly signed S3 presigned URL in S3 mode (suitable for
    ``og:image`` and Schema.org crawlers), or streams bytes directly in local dev.
    Returns 404 when the dataset is missing, restricted from the caller, or has
    no ready cover photo.
    """
    variant_clean = (variant or "full").strip().lower()
    if variant_clean not in ("full", "thumb"):
        raise HTTPException(400, "variant must be 'full' or 'thumb'")

    record, canonical = _resolve_published(store, source_id, None, auth)
    if not record:
        raise HTTPException(404, "Dataset not found")

    canonical_id = canonical or record["source_id"]
    cover = store.get_cover(canonical_id)
    if not cover or cover.get("status") != "ready":
        raise HTTPException(404, "Cover photo not found")

    key = cover.get("thumb_s3_key") if variant_clean == "thumb" else cover.get("s3_key")
    if not key:
        raise HTTPException(404, "Cover photo variant not found")

    is_public = dataset_is_public(record) and record.get("status") == "published"
    cache_control = "public, max-age=300" if is_public else "private, no-store"

    storage = get_cover_storage()
    presigned = storage.presign_get(key)
    if presigned:
        return RedirectResponse(
            url=presigned,
            status_code=302,
            headers={"Cache-Control": cache_control},
        )

    fetched = storage.get_object(key)
    if not fetched:
        raise HTTPException(404, "Cover photo file not found")
    raw_bytes, content_type = fetched
    headers = {"Cache-Control": cache_control}
    if v and is_public:
        headers["Cache-Control"] = "public, max-age=86400"
    return Response(content=raw_bytes, media_type=content_type, headers=headers)


@router.get("/datasets/{source_id}/cover/candidates")
async def get_cover_candidates(
    source_id: str,
    auth: AuthContext = Depends(get_auth),
    store: SubmissionStore = Depends(get_submission_store),
):
    """Return image files detected in the dataset profile or data_sources."""
    record = _resolve_cover_target(store, source_id)
    ensure_submission_owner_or_curator(auth, record)
    canonical_id = record["source_id"]
    return {
        "success": True,
        "source_id": canonical_id,
        "candidates": list_cover_candidates(record),
    }
