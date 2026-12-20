"""Dataset cover photo storage, image normalization, and safe dataset-file ingestion.

Cover photos live at the dataset level (never versioned — stored in the
``__cover__`` sentinel item on DynamoDB or ``dataset_covers`` in SQLite). Editing,
replacing, or removing a cover photo never creates a new version, never triggers
curation, and never touches DOIs or Globus Search.

Both input sources — direct uploads and files specified from a dataset — are
decoded and normalized through Pillow (stripping EXIF/GPS, rejecting SVG and
oversized/malformed inputs) and cached in a private S3 bucket as two variants:
  - ``full``  (<=1600px, JPEG or PNG when transparent) for detail pages & OG
  - ``thumb`` (<=360px, JPEG) for search result rows
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote, urljoin, urlsplit

import httpx
from PIL import Image, ImageOps, UnidentifiedImageError

from v2.link_health import MAX_REDIRECT_HOPS, admit_url, public_https_url
from v2.metadata import parse_metadata
from v2.store import SubmissionStore

logger = logging.getLogger(__name__)

MAX_UPLOAD_BYTES = 10 * 1024 * 1024  # 10 MB for direct uploads
MAX_DATASET_IMAGE_BYTES = 25 * 1024 * 1024  # 25 MB for dataset files (e.g. TIFFs)
MAX_IMAGE_PIXELS = 40_000_000  # 40 MP decompression-bomb cap

MAX_FULL_DIM = 1600
MAX_THUMB_DIM = 360

MAX_ALT_CHARS = 300
MAX_CAPTION_CHARS = 300
MAX_SOURCE_PATH_CHARS = 512

DEFAULT_PRESIGN_PUT_SECONDS = 900  # 15 minutes
DEFAULT_PRESIGN_GET_SECONDS = 3600  # 1 hour (exceeds Next.js 5m ISR cache)

ALLOWED_UPLOAD_CONTENT_TYPES = frozenset({
    "image/jpeg",
    "image/png",
    "image/webp",
})
ALLOWED_PILLOW_FORMATS_UPLOAD = frozenset({"JPEG", "PNG", "WEBP"})
ALLOWED_PILLOW_FORMATS_DATASET = frozenset({"JPEG", "PNG", "WEBP", "TIFF"})
IMAGE_EXTENSIONS = frozenset({"jpg", "jpeg", "png", "webp", "tif", "tiff"})

_UPLOAD_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}$")
_SAFE_KEY_RE = re.compile(r"^[A-Za-z0-9._/-]+$")

_PRIORITY_NAME_TOKENS = (
    "cover",
    "thumbnail",
    "thumb",
    "preview",
    "hero",
    "banner",
    "graphical_abstract",
    "abstract",
    "toc",
    "micrograph",
    "sem",
    "tem",
    "fig1",
    "figure1",
    "figure_1",
    "fig_1",
)

# Hosts eligible to receive a forwarded Globus Bearer token when fetching a
# dataset-sourced cover image on behalf of an authenticated user.
_GLOBUS_TOKEN_HOST_SUFFIXES = (
    ".globus.org",
    ".data.globus.org",
)
_GLOBUS_TOKEN_EXACT_HOSTS = frozenset({
    "data.materialsdatafacility.org",
})


class CoverError(ValueError):
    """Domain error for cover photo validation, upload, or ingestion."""

    def __init__(self, message: str, status_code: int = 400):
        super().__init__(message)
        self.status_code = status_code


@dataclass(frozen=True)
class NormalizedCover:
    full_bytes: bytes
    full_content_type: str
    full_ext: str
    thumb_bytes: bytes
    thumb_content_type: str
    thumb_ext: str
    width: int
    height: int
    sha256: str


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def sanitize_text_field(
    value: Optional[str], field_name: str, max_chars: int
) -> Optional[str]:
    if value is None:
        return None
    if not isinstance(value, str):
        raise CoverError(f"{field_name} must be a string", 400)
    cleaned = " ".join(value.split()).strip()
    if not cleaned:
        return None
    if len(cleaned) > max_chars:
        raise CoverError(
            f"{field_name} must be at most {max_chars} characters", 400
        )
    return cleaned


def validate_upload_id(raw: Any) -> str:
    if not isinstance(raw, str) or not _UPLOAD_ID_RE.fullmatch(raw.strip()):
        raise CoverError("Invalid upload_id", 400)
    return raw.strip()


def validate_dataset_relative_path(raw: Any) -> str:
    """Validate a relative path pointing to an image file inside a dataset."""
    if not isinstance(raw, str):
        raise CoverError("dataset_path must be a string", 400)
    cleaned = raw.strip()
    if not cleaned:
        raise CoverError("dataset_path cannot be empty", 400)
    if len(cleaned) > MAX_SOURCE_PATH_CHARS:
        raise CoverError(
            f"dataset_path exceeds {MAX_SOURCE_PATH_CHARS} characters", 400
        )
    if "\x00" in cleaned or "\\" in cleaned:
        raise CoverError("dataset_path contains invalid characters", 400)
    if "://" in cleaned or cleaned.startswith("/"):
        raise CoverError(
            "dataset_path must be a relative path within the dataset", 400
        )
    if len(cleaned) >= 2 and cleaned[1] == ":":
        raise CoverError(
            "dataset_path must be a relative path within the dataset", 400
        )
    parts = [p for p in cleaned.split("/") if p]
    if not parts or any(p in (".", "..") for p in parts):
        raise CoverError("dataset_path may not contain '.' or '..' segments", 400)
    normalized = "/".join(parts)
    if normalized.lower().endswith(".svg"):
        raise CoverError("SVG images are not allowed as cover photos", 400)
    return normalized


def validate_upload_content_type(content_type: Optional[str]) -> str:
    ct = (content_type or "").split(";", 1)[0].strip().lower()
    if ct == "image/jpg":
        ct = "image/jpeg"
    if ct not in ALLOWED_UPLOAD_CONTENT_TYPES:
        raise CoverError(
            "Unsupported image content_type. Allowed: image/jpeg, image/png, image/webp",
            400,
        )
    return ct


def _user_staging_segment(user_id: str) -> str:
    return hashlib.sha256(user_id.encode("utf-8")).hexdigest()[:24]


def _has_real_transparency(img: Image.Image) -> bool:
    if img.mode in ("RGBA", "LA"):
        alpha = img.getchannel("A")
        lo, _hi = alpha.getextrema()
        return lo < 255
    if img.mode == "P" and "transparency" in img.info:
        rgba = img.convert("RGBA")
        lo, _hi = rgba.getchannel("A").getextrema()
        return lo < 255
    return False


def _composite_on_surface(img: Image.Image) -> Image.Image:
    """Flatten alpha onto MDF's neutral light surface (#F6F7F9) for JPEG output."""
    if img.mode in ("RGBA", "LA") or (img.mode == "P" and "transparency" in img.info):
        rgba = img.convert("RGBA")
        bg = Image.new("RGBA", rgba.size, (246, 247, 249, 255))
        return Image.alpha_composite(bg, rgba).convert("RGB")
    return img.convert("RGB")


def _looks_like_svg_or_html(raw_bytes: bytes) -> bool:
    head = raw_bytes[:512].lstrip().lower()
    return (
        head.startswith(b"<svg")
        or head.startswith(b"<?xml")
        or head.startswith(b"<!doctype html")
        or head.startswith(b"<html")
        or b"<svg" in head
    )


def normalize_cover_image(
    raw_bytes: bytes,
    *,
    allow_tiff: bool = False,
    max_bytes: int = MAX_UPLOAD_BYTES,
) -> NormalizedCover:
    """Validate, EXIF-orient/strip, and produce full + thumbnail variants."""
    if not raw_bytes:
        raise CoverError("Image file is empty", 400)
    if len(raw_bytes) > max_bytes:
        raise CoverError(
            f"Image exceeds maximum size of {max_bytes // (1024 * 1024)} MB", 413
        )
    if _looks_like_svg_or_html(raw_bytes):
        raise CoverError("SVG and HTML files are not allowed as cover photos", 400)

    allowed_formats = (
        ALLOWED_PILLOW_FORMATS_DATASET if allow_tiff else ALLOWED_PILLOW_FORMATS_UPLOAD
    )

    prev_limit = Image.MAX_IMAGE_PIXELS
    Image.MAX_IMAGE_PIXELS = MAX_IMAGE_PIXELS
    try:
        try:
            with Image.open(io.BytesIO(raw_bytes)) as opened:
                fmt = (opened.format or "").upper()
                if fmt not in allowed_formats:
                    allowed_label = ", ".join(sorted(allowed_formats))
                    raise CoverError(
                        f"Unsupported image format '{fmt or 'unknown'}'. Allowed: {allowed_label}",
                        400,
                    )
                # Force full decode to reject truncated / corrupt files and
                # enforce MAX_IMAGE_PIXELS before resizing.
                opened.load()
                img = ImageOps.exif_transpose(opened)
                if img is None:
                    img = opened.copy()
                else:
                    img = img.copy()
        except CoverError:
            raise
        except Image.DecompressionBombError:
            raise CoverError("Image pixel dimensions exceed safety limit", 400)
        except (UnidentifiedImageError, OSError) as exc:
            raise CoverError(f"Invalid or corrupted image file: {exc}", 400)
    finally:
        Image.MAX_IMAGE_PIXELS = prev_limit

    if img.width < 1 or img.height < 1:
        raise CoverError("Image has invalid dimensions", 400)

    keep_alpha = _has_real_transparency(img)

    # Full variant (never upscale; preserve aspect ratio)
    full_img = img.copy()
    full_img.thumbnail((MAX_FULL_DIM, MAX_FULL_DIM), Image.Resampling.LANCZOS)
    width, height = full_img.size

    full_buf = io.BytesIO()
    if keep_alpha:
        full_img.convert("RGBA").save(full_buf, format="PNG", optimize=True)
        full_content_type = "image/png"
        full_ext = "png"
    else:
        _composite_on_surface(full_img).save(
            full_buf,
            format="JPEG",
            quality=85,
            optimize=True,
            progressive=True,
        )
        full_content_type = "image/jpeg"
        full_ext = "jpg"
    full_bytes = full_buf.getvalue()

    # Thumbnail variant (compact JPEG for search result rows)
    thumb_img = img.copy()
    thumb_img.thumbnail((MAX_THUMB_DIM, MAX_THUMB_DIM), Image.Resampling.LANCZOS)
    thumb_buf = io.BytesIO()
    _composite_on_surface(thumb_img).save(
        thumb_buf,
        format="JPEG",
        quality=82,
        optimize=True,
    )
    thumb_bytes = thumb_buf.getvalue()

    sha256 = hashlib.sha256(full_bytes).hexdigest()
    return NormalizedCover(
        full_bytes=full_bytes,
        full_content_type=full_content_type,
        full_ext=full_ext,
        thumb_bytes=thumb_bytes,
        thumb_content_type="image/jpeg",
        thumb_ext="jpg",
        width=width,
        height=height,
        sha256=sha256,
    )


# ---------------------------------------------------------------------------
# Cover storage backends (S3 in staging/prod, local filesystem in dev/tests)
# ---------------------------------------------------------------------------


class CoverStorage:
    backend_name: str = "base"

    def staging_key(self, user_id: str, upload_id: str) -> str:
        return f"staging/{_user_staging_segment(user_id)}/{upload_id}"

    def create_staging_upload(
        self,
        user_id: str,
        content_type: str,
        size_bytes: Optional[int] = None,
        expires_in: int = DEFAULT_PRESIGN_PUT_SECONDS,
    ) -> Dict[str, Any]:
        raise NotImplementedError

    def read_staging_upload(
        self,
        user_id: str,
        upload_id: str,
        max_bytes: int = MAX_UPLOAD_BYTES,
    ) -> bytes:
        raise NotImplementedError

    def put_object(self, key: str, data: bytes, content_type: str) -> None:
        raise NotImplementedError

    def get_object(self, key: str) -> Optional[Tuple[bytes, str]]:
        raise NotImplementedError

    def delete_key(self, key: str) -> None:
        raise NotImplementedError

    def presign_get(
        self, key: str, expires_in: int = DEFAULT_PRESIGN_GET_SECONDS
    ) -> Optional[str]:
        return None


class S3CoverStorage(CoverStorage):
    backend_name = "s3"

    def __init__(self, bucket: str, s3_client: Any = None):
        self.bucket = bucket
        if s3_client is not None:
            self._s3 = s3_client
        else:
            import boto3

            self._s3 = boto3.client("s3")

    def create_staging_upload(
        self,
        user_id: str,
        content_type: str,
        size_bytes: Optional[int] = None,
        expires_in: int = DEFAULT_PRESIGN_PUT_SECONDS,
    ) -> Dict[str, Any]:
        upload_id = uuid.uuid4().hex
        key = self.staging_key(user_id, upload_id)
        params: Dict[str, Any] = {
            "Bucket": self.bucket,
            "Key": key,
            "ContentType": content_type,
        }
        headers = {"Content-Type": content_type}
        if size_bytes is not None:
            params["ContentLength"] = int(size_bytes)
        url = self._s3.generate_presigned_url(
            "put_object", Params=params, ExpiresIn=expires_in
        )
        return {
            "upload_id": upload_id,
            "url": url,
            "method": "PUT",
            "headers": headers,
            "expires_in": expires_in,
            "storage_backend": self.backend_name,
        }

    def read_staging_upload(
        self,
        user_id: str,
        upload_id: str,
        max_bytes: int = MAX_UPLOAD_BYTES,
    ) -> bytes:
        key = self.staging_key(user_id, upload_id)
        try:
            head = self._s3.head_object(Bucket=self.bucket, Key=key)
        except Exception as exc:
            resp_err = getattr(exc, "response", None)
            code = (
                (resp_err.get("Error") or {}).get("Code", "")
                if isinstance(resp_err, dict)
                else ""
            )
            if code in ("404", "NoSuchKey", "NotFound"):
                raise CoverError(
                    "Uploaded cover image not found or expired; please upload again",
                    404,
                )
            raise
        content_length = int(head.get("ContentLength") or 0)
        if content_length > max_bytes:
            self.delete_key(key)
            raise CoverError(
                f"Uploaded image exceeds {max_bytes // (1024 * 1024)} MB limit",
                413,
            )
        resp = self._s3.get_object(Bucket=self.bucket, Key=key)
        data = resp["Body"].read(max_bytes + 1)
        if len(data) > max_bytes:
            self.delete_key(key)
            raise CoverError(
                f"Uploaded image exceeds {max_bytes // (1024 * 1024)} MB limit",
                413,
            )
        return data

    def put_object(self, key: str, data: bytes, content_type: str) -> None:
        self._s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=data,
            ContentType=content_type,
            CacheControl="private, max-age=31536000, immutable",
        )

    def get_object(self, key: str) -> Optional[Tuple[bytes, str]]:
        try:
            resp = self._s3.get_object(Bucket=self.bucket, Key=key)
        except Exception as exc:
            resp_err = getattr(exc, "response", None)
            code = (
                (resp_err.get("Error") or {}).get("Code", "")
                if isinstance(resp_err, dict)
                else ""
            )
            if code in ("404", "NoSuchKey", "NotFound"):
                return None
            raise
        return resp["Body"].read(), resp.get("ContentType", "image/jpeg")

    def delete_key(self, key: str) -> None:
        if not key:
            return
        try:
            self._s3.delete_object(Bucket=self.bucket, Key=key)
        except Exception:
            logger.debug("Best-effort S3 delete failed for key=%s", key, exc_info=True)

    def presign_get(
        self, key: str, expires_in: int = DEFAULT_PRESIGN_GET_SECONDS
    ) -> Optional[str]:
        if not key:
            return None
        return self._s3.generate_presigned_url(
            "get_object",
            Params={"Bucket": self.bucket, "Key": key},
            ExpiresIn=expires_in,
        )


class LocalCoverStorage(CoverStorage):
    """Filesystem cover storage for local dev and automated tests."""

    backend_name = "local"

    def __init__(self, base_dir: Optional[str] = None):
        self.base_dir = Path(
            base_dir or os.environ.get("COVER_LOCAL_DIR", "/tmp/mdf_covers")
        ).resolve()
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def _resolve_key(self, key: str) -> Path:
        if not key or not _SAFE_KEY_RE.fullmatch(key) or ".." in key.split("/"):
            raise CoverError("Invalid storage key", 400)
        target = (self.base_dir / key).resolve()
        if not target.is_relative_to(self.base_dir):
            raise CoverError("Storage key escapes base directory", 400)
        return target

    def create_staging_upload(
        self,
        user_id: str,
        content_type: str,
        size_bytes: Optional[int] = None,
        expires_in: int = DEFAULT_PRESIGN_PUT_SECONDS,
    ) -> Dict[str, Any]:
        upload_id = uuid.uuid4().hex
        return {
            "upload_id": upload_id,
            "url": f"/covers/local-upload/{upload_id}",
            "method": "PUT",
            "headers": {"Content-Type": content_type},
            "expires_in": expires_in,
            "storage_backend": self.backend_name,
        }

    def write_staging_upload(self, user_id: str, upload_id: str, data: bytes) -> None:
        key = self.staging_key(user_id, upload_id)
        path = self._resolve_key(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def read_staging_upload(
        self,
        user_id: str,
        upload_id: str,
        max_bytes: int = MAX_UPLOAD_BYTES,
    ) -> bytes:
        key = self.staging_key(user_id, upload_id)
        path = self._resolve_key(key)
        if not path.is_file():
            raise CoverError(
                "Uploaded cover image not found or expired; please upload again",
                404,
            )
        if path.stat().st_size > max_bytes:
            self.delete_key(key)
            raise CoverError(
                f"Uploaded image exceeds {max_bytes // (1024 * 1024)} MB limit",
                413,
            )
        return path.read_bytes()

    def put_object(self, key: str, data: bytes, content_type: str) -> None:
        path = self._resolve_key(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        meta_path = path.with_suffix(path.suffix + ".meta")
        meta_path.write_text(json.dumps({"content_type": content_type}), encoding="utf-8")

    def get_object(self, key: str) -> Optional[Tuple[bytes, str]]:
        path = self._resolve_key(key)
        if not path.is_file():
            return None
        content_type = "image/png" if path.suffix.lower() == ".png" else "image/jpeg"
        meta_path = path.with_suffix(path.suffix + ".meta")
        if meta_path.is_file():
            try:
                content_type = json.loads(meta_path.read_text(encoding="utf-8")).get(
                    "content_type", content_type
                )
            except Exception:
                pass
        return path.read_bytes(), content_type

    def delete_key(self, key: str) -> None:
        if not key:
            return
        try:
            path = self._resolve_key(key)
            if path.is_file():
                path.unlink()
            meta_path = path.with_suffix(path.suffix + ".meta")
            if meta_path.is_file():
                meta_path.unlink()
        except Exception:
            logger.debug("Best-effort local delete failed for key=%s", key, exc_info=True)

    def presign_get(
        self, key: str, expires_in: int = DEFAULT_PRESIGN_GET_SECONDS
    ) -> Optional[str]:
        return None


_cached_cover_storage: Optional[Tuple[Tuple[str, str], CoverStorage]] = None


def reset_cover_storage() -> None:
    global _cached_cover_storage
    _cached_cover_storage = None


def get_cover_storage() -> CoverStorage:
    global _cached_cover_storage
    bucket = (os.environ.get("COVER_PHOTOS_BUCKET") or "").strip()
    local_dir = (os.environ.get("COVER_LOCAL_DIR") or "/tmp/mdf_covers").strip()
    cache_key = (bucket, local_dir)
    if _cached_cover_storage is not None and _cached_cover_storage[0] == cache_key:
        return _cached_cover_storage[1]
    if bucket:
        storage: CoverStorage = S3CoverStorage(bucket)
    else:
        storage = LocalCoverStorage(local_dir)
    _cached_cover_storage = (cache_key, storage)
    return storage


# ---------------------------------------------------------------------------
# Dataset-file resolution & safe HTTPS fetching
# ---------------------------------------------------------------------------


def _host_allows_globus_token(url: str) -> bool:
    host = (urlsplit(url).hostname or "").strip().lower().rstrip(".")
    if host in _GLOBUS_TOKEN_EXACT_HOSTS:
        return True
    return any(host.endswith(suffix) for suffix in _GLOBUS_TOKEN_HOST_SUFFIXES)


def resolve_dataset_image_urls(
    record: Dict[str, Any], dataset_path: str
) -> List[str]:
    """Build candidate HTTPS URLs for ``dataset_path`` strictly beneath the dataset's data sources."""
    rel = validate_dataset_relative_path(dataset_path)
    meta = parse_metadata(record)
    raw_sources: List[str] = []
    if meta.data_sources:
        raw_sources.extend(meta.data_sources)
    if meta.download_url and meta.download_url not in raw_sources:
        raw_sources.append(meta.download_url)

    encoded_rel = "/".join(quote(seg, safe="") for seg in rel.split("/"))
    candidates: List[str] = []
    seen = set()

    for src in raw_sources:
        base = public_https_url(src)
        if not base:
            continue
        parsed_base = urlsplit(base)
        base_path = parsed_base.path or "/"
        # Direct match when data_sources lists the file itself
        if base_path.rstrip("/").endswith("/" + rel) or base_path.lstrip("/") == rel:
            candidate = base
        else:
            dir_base = base if base.endswith("/") else base + "/"
            candidate = urljoin(dir_base, encoded_rel)
            parsed_cand = urlsplit(candidate)
            # Ensure join never escaped origin or base directory prefix
            if (
                parsed_cand.scheme != parsed_base.scheme
                or parsed_cand.netloc != parsed_base.netloc
                or not parsed_cand.path.startswith(
                    base_path if base_path.endswith("/") else base_path + "/"
                )
            ):
                continue
        if candidate not in seen:
            seen.add(candidate)
            candidates.append(candidate)

    return candidates


def _download_with_ssrf_guard(
    url: str,
    *,
    max_bytes: int = MAX_DATASET_IMAGE_BYTES,
    timeout: float = 15.0,
    globus_token: Optional[str] = None,
    client: Optional[httpx.Client] = None,
) -> bytes:
    """Download ``url`` with per-hop SSRF validation and a strict streaming byte cap."""
    current = url
    own_client = client is None
    http = client or httpx.Client(timeout=timeout, follow_redirects=False)
    try:
        for _ in range(MAX_REDIRECT_HOPS + 1):
            reason = admit_url(current)
            if reason:
                raise CoverError(
                    f"Dataset image URL is not allowed ({reason})", 400
                )
            headers: Dict[str, str] = {"Accept": "image/*,*/*;q=0.8"}
            if globus_token and _host_allows_globus_token(current):
                headers["Authorization"] = f"Bearer {globus_token}"

            with http.stream("GET", current, headers=headers) as resp:
                status = int(resp.status_code)
                location = resp.headers.get("location")
                if status in (301, 302, 303, 307, 308) and location:
                    current = urljoin(current, location)
                    continue
                if status == 404:
                    raise CoverError("Cover image file not found in dataset", 404)
                if status in (401, 403):
                    raise CoverError(
                        "Cannot fetch cover image from private dataset storage; upload the image directly instead",
                        403,
                    )
                if status >= 400:
                    raise CoverError(
                        f"Dataset storage returned HTTP {status} while fetching cover image",
                        502,
                    )

                content_length = resp.headers.get("content-length")
                if content_length:
                    try:
                        if int(content_length) > max_bytes:
                            raise CoverError(
                                f"Dataset image exceeds {max_bytes // (1024 * 1024)} MB limit",
                                413,
                            )
                    except ValueError:
                        pass

                buf = bytearray()
                for chunk in resp.iter_bytes(chunk_size=65536):
                    if not chunk:
                        continue
                    buf.extend(chunk)
                    if len(buf) > max_bytes:
                        raise CoverError(
                            f"Dataset image exceeds {max_bytes // (1024 * 1024)} MB limit",
                            413,
                        )
                return bytes(buf)
        raise CoverError("Too many redirects while fetching dataset cover image", 502)
    except CoverError:
        raise
    except httpx.TimeoutException as exc:
        raise CoverError(
            f"Timed out while fetching dataset cover image: {exc}", 504
        ) from exc
    except httpx.HTTPError as exc:
        raise CoverError(
            f"Failed to fetch dataset cover image: {exc}", 502
        ) from exc
    finally:
        if own_client:
            http.close()


def fetch_dataset_image(
    record: Dict[str, Any],
    dataset_path: str,
    *,
    globus_token: Optional[str] = None,
    client: Optional[httpx.Client] = None,
) -> Tuple[bytes, str]:
    """Resolve and safely download an image file from the dataset's data sources."""
    rel = validate_dataset_relative_path(dataset_path)
    candidates = resolve_dataset_image_urls(record, rel)
    if not candidates:
        raise CoverError(
            "Dataset has no HTTPS-accessible data_sources to fetch cover image from; upload the image directly instead",
            400,
        )

    last_error: Optional[CoverError] = None
    for url in candidates:
        try:
            raw = _download_with_ssrf_guard(
                url,
                max_bytes=MAX_DATASET_IMAGE_BYTES,
                globus_token=globus_token,
                client=client,
            )
            return raw, rel
        except CoverError as exc:
            last_error = exc
            if exc.status_code in (400, 413):
                # SSRF violation or file too big: fail immediately
                raise
            continue

    if last_error is not None:
        raise last_error
    raise CoverError("Cover image file not found in dataset", 404)


# ---------------------------------------------------------------------------
# Candidate discovery (from dataset_profile + data_sources)
# ---------------------------------------------------------------------------


def _candidate_rank(path: str) -> Tuple[int, str]:
    lower = path.lower()
    filename = lower.rsplit("/", 1)[-1]
    stem = filename.rsplit(".", 1)[0]
    for idx, token in enumerate(_PRIORITY_NAME_TOKENS):
        if stem == token or token in stem:
            return (idx, lower)
    return (len(_PRIORITY_NAME_TOKENS), lower)


def list_cover_candidates(record: Dict[str, Any]) -> List[Dict[str, Any]]:
    """List image files known to exist in ``record`` (from profile and data_sources)."""
    candidates: List[Dict[str, Any]] = []
    seen = set()

    profile = record.get("dataset_profile")
    if isinstance(profile, str):
        try:
            profile = json.loads(profile)
        except Exception:
            profile = None

    if isinstance(profile, dict):
        for fp in profile.get("files") or []:
            if not isinstance(fp, dict):
                continue
            raw_path = (fp.get("path") or fp.get("filename") or "").strip().lstrip("/")
            if not raw_path or "." not in raw_path:
                continue
            ext = raw_path.rsplit(".", 1)[-1].lower()
            if ext not in IMAGE_EXTENSIONS:
                continue
            try:
                norm_path = validate_dataset_relative_path(raw_path)
            except CoverError:
                continue
            if norm_path in seen:
                continue
            seen.add(norm_path)
            candidates.append({
                "path": norm_path,
                "filename": fp.get("filename") or norm_path.rsplit("/", 1)[-1],
                "size_bytes": fp.get("size_bytes"),
                "format": ext,
            })

    # Also inspect direct image file URLs in data_sources
    meta = parse_metadata(record)
    for src in meta.data_sources or []:
        url = public_https_url(src)
        if not url:
            continue
        url_path = urlsplit(url).path.rstrip("/")
        filename = url_path.rsplit("/", 1)[-1]
        if "." not in filename:
            continue
        ext = filename.rsplit(".", 1)[-1].lower()
        if ext not in IMAGE_EXTENSIONS:
            continue
        try:
            norm_path = validate_dataset_relative_path(filename)
        except CoverError:
            continue
        if norm_path in seen:
            continue
        seen.add(norm_path)
        candidates.append({
            "path": norm_path,
            "filename": filename,
            "size_bytes": None,
            "format": ext,
        })

    candidates.sort(key=lambda item: _candidate_rank(item["path"]))
    return candidates


# ---------------------------------------------------------------------------
# High-level cover lifecycle operations (never bump dataset versions)
# ---------------------------------------------------------------------------


def _store_normalized_cover(
    store: SubmissionStore,
    source_id: str,
    user_id: str,
    normalized: NormalizedCover,
    *,
    source_kind: str,
    source_path: Optional[str] = None,
    alt: Optional[str] = None,
    caption: Optional[str] = None,
    storage: Optional[CoverStorage] = None,
) -> Dict[str, Any]:
    cov_storage = storage or get_cover_storage()
    prior = store.get_cover(source_id)

    hash_prefix = normalized.sha256[:16]
    full_key = f"covers/{source_id}/{hash_prefix}.{normalized.full_ext}"
    thumb_key = f"covers/{source_id}/{hash_prefix}_thumb.{normalized.thumb_ext}"

    cov_storage.put_object(full_key, normalized.full_bytes, normalized.full_content_type)
    cov_storage.put_object(thumb_key, normalized.thumb_bytes, normalized.thumb_content_type)

    record = {
        "source_id": source_id,
        "status": "ready",
        "s3_key": full_key,
        "thumb_s3_key": thumb_key,
        "content_type": normalized.full_content_type,
        "thumb_content_type": normalized.thumb_content_type,
        "width": normalized.width,
        "height": normalized.height,
        "size_bytes": len(normalized.full_bytes),
        "sha256": normalized.sha256,
        "alt": sanitize_text_field(alt, "alt", MAX_ALT_CHARS),
        "caption": sanitize_text_field(caption, "caption", MAX_CAPTION_CHARS),
        "source_kind": source_kind,
        "source_path": source_path,
        "updated_at": _utc_now(),
        "updated_by": user_id,
    }
    store.put_cover(source_id, record)

    # Best-effort cleanup of replaced S3 objects (skip if content hash matches)
    if prior:
        for old_key in (prior.get("s3_key"), prior.get("thumb_s3_key")):
            if old_key and old_key not in (full_key, thumb_key):
                cov_storage.delete_key(old_key)

    return record


def finalize_uploaded_cover(
    store: SubmissionStore,
    source_id: str,
    user_id: str,
    upload_id: str,
    *,
    alt: Optional[str] = None,
    caption: Optional[str] = None,
    source_path: Optional[str] = None,
    storage: Optional[CoverStorage] = None,
) -> Dict[str, Any]:
    """Validate and move a staged user upload into the dataset's cover slot."""
    uid = validate_upload_id(upload_id)
    validated_source_path = (
        validate_dataset_relative_path(source_path) if source_path else None
    )
    cov_storage = storage or get_cover_storage()
    raw_bytes = cov_storage.read_staging_upload(
        user_id, uid, max_bytes=MAX_UPLOAD_BYTES
    )
    normalized = normalize_cover_image(
        raw_bytes, allow_tiff=False, max_bytes=MAX_UPLOAD_BYTES
    )
    record = _store_normalized_cover(
        store,
        source_id,
        user_id,
        normalized,
        source_kind="dataset" if validated_source_path else "upload",
        source_path=validated_source_path,
        alt=alt,
        caption=caption,
        storage=cov_storage,
    )
    cov_storage.delete_key(cov_storage.staging_key(user_id, uid))
    return record


def ingest_dataset_cover(
    store: SubmissionStore,
    submission_record: Dict[str, Any],
    user_id: str,
    dataset_path: str,
    *,
    alt: Optional[str] = None,
    caption: Optional[str] = None,
    globus_token: Optional[str] = None,
    storage: Optional[CoverStorage] = None,
    http_client: Optional[httpx.Client] = None,
) -> Dict[str, Any]:
    """Fetch an image file from ``submission_record``'s data_sources and store it as cover."""
    source_id = submission_record["source_id"]
    raw_bytes, rel_path = fetch_dataset_image(
        submission_record,
        dataset_path,
        globus_token=globus_token,
        client=http_client,
    )
    normalized = normalize_cover_image(
        raw_bytes, allow_tiff=True, max_bytes=MAX_DATASET_IMAGE_BYTES
    )
    return _store_normalized_cover(
        store,
        source_id,
        user_id,
        normalized,
        source_kind="dataset",
        source_path=rel_path,
        alt=alt,
        caption=caption,
        storage=storage,
    )


def mark_pending_dataset_cover(
    store: SubmissionStore,
    source_id: str,
    user_id: str,
    dataset_path: str,
    *,
    alt: Optional[str] = None,
    caption: Optional[str] = None,
) -> Dict[str, Any]:
    """Record a pending cover-ingestion state while an async transfer completes."""
    rel = validate_dataset_relative_path(dataset_path)
    record = {
        "source_id": source_id,
        "status": "pending",
        "source_kind": "dataset",
        "source_path": rel,
        "alt": sanitize_text_field(alt, "alt", MAX_ALT_CHARS),
        "caption": sanitize_text_field(caption, "caption", MAX_CAPTION_CHARS),
        "updated_at": _utc_now(),
        "updated_by": user_id,
    }
    store.put_cover(source_id, record)
    return record


def mark_failed_dataset_cover(
    store: SubmissionStore,
    source_id: str,
    error: str,
) -> None:
    existing = store.get_cover(source_id)
    if not existing or existing.get("status") == "ready":
        return
    updated = dict(existing)
    updated["status"] = "failed"
    updated["error"] = str(error)[:300]
    updated["updated_at"] = _utc_now()
    store.put_cover(source_id, updated)


def update_cover_metadata(
    store: SubmissionStore,
    source_id: str,
    user_id: str,
    *,
    alt: Optional[str] = None,
    alt_provided: bool = False,
    caption: Optional[str] = None,
    caption_provided: bool = False,
) -> Dict[str, Any]:
    """Update alt/caption on an existing cover photo in-place."""
    existing = store.get_cover(source_id)
    if not existing or existing.get("status") != "ready":
        raise CoverError("Dataset does not have a cover photo to update", 404)
    updated = dict(existing)
    if alt_provided:
        updated["alt"] = sanitize_text_field(alt, "alt", MAX_ALT_CHARS)
    if caption_provided:
        updated["caption"] = sanitize_text_field(caption, "caption", MAX_CAPTION_CHARS)
    updated["updated_at"] = _utc_now()
    updated["updated_by"] = user_id
    store.put_cover(source_id, updated)
    return updated


def remove_cover(
    store: SubmissionStore,
    source_id: str,
    *,
    storage: Optional[CoverStorage] = None,
) -> bool:
    """Remove a dataset's cover photo record and delete backing S3 objects."""
    existing = store.get_cover(source_id)
    store.delete_cover(source_id)
    if not existing:
        return False
    cov_storage = storage or get_cover_storage()
    for key in (existing.get("s3_key"), existing.get("thumb_s3_key")):
        if key:
            cov_storage.delete_key(key)
    return True


# ---------------------------------------------------------------------------
# Public / card / search response serialization
# ---------------------------------------------------------------------------


def build_cover_photo_view(
    cover: Optional[Dict[str, Any]],
    source_id: str,
    *,
    is_owner_or_curator: bool = False,
    storage: Optional[CoverStorage] = None,
    search_only: bool = False,
    stable_urls_only: bool = False,
) -> Optional[Dict[str, Any]]:
    """Build the client-facing ``cover_photo`` block with freshly signed URLs.

    Pass ``stable_urls_only=True`` when serializing into long-lived static
    caches (such as S3/CloudFront public card JSON) so short-lived presigned
    S3 URLs are never embedded into cached files.
    """
    if not cover or not isinstance(cover, dict):
        return None
    status = cover.get("status")
    if status != "ready":
        if is_owner_or_curator and not search_only and status in ("pending", "failed"):
            out: Dict[str, Any] = {
                "status": status,
                "source_kind": cover.get("source_kind"),
                "source_path": cover.get("source_path"),
                "updated_at": cover.get("updated_at"),
            }
            if cover.get("error"):
                out["error"] = cover["error"]
            return out
        return None

    sha_prefix = str(cover.get("sha256") or "")[:12]
    v_query = f"?v={sha_prefix}" if sha_prefix else ""
    stable_full = f"/datasets/{quote(source_id, safe='')}/cover{v_query}"
    stable_thumb = (
        f"/datasets/{quote(source_id, safe='')}/cover?variant=thumb"
        + (f"&v={sha_prefix}" if sha_prefix else "")
    )

    if stable_urls_only:
        thumb_url = stable_thumb
        full_url = stable_full
    else:
        cov_storage = storage or get_cover_storage()
        thumb_url = cov_storage.presign_get(cover.get("thumb_s3_key") or "") or stable_thumb
        full_url = cov_storage.presign_get(cover.get("s3_key") or "") or stable_full
    if search_only:
        view: Dict[str, Any] = {
            "thumb_url": thumb_url,
            "stable_thumb_url": stable_thumb,
            "width": cover.get("width"),
            "height": cover.get("height"),
        }
        if cover.get("alt"):
            view["alt"] = cover["alt"]
        return view

    view = {
        "status": "ready",
        "url": full_url,
        "thumb_url": thumb_url,
        "stable_url": stable_full,
        "width": cover.get("width"),
        "height": cover.get("height"),
        "content_type": cover.get("content_type"),
        "source_kind": cover.get("source_kind") or "upload",
        "updated_at": cover.get("updated_at"),
    }
    if cover.get("alt"):
        view["alt"] = cover["alt"]
    if cover.get("caption"):
        view["caption"] = cover["caption"]
    if cover.get("source_path"):
        view["source_path"] = cover["source_path"]
    return view


def validate_submit_cover_payload(raw: Any) -> Optional[Dict[str, Any]]:
    """Validate an optional ``cover_photo`` block sent on ``POST /submit``."""
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise CoverError("cover_photo must be an object", 400)

    upload_id = raw.get("upload_id")
    dataset_path = raw.get("dataset_path")
    source_path = raw.get("source_path")

    if bool(upload_id) == bool(dataset_path):
        raise CoverError(
            "cover_photo must specify exactly one of 'upload_id' or 'dataset_path'",
            400,
        )

    cleaned: Dict[str, Any] = {}
    if upload_id:
        cleaned["upload_id"] = validate_upload_id(upload_id)
        if source_path is not None:
            cleaned["source_path"] = validate_dataset_relative_path(source_path)
    else:
        cleaned["dataset_path"] = validate_dataset_relative_path(dataset_path)

    alt = sanitize_text_field(raw.get("alt"), "cover_photo.alt", MAX_ALT_CHARS)
    caption = sanitize_text_field(
        raw.get("caption"), "cover_photo.caption", MAX_CAPTION_CHARS
    )
    if alt:
        cleaned["alt"] = alt
    if caption:
        cleaned["caption"] = caption
    return cleaned
