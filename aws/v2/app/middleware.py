import hashlib
import json
import logging
import os
import re
import threading
import time
import uuid
from collections import defaultdict, deque
from typing import Any, Deque, Dict, Iterable, Optional, Tuple

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from starlette.responses import JSONResponse, Response

logger = logging.getLogger(__name__)

# ── HTTP cache policy constants & helpers ──────────────────────────────────
CACHE_CONTROL_PRIVATE = "private, no-store"
CACHE_CONTROL_PUBLIC_DEFAULT = "public, max-age=60, s-maxage=300, stale-while-revalidate=600"
CACHE_CONTROL_PUBLIC_IMMUTABLE = "public, max-age=60, s-maxage=3600, stale-while-revalidate=86400"
CACHE_CONTROL_PUBLIC_SEARCH = "public, max-age=30, s-maxage=120, stale-while-revalidate=300"

VARY_AUTH_HEADERS = ("Authorization", "X-Groups-Token")

_AUTH_HEADER_NAMES = (
    "authorization",
    "x-groups-token",
    "x-mdf-token",
    "x-globus-token",
)
_DEV_IDENTITY_HEADER_NAMES = (
    "x-user-id",
    "x-user-email",
    "x-user-name",
)


def has_auth_headers(request: Request) -> bool:
    """True when the request carries any authentication or identity header."""
    headers = request.headers
    for name in _AUTH_HEADER_NAMES:
        val = headers.get(name)
        if val and val.strip():
            return True
    from v2.app.auth import get_auth_mode

    if get_auth_mode() == "dev":
        for name in _DEV_IDENTITY_HEADER_NAMES:
            val = headers.get(name)
            if val and val.strip():
                return True
    return False


def is_public_published_record(record: Optional[Dict[str, Any]]) -> bool:
    """True only when ``record`` is strictly published and publicly accessible."""
    from v2.read_cache import is_public_published_record as _is_public_published

    return _is_public_published(record)


def is_public_cache_eligible(
    request: Request,
    auth: Optional[Any],
    *,
    permissions: Optional[Dict[str, bool]] = None,
) -> bool:
    """True only when a response is safe for shared CDN / browser caches.

    Fail-closed rules:
      - Any auth/token header (even an invalid bearer) forces private, no-store.
      - In production mode, any non-None ``AuthContext`` forces private, no-store.
      - In local dev mode (where ``get_optional_auth`` synthesizes a default
        ``local-user`` even on headerless requests), only headerless, non-curator,
        group-less requests with zero elevated permissions are eligible.
    """
    if has_auth_headers(request):
        return False
    if auth is None:
        return True
    from v2.app.auth import get_auth_mode, is_curator

    if get_auth_mode() != "dev":
        return False
    if is_curator(auth):
        return False
    if getattr(auth, "group_info", None):
        return False
    if permissions and any(permissions.values()):
        return False
    return True


def merge_vary_header(headers: Any, values: Iterable[str]) -> None:
    """Append header names to ``Vary`` without duplicating existing tokens."""
    existing_raw = headers.get("vary") or headers.get("Vary") or ""
    tokens = [t.strip() for t in existing_raw.split(",") if t.strip()]
    seen = {t.lower() for t in tokens}
    for val in values:
        v = val.strip()
        if v and v.lower() not in seen:
            tokens.append(v)
            seen.add(v.lower())
    if tokens:
        headers["Vary"] = ", ".join(tokens)


def _normalize_etag_token(token: str) -> str:
    t = token.strip()
    if t.startswith(("W/", "w/")):
        t = t[2:].strip()
    if len(t) >= 2 and t[0] == '"' and t[-1] == '"':
        t = t[1:-1]
    return t


def etag_matches(if_none_match: Optional[str], etag: str) -> bool:
    """RFC 9110 weak comparison for ``If-None-Match`` against ``etag``."""
    if not if_none_match:
        return False
    target = _normalize_etag_token(etag)
    for part in if_none_match.split(","):
        candidate = part.strip()
        if not candidate:
            continue
        if candidate == "*":
            return True
        if _normalize_etag_token(candidate) == target:
            return True
    return False


def make_weak_etag(payload_bytes: bytes) -> str:
    """Deterministic weak ETag suitable for content-encoded (gzip) JSON bodies."""
    digest = hashlib.sha256(payload_bytes).hexdigest()[:24]
    return f'W/"{digest}"'


def _serialize_json_bytes(payload: Any) -> bytes:
    encoded = jsonable_encoder(payload)
    return json.dumps(
        encoded,
        separators=(",", ":"),
        sort_keys=True,
        ensure_ascii=False,
    ).encode("utf-8")


def build_public_json_response(
    request: Request,
    payload: Any,
    *,
    cache_control: str = CACHE_CONTROL_PUBLIC_DEFAULT,
    etag: Optional[str] = None,
) -> Response:
    """Build a CDN-cacheable JSON response with weak ``ETag``, ``Vary``, and 304 support."""
    body = _serialize_json_bytes(payload)
    computed_etag = etag or make_weak_etag(body)
    headers = {
        "Cache-Control": cache_control,
        "ETag": computed_etag,
    }
    merge_vary_header(headers, VARY_AUTH_HEADERS)
    if etag_matches(request.headers.get("if-none-match"), computed_etag):
        return Response(status_code=304, headers=headers)
    return Response(content=body, media_type="application/json", headers=headers)

_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

_RATE_LIMIT_STATE: Dict[str, Deque[float]] = defaultdict(deque)
_RATE_LOCK = threading.Lock()

# Known top-level route prefixes for per-actor rate-limit bucketing. Any path
# outside this set collapses to "other" so rotating bogus path segments cannot
# bypass rate limits or grow _RATE_LIMIT_STATE unboundedly.
_KNOWN_ROUTE_BUCKETS = frozenset({
    "submit",
    "submissions",
    "status",
    "versions",
    "stats",
    "search",
    "embed",
    "datasets",
    "card",
    "detail",
    "citation",
    "preview",
    "covers",
    "curation",
    "admin",
    "auth",
    "stream",
})


def _rate_limit_max_keys() -> int:
    return max(100, _env_int("RATE_LIMIT_MAX_KEYS", 10_000))


def _route_bucket(path: str) -> str:
    segment = path.split("/", 2)[1] if path.startswith("/") else path
    if segment in _KNOWN_ROUTE_BUCKETS:
        return segment
    return "other"


def _prune_rate_limit_state_locked(cutoff: float, max_keys: int) -> None:
    """Evict expired (and if still over budget, oldest) rate-limit keys.

    Must be called while holding ``_RATE_LOCK``.
    """
    stale_keys = [
        k for k, dq in _RATE_LIMIT_STATE.items() if not dq or dq[-1] <= cutoff
    ]
    for k in stale_keys:
        _RATE_LIMIT_STATE.pop(k, None)

    if len(_RATE_LIMIT_STATE) >= max_keys:
        # Evict the oldest-seen 25% (at least 1 key) to bound memory strictly.
        to_drop = max(1, max_keys // 4)
        oldest = sorted(
            _RATE_LIMIT_STATE.keys(),
            key=lambda k: _RATE_LIMIT_STATE[k][-1] if _RATE_LIMIT_STATE[k] else 0.0,
        )[:to_drop]
        for k in oldest:
            _RATE_LIMIT_STATE.pop(k, None)


def reset_middleware_state() -> None:
    """Reset in-memory middleware state for tests."""
    with _RATE_LOCK:
        _RATE_LIMIT_STATE.clear()


def _env_int(name: str, default: int) -> int:
    value = os.environ.get(name)
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _request_limit_for_path(path: str) -> int:
    if path.startswith("/submit"):
        return _env_int("RATE_LIMIT_SUBMIT_PER_MIN", 20)
    if path.startswith("/covers/"):
        return _env_int("RATE_LIMIT_COVER_UPLOAD_PER_MIN", 30)
    if path.startswith("/stream/create"):
        return _env_int("RATE_LIMIT_STREAM_CREATE_PER_MIN", 30)
    if path.startswith("/stream/") and path.endswith("/upload"):
        return _env_int("RATE_LIMIT_STREAM_UPLOAD_PER_MIN", 60)
    if path.startswith("/stream/"):
        return _env_int("RATE_LIMIT_STREAM_MUTATION_PER_MIN", 90)
    return _env_int("RATE_LIMIT_DEFAULT_PER_MIN", 120)


def _request_size_limit_bytes(path: str = "") -> int:
    if path.startswith("/covers/local-upload/"):
        return _env_int("MAX_COVER_UPLOAD_BYTES", 10 * 1024 * 1024)
    return _env_int("MAX_REQUEST_BYTES", 1_048_576)


def _rate_limit_window_seconds() -> int:
    return _env_int("RATE_LIMIT_WINDOW_SECONDS", 60)


def _is_exempt_path(path: str) -> bool:
    return path in {"/health", "/docs", "/openapi.json", "/redoc", "/docs/oauth2-redirect"}


def _ip_key(request: Request) -> str:
    client_host = request.client.host if request.client else "unknown"
    return f"ip:{client_host}"


def _ip_limit_per_min() -> int:
    # A per-IP ceiling that applies regardless of the Authorization header.
    # Without it an anonymous caller could rotate bogus bearer tokens (each
    # hashes to a fresh actor bucket) and never be limited. Kept well above the
    # per-actor default so a shared NAT/institution does not trip it in normal use.
    return _env_int("RATE_LIMIT_IP_PER_MIN", 600)


def _actor_key(request: Request) -> str:
    # X-User-Id is only an identity in dev auth mode. In production it is an
    # arbitrary caller-supplied header, so keying on it would let anyone mint a
    # fresh rate-limit bucket per request. Lazy import: auth imports nothing
    # from here, but keep the module graph flat.
    from v2.app.auth import get_auth_mode

    if get_auth_mode() == "dev":
        user_id = (request.headers.get("x-user-id") or "").strip()
        if user_id:
            return f"user:{user_id}"
    authz = (request.headers.get("authorization") or "").strip()
    if authz:
        digest = hashlib.sha256(authz.encode("utf-8")).hexdigest()[:12]
        return f"auth:{digest}"
    client_host = request.client.host if request.client else "unknown"
    return f"ip:{client_host}"


def _check_rate_limit(key: str, limit: int, window_sec: int) -> Tuple[bool, int]:
    if limit <= 0:
        return True, 0
    now = time.monotonic()
    cutoff = now - window_sec
    max_keys = _rate_limit_max_keys()
    with _RATE_LOCK:
        if key not in _RATE_LIMIT_STATE and len(_RATE_LIMIT_STATE) >= max_keys:
            _prune_rate_limit_state_locked(cutoff, max_keys)
        bucket = _RATE_LIMIT_STATE[key]
        while bucket and bucket[0] <= cutoff:
            bucket.popleft()
        if len(bucket) >= limit:
            retry_after = max(1, int(window_sec - (now - bucket[0])))
            return False, retry_after
        bucket.append(now)
    return True, 0


def configure_app_middleware(app: FastAPI) -> None:
    @app.middleware("http")
    async def security_and_logging_middleware(request: Request, call_next):
        raw_request_id = (request.headers.get("x-request-id") or "").strip()
        request_id = (
            raw_request_id
            if _REQUEST_ID_RE.fullmatch(raw_request_id)
            else str(uuid.uuid4())
        )
        request.state.request_id = request_id
        method = request.method.upper()
        path = request.url.path
        start = time.monotonic()

        if not _is_exempt_path(path):
            if method in {"POST", "PUT", "PATCH"}:
                max_bytes = _request_size_limit_bytes(path)
                content_length = request.headers.get("content-length")
                if content_length:
                    try:
                        if int(content_length) > max_bytes:
                            return JSONResponse(
                                status_code=413,
                                content={
                                    "success": False,
                                    "error": f"Request body exceeds {max_bytes} bytes",
                                    "request_id": request_id,
                                },
                                headers={
                                    "X-Request-Id": request_id,
                                    "Cache-Control": CACHE_CONTROL_PRIVATE,
                                },
                            )
                    except ValueError:
                        pass
                body = await request.body()
                if len(body) > max_bytes:
                    return JSONResponse(
                        status_code=413,
                        content={
                            "success": False,
                            "error": f"Request body exceeds {max_bytes} bytes",
                            "request_id": request_id,
                        },
                        headers={
                            "X-Request-Id": request_id,
                            "Cache-Control": CACHE_CONTROL_PRIVATE,
                        },
                    )

            actor = _actor_key(request)
            limit = _request_limit_for_path(path)
            route_key = _route_bucket(path)
            # Per-IP ceiling first (independent of path, defeating both
            # bearer-rotation and bogus-path-prefix rotation), then per-actor.
            allowed, retry_after = _check_rate_limit(
                key=_ip_key(request),
                limit=_ip_limit_per_min(),
                window_sec=_rate_limit_window_seconds(),
            )
            if allowed:
                allowed, retry_after = _check_rate_limit(
                    key=f"{actor}:{route_key}",
                    limit=limit,
                    window_sec=_rate_limit_window_seconds(),
                )
            if not allowed:
                return JSONResponse(
                    status_code=429,
                    content={
                        "success": False,
                        "error": "Rate limit exceeded",
                        "request_id": request_id,
                        "retry_after_seconds": retry_after,
                    },
                    headers={
                        "Retry-After": str(retry_after),
                        "X-Request-Id": request_id,
                        "Cache-Control": CACHE_CONTROL_PRIVATE,
                    },
                )

        try:
            response = await call_next(request)
        except Exception:
            elapsed_ms = int((time.monotonic() - start) * 1000)
            log_data = {
                "event": "request_error",
                "request_id": request_id,
                "method": method,
                "path": path,
                "duration_ms": elapsed_ms,
            }
            logger.exception(json.dumps(log_data, sort_keys=True))
            raise

        elapsed_ms = int((time.monotonic() - start) * 1000)
        log_data = {
            "event": "request_complete",
            "request_id": request_id,
            "method": method,
            "path": path,
            "status_code": response.status_code,
            "duration_ms": elapsed_ms,
        }
        logger.info(json.dumps(log_data, sort_keys=True))
        response.headers["X-Request-Id"] = request_id
        # Baseline security headers. The API is served over HTTPS via API
        # Gateway and returns JSON only, so these are unconditional; setdefault
        # lets an individual route override one when it has reason to.
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault(
            "Strict-Transport-Security", "max-age=31536000; includeSubDomains"
        )
        # Fail-closed cache policy defense-in-depth:
        #   - Any authenticated/header-bearing request or error/4xx/5xx response
        #     MUST NEVER be stored in shared caches.
        #   - Routes that did not explicitly opt into public caching default to
        #     private, no-store.
        #   - Always include Vary: Authorization, X-Groups-Token on non-exempt
        #     responses so CDNs never mix responses across auth contexts.
        if response.status_code >= 400 or has_auth_headers(request):
            response.headers["Cache-Control"] = CACHE_CONTROL_PRIVATE
            if "etag" in response.headers:
                del response.headers["etag"]
        else:
            response.headers.setdefault("Cache-Control", CACHE_CONTROL_PRIVATE)
        merge_vary_header(response.headers, VARY_AUTH_HEADERS)
        return response
