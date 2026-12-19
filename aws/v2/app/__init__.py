import logging
import os
import uuid

from fastapi import Depends, FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse

from v2.app.auth import get_auth, is_curator, is_submitter
from v2.app.middleware import configure_app_middleware

from v2.config import configure_logging

configure_logging()
logger = logging.getLogger(__name__)

_OPENAPI_TAGS = [
    {"name": "health", "description": "Service health and caller authentication diagnostics."},
    {"name": "submissions", "description": "Dataset submission, versioning, metadata editing, and lifecycle management."},
    {"name": "cards", "description": "Dataset cards, detail slugs, and formatted citations."},
    {"name": "search", "description": "Full-text, faceted, semantic, and related-dataset discovery."},
    {"name": "preview", "description": "Dataset file listings and tabular/text data previews."},
    {"name": "covers", "description": "Dataset cover photo uploads, selection, and serving."},
    {"name": "curation", "description": "Curator review queue, approval, and rejection workflows."},
    {"name": "admin", "description": "Curator administration for sync, embeddings, and link health."},
]

app = FastAPI(
    title="MDF Connect v2",
    version="2.1.0",
    description=(
        "Materials Data Facility Connect v2 API for submitting, curating, "
        "discovering, citing, and inspecting scientific datasets."
    ),
    openapi_tags=_OPENAPI_TAGS,
)

_cors_raw = os.environ.get("CORS_ALLOWED_ORIGINS", "*")
_cors_origins = [o.strip() for o in _cors_raw.split(",") if o.strip()] if _cors_raw != "*" else ["*"]
_cors_allow_credentials = "*" not in _cors_origins

configure_app_middleware(app)
# Compress JSON responses >= 1 KB before CORS wraps them (Starlette runs
# middleware in LIFO order: CORS outermost -> GZip -> security/logging).
app.add_middleware(GZipMiddleware, minimum_size=1000)
# Register CORSMiddleware AFTER configure_app_middleware: Starlette applies
# middleware in LIFO order, so CORS runs outermost — OPTIONS preflights do not
# consume rate-limit quota and early 413/429 responses carry CORS headers.
app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization", "X-User-Id", "X-User-Email", "X-User-Name", "X-Globus-Token", "X-MDF-Token", "X-Groups-Token"],
    allow_credentials=_cors_allow_credentials,
)


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    request_id = uuid.uuid4().hex[:12]
    logger.exception("Unhandled exception request_id=%s path=%s", request_id, request.url.path)
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error", "request_id": request_id},
        headers={"Cache-Control": "private, no-store"},
    )


@app.get("/health", tags=["health"])
async def health():
    return {"status": "ok", "service": "mdf-v2"}


@app.get("/auth/check", tags=["health"])
async def auth_check(
    auth=Depends(get_auth),
):
    """Pre-flight auth check: returns identity and permissions.

    CLI calls this before file upload to catch auth/group issues early.
    """
    return {
        "success": True,
        "user_id": auth.user_id,
        "name": auth.name,
        "email": auth.user_email,
        "is_submitter": is_submitter(auth),
        "is_curator": is_curator(auth),
        "groups": list((auth.group_info or {}).keys()),
    }


from v2.app.routers import submissions, search, cards, curation, preview, admin, covers  # noqa: E402
# from v2.app.routers import streams  # noqa: E402  — disabled until stream feature is ready
# from v2.app.routers import files  # noqa: E402  — disabled until stream feature is ready

app.include_router(submissions.router, tags=["submissions"])
# app.include_router(streams.router)  — disabled until stream feature is ready
# app.include_router(files.router)  — disabled until stream feature is ready
app.include_router(search.router, tags=["search"])
app.include_router(cards.router, tags=["cards"])
app.include_router(curation.router, tags=["curation"])
app.include_router(preview.router, tags=["preview"])
app.include_router(covers.router, tags=["covers"])
app.include_router(admin.router, tags=["admin"])
