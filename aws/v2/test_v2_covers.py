"""Tests for dataset cover photos (non-versioned, upload + dataset-file, ACLs, S3)."""

import io
import json
import os
from typing import Any, Dict, List, Optional

import httpx
import pytest
from fastapi.testclient import TestClient
from PIL import Image

from v2.app import app
from v2.app.middleware import reset_middleware_state
from v2.async_jobs import JOB_INGEST_COVER_PHOTO, process_job
from v2.covers import (
    CoverError,
    S3CoverStorage,
    normalize_cover_image,
    reset_cover_storage,
    validate_dataset_relative_path,
)
from v2.store import COVER_PHOTO_VERSION, get_store, reset_store


def _make_png(width: int = 800, height: int = 500, *, rgba: bool = False) -> bytes:
    mode = "RGBA" if rgba else "RGB"
    color = (40, 100, 200, 128) if rgba else (40, 100, 200)
    img = Image.new(mode, (width, height), color)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _make_jpeg(width: int = 2400, height: int = 1600) -> bytes:
    img = Image.new("RGB", (width, height), (20, 80, 140))
    exif = img.getexif()
    exif[0x010E] = "Sensitive GPS / Camera Note"
    buf = io.BytesIO()
    img.save(buf, format="JPEG", exif=exif.tobytes())
    return buf.getvalue()


@pytest.fixture
def env_setup(tmp_path, monkeypatch):
    db_path = str(tmp_path / "test_covers.db")
    cover_dir = str(tmp_path / "covers")
    monkeypatch.setenv("STORE_BACKEND", "sqlite")
    monkeypatch.setenv("SQLITE_PATH", db_path)
    monkeypatch.setenv("COVER_LOCAL_DIR", cover_dir)
    monkeypatch.delenv("COVER_PHOTOS_BUCKET", raising=False)
    monkeypatch.setenv("AUTH_MODE", "dev")
    monkeypatch.setenv("LOCAL_DEV_AUTH", "true")
    monkeypatch.setenv("ALLOW_ALL_CURATORS", "false")
    monkeypatch.setenv("CURATOR_USER_IDS", "curator-1")
    monkeypatch.setenv("USE_MOCK_DATACITE", "true")
    monkeypatch.setenv("USE_MOCK_SEARCH", "true")
    monkeypatch.setenv("ASYNC_DISPATCH_MODE", "inline")
    reset_store()
    reset_cover_storage()
    reset_middleware_state()
    yield tmp_path
    reset_store()
    reset_cover_storage()
    reset_middleware_state()


def _headers(user_id: str = "owner-1") -> Dict[str, str]:
    return {
        "X-User-Id": user_id,
        "X-User-Email": f"{user_id}@example.org",
        "X-User-Name": user_id,
    }


def _publish_dataset(
    client: TestClient,
    *,
    owner: str = "owner-1",
    title: str = "Alloy Microstructure Dataset",
    data_sources: Optional[List[str]] = None,
    acl: Optional[List[str]] = None,
    cover_photo: Optional[Dict[str, Any]] = None,
    approve: bool = True,
) -> str:
    payload: Dict[str, Any] = {
        "title": title,
        "authors": [{"name": "Ada Lovelace"}],
        "description": "High-resolution microscopy data.",
        "data_sources": data_sources or ["https://example.org/datasets/alloy/"],
    }
    if acl is not None:
        payload["acl"] = acl
    if cover_photo is not None:
        payload["cover_photo"] = cover_photo

    res = client.post("/submit", json=payload, headers=_headers(owner))
    assert res.status_code == 200, res.text
    source_id = res.json()["source_id"]

    if approve:
        app_res = client.post(
            f"/curation/{source_id}/approve",
            json={"mint_doi": False},
            headers=_headers("curator-1"),
        )
        assert app_res.status_code == 200, app_res.text

    return source_id


def _upload_staged_cover(
    client: TestClient,
    image_bytes: bytes,
    *,
    user_id: str = "owner-1",
    content_type: str = "image/png",
) -> str:
    url_res = client.post(
        "/covers/upload-url",
        json={"content_type": content_type, "size_bytes": len(image_bytes)},
        headers=_headers(user_id),
    )
    assert url_res.status_code == 200, url_res.text
    data = url_res.json()
    upload_id = data["upload_id"]
    put_res = client.put(
        data["url"],
        content=image_bytes,
        headers={**_headers(user_id), "Content-Type": content_type},
    )
    assert put_res.status_code == 200, put_res.text
    return upload_id


# ---------------------------------------------------------------------------
# Normalization & path validation unit tests
# ---------------------------------------------------------------------------


def test_normalize_cover_resizes_strips_exif_and_builds_thumb():
    raw_jpg = _make_jpeg(2400, 1600)
    norm = normalize_cover_image(raw_jpg)

    assert norm.full_content_type == "image/jpeg"
    assert norm.width == 1600
    assert norm.height == 1067  # aspect preserved

    with Image.open(io.BytesIO(norm.full_bytes)) as full_img:
        assert full_img.size == (1600, 1067)
        assert len(full_img.getexif()) == 0  # EXIF stripped

    with Image.open(io.BytesIO(norm.thumb_bytes)) as thumb_img:
        assert max(thumb_img.size) == 360


def test_normalize_cover_preserves_alpha_png_for_full_and_jpeg_for_thumb():
    raw_png = _make_png(600, 400, rgba=True)
    norm = normalize_cover_image(raw_png)

    assert norm.full_content_type == "image/png"
    assert norm.full_ext == "png"
    assert norm.thumb_content_type == "image/jpeg"
    assert norm.width == 600
    assert norm.height == 400


@pytest.mark.parametrize(
    "bad_bytes",
    [
        b"",
        b"<svg xmlns='http://www.w3.org/2000/svg'><script>alert(1)</script></svg>",
        b"<!DOCTYPE html><html><body>not an image</body></html>",
        b"just plain text bytes that are not an image",
    ],
)
def test_normalize_cover_rejects_svg_html_and_corrupt_inputs(bad_bytes):
    with pytest.raises(CoverError) as exc_info:
        normalize_cover_image(bad_bytes)
    assert exc_info.value.status_code == 400


@pytest.mark.parametrize(
    "bad_path",
    [
        "",
        "   ",
        "../secret.png",
        "figures/../../etc/passwd",
        "/absolute/path.png",
        "https://evil.example/cover.png",
        "C:\\windows\\cover.png",
        "figures/diagram.svg",
        "figures/bad\x00.png",
    ],
)
def test_validate_dataset_relative_path_rejects_unsafe_paths(bad_path):
    with pytest.raises(CoverError):
        validate_dataset_relative_path(bad_path)


# ---------------------------------------------------------------------------
# End-to-end API flows & non-versioning invariant
# ---------------------------------------------------------------------------


def test_publish_time_cover_upload_and_non_versioned_post_publish_edits(env_setup):
    client = TestClient(app)
    img1 = _make_png(800, 500)
    upload_id = _upload_staged_cover(client, img1, user_id="owner-1")

    source_id = _publish_dataset(
        client,
        owner="owner-1",
        cover_photo={
            "upload_id": upload_id,
            "alt": "Initial micrograph",
            "caption": "20 um scale bar",
        },
        approve=True,
    )

    store = get_store()
    versions_before = store.list_versions(source_id)
    assert len(versions_before) == 1
    assert versions_before[0]["version"] == "1.0"
    mdata_before = versions_before[0]["dataset_mdata"]
    assert "cover_photo" not in mdata_before

    # Card & stable cover endpoint serve the cover photo publicly
    card_res = client.get(f"/card/{source_id}")
    assert card_res.status_code == 200
    cover = card_res.json()["card"]["cover_photo"]
    assert cover["status"] == "ready"
    assert cover["alt"] == "Initial micrograph"
    assert cover["caption"] == "20 um scale bar"
    assert cover["source_kind"] == "upload"
    assert cover["stable_url"].startswith(f"/datasets/{source_id}/cover")

    img_res = client.get(cover["stable_url"])
    assert img_res.status_code == 200
    assert img_res.headers["content-type"].startswith("image/")

    # Search results include cover_photo thumbnail via batch hydration
    search_res = client.get("/search", params={"q": "Alloy Microstructure"})
    assert search_res.status_code == 200
    hits = search_res.json()["results"]
    matching = [h for h in hits if h["source_id"] == source_id]
    assert len(matching) == 1
    assert matching[0]["cover_photo"]["thumb_url"]
    assert matching[0]["cover_photo"]["alt"] == "Initial micrograph"

    # Update alt/caption in-place — MUST NOT create a new version
    meta_res = client.post(
        f"/datasets/{source_id}/cover",
        json={"alt": "Updated micrograph alt", "caption": "50 um scale bar"},
        headers=_headers("owner-1"),
    )
    assert meta_res.status_code == 200
    assert meta_res.json()["cover_photo"]["alt"] == "Updated micrograph alt"
    assert meta_res.json()["cover_photo"]["caption"] == "50 um scale bar"

    # Replace image post-publish — MUST NOT create a new version
    img2 = _make_jpeg(1200, 900)
    upload_id_2 = _upload_staged_cover(
        client, img2, user_id="owner-1", content_type="image/jpeg"
    )
    replace_res = client.post(
        f"/datasets/{source_id}/cover",
        json={"upload_id": upload_id_2, "alt": "Second cover"},
        headers=_headers("owner-1"),
    )
    assert replace_res.status_code == 200
    assert replace_res.json()["cover_photo"]["width"] == 1200

    versions_after_edit = store.list_versions(source_id)
    assert len(versions_after_edit) == 1
    assert versions_after_edit[0]["version"] == "1.0"
    assert versions_after_edit[0]["dataset_mdata"] == mdata_before

    # Remove cover — MUST NOT create a new version
    del_res = client.delete(
        f"/datasets/{source_id}/cover", headers=_headers("owner-1")
    )
    assert del_res.status_code == 200
    assert del_res.json()["removed"] is True

    assert len(store.list_versions(source_id)) == 1
    assert client.get(f"/datasets/{source_id}/cover").status_code == 404
    card_after = client.get(f"/card/{source_id}").json()["card"]
    assert "cover_photo" not in card_after


def test_cover_acl_isolation_and_permissions(env_setup):
    client = TestClient(app)
    img = _make_png(500, 400)
    upload_id = _upload_staged_cover(client, img, user_id="owner-1")

    source_id = _publish_dataset(
        client,
        owner="owner-1",
        acl=["owner-1"],  # restricted dataset
        cover_photo={"upload_id": upload_id, "alt": "Private specimen"},
        approve=True,
    )

    # Anonymous caller gets 404 on both card and cover endpoint
    assert client.get(f"/card/{source_id}").status_code == 404
    assert client.get(f"/datasets/{source_id}/cover").status_code == 404

    # Other authenticated user gets 404 on GET and 403 on POST/DELETE
    assert client.get(
        f"/datasets/{source_id}/cover", headers=_headers("other-user")
    ).status_code == 404
    assert client.post(
        f"/datasets/{source_id}/cover",
        json={"alt": "hijack"},
        headers=_headers("other-user"),
    ).status_code == 403
    assert client.delete(
        f"/datasets/{source_id}/cover", headers=_headers("other-user")
    ).status_code == 403

    # Owner and curator can view the cover
    owner_cov = client.get(
        f"/datasets/{source_id}/cover", headers=_headers("owner-1")
    )
    assert owner_cov.status_code == 200
    assert "private" in owner_cov.headers.get("cache-control", "")

    curator_cov = client.get(
        f"/datasets/{source_id}/cover", headers=_headers("curator-1")
    )
    assert curator_cov.status_code == 200


def test_cross_user_staging_upload_hijacking_blocked(env_setup):
    client = TestClient(app)
    img = _make_png(400, 300)
    owner_upload_id = _upload_staged_cover(client, img, user_id="owner-1")

    other_dataset = _publish_dataset(client, owner="other-user", approve=True)
    res = client.post(
        f"/datasets/{other_dataset}/cover",
        json={"upload_id": owner_upload_id},
        headers=_headers("other-user"),
    )
    assert res.status_code == 404


def test_dataset_path_ingestion_and_candidates(env_setup, monkeypatch):
    client = TestClient(app)
    source_id = _publish_dataset(
        client,
        owner="owner-1",
        data_sources=["globus://82f1b5c6-6e9b-11e5-ba47-22000b92c6ec/mdf_open/alloy_01/"],
        approve=True,
    )

    # Seed dataset_profile with image + non-image files
    store = get_store()
    profile = {
        "total_files": 3,
        "total_bytes": 5000,
        "files": [
            {"path": "data/table.csv", "filename": "table.csv", "size_bytes": 1000},
            {"path": "figures/micrograph.png", "filename": "micrograph.png", "size_bytes": 2500},
            {"path": "cover.jpg", "filename": "cover.jpg", "size_bytes": 1500},
        ],
    }
    store.update_profile(source_id, "1.0", json.dumps(profile))

    cand_res = client.get(
        f"/datasets/{source_id}/cover/candidates", headers=_headers("owner-1")
    )
    assert cand_res.status_code == 200
    candidates = cand_res.json()["candidates"]
    assert [c["path"] for c in candidates] == ["cover.jpg", "figures/micrograph.png"]

    # Mock SSRF check + HTTP fetch for dataset-sourced image
    fetched_urls: List[str] = []
    sample_png = _make_png(900, 600)

    monkeypatch.setattr("v2.covers.admit_url", lambda url: None)

    def _mock_stream(self, method, url, **kwargs):
        fetched_urls.append(url)

        class _Resp:
            status_code = 200
            headers = {"content-type": "image/png", "content-length": str(len(sample_png))}

            def __enter__(self_inner):
                return self_inner

            def __exit__(self_inner, *args):
                return False

            def iter_bytes(self_inner, chunk_size=65536):
                yield sample_png

        return _Resp()

    monkeypatch.setattr(httpx.Client, "stream", _mock_stream)

    res = client.post(
        f"/datasets/{source_id}/cover",
        json={"dataset_path": "figures/micrograph.png", "alt": "From dataset"},
        headers=_headers("owner-1"),
    )
    assert res.status_code == 200, res.text
    cover = res.json()["cover_photo"]
    assert cover["source_kind"] == "dataset"
    assert cover["source_path"] == "figures/micrograph.png"
    assert cover["width"] == 900
    assert fetched_urls == [
        "https://data.materialsdatafacility.org/mdf_open/alloy_01/figures/micrograph.png"
    ]
    # Still version 1.0 only
    assert len(store.list_versions(source_id)) == 1


def test_dataset_path_ssrf_blocked(env_setup):
    client = TestClient(app)
    source_id = _publish_dataset(
        client,
        owner="owner-1",
        data_sources=["https://127.0.0.1/internal/"],
        approve=True,
    )
    res = client.post(
        f"/datasets/{source_id}/cover",
        json={"dataset_path": "secret.png"},
        headers=_headers("owner-1"),
    )
    assert res.status_code == 400
    assert "not allowed" in res.json()["detail"].lower()


def test_async_ingest_cover_job_and_delete_cleanup(env_setup, monkeypatch):
    client = TestClient(app)
    source_id = _publish_dataset(
        client,
        owner="owner-1",
        data_sources=["https://example.org/ds/"],
        approve=True,
    )

    sample_png = _make_png(640, 480)
    monkeypatch.setattr("v2.covers.admit_url", lambda url: None)

    def _mock_stream(self, method, url, **kwargs):
        class _Resp:
            status_code = 200
            headers = {"content-type": "image/png"}

            def __enter__(self_inner):
                return self_inner

            def __exit__(self_inner, *args):
                return False

            def iter_bytes(self_inner, chunk_size=65536):
                yield sample_png

        return _Resp()

    monkeypatch.setattr(httpx.Client, "stream", _mock_stream)

    job_result = process_job(
        JOB_INGEST_COVER_PHOTO,
        {"source_id": source_id, "dataset_path": "img/hero.png", "user_id": "owner-1"},
    )
    assert job_result["success"] is True
    assert get_store().get_cover(source_id)["status"] == "ready"

    # Deleting the only version removes the cover photo too
    del_res = client.post(
        f"/submissions/{source_id}/delete",
        json={"reason": "test cleanup"},
        headers=_headers("curator-1"),
    )
    assert del_res.status_code == 200
    assert get_store().get_cover(source_id) is None


def test_s3_cover_storage_presign_and_redirect(env_setup, monkeypatch):
    objects: Dict[str, Dict[str, Any]] = {}

    class _FakeBody:
        def __init__(self, data: bytes):
            self._data = data

        def read(self, n: int = -1) -> bytes:
            return self._data if n < 0 else self._data[:n]

    class _FakeS3:
        def generate_presigned_url(self, op, Params, ExpiresIn=3600):
            return f"https://s3.example.amazonaws.com/{Params['Bucket']}/{Params['Key']}?op={op}&exp={ExpiresIn}"

        def head_object(self, Bucket, Key):
            if Key not in objects:
                err = RuntimeError("NotFound")
                err.response = {"Error": {"Code": "404"}}
                raise err
            return {"ContentLength": len(objects[Key]["Body"])}

        def get_object(self, Bucket, Key):
            return {
                "Body": _FakeBody(objects[Key]["Body"]),
                "ContentType": objects[Key]["ContentType"],
            }

        def put_object(self, Bucket, Key, Body, ContentType, **kwargs):
            objects[Key] = {"Body": Body, "ContentType": ContentType}

        def delete_object(self, Bucket, Key):
            objects.pop(Key, None)

    fake_s3 = _FakeS3()
    s3_storage = S3CoverStorage("mdf-cover-photos-test-123", s3_client=fake_s3)
    monkeypatch.setattr("v2.covers.get_cover_storage", lambda: s3_storage)
    monkeypatch.setattr("v2.app.routers.covers.get_cover_storage", lambda: s3_storage)

    client = TestClient(app)
    source_id = _publish_dataset(client, owner="owner-1", approve=True)

    # Simulate direct S3 upload into staging key
    up_res = client.post(
        "/covers/upload-url",
        json={"content_type": "image/png", "size_bytes": 1024},
        headers=_headers("owner-1"),
    )
    assert up_res.status_code == 200
    upload_id = up_res.json()["upload_id"]
    assert "s3.example.amazonaws.com" in up_res.json()["url"]

    staging_key = s3_storage.staging_key("owner-1", upload_id)
    objects[staging_key] = {"Body": _make_png(700, 400), "ContentType": "image/png"}

    set_res = client.post(
        f"/datasets/{source_id}/cover",
        json={"upload_id": upload_id, "alt": "S3 cover"},
        headers=_headers("owner-1"),
    )
    assert set_res.status_code == 200
    cover = set_res.json()["cover_photo"]
    assert cover["url"].startswith("https://s3.example.amazonaws.com/mdf-cover-photos-test-123/covers/")
    assert cover["thumb_url"].startswith("https://s3.example.amazonaws.com/mdf-cover-photos-test-123/covers/")
    # Staging object cleaned up
    assert staging_key not in objects

    # Stable cover endpoint returns 302 redirect to presigned S3 URL
    redir = client.get(cover["stable_url"], follow_redirects=False)
    assert redir.status_code == 302
    assert redir.headers["location"].startswith("https://s3.example.amazonaws.com/")


def test_cover_sentinel_is_reserved_and_invisible_to_version_reads(env_setup):
    store = get_store()
    assert store.get_submission("any-id", COVER_PHOTO_VERSION) is None
    with pytest.raises(ValueError):
        store.put_submission({"source_id": "any-id", "version": COVER_PHOTO_VERSION})


@pytest.mark.parametrize("url, sent", [
    ("https://data.materialsdatafacility.org/mdf_open/x/fig.png", True),
    ("https://DATA.materialsdatafacility.org./mdf_open/x/fig.png", True),
    # Anyone can run a Globus server under this name.
    ("https://g-1a2b3c.fd635.8443.data.globus.org/x/fig.png", False),
    ("https://app.globus.org/x/fig.png", False),
    ("https://data.materialsdatafacility.org.evil.example/fig.png", False),
    ("https://data.materialsdatafacility.org@evil.example/fig.png", False),
])
def test_the_users_globus_token_only_goes_to_mdf_storage(monkeypatch, url, sent):
    from v2.covers import _download_with_ssrf_guard

    monkeypatch.setattr("v2.covers.admit_url", lambda _: None)
    seen: List[Optional[str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("authorization"))
        return httpx.Response(200, content=b"img")

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        _download_with_ssrf_guard(url, globus_token="secret", client=http)
    assert (seen == ["Bearer secret"]) is sent
    assert sent or "secret" not in str(seen)


def test_a_redirect_away_from_mdf_storage_drops_the_token(monkeypatch):
    from v2.covers import _download_with_ssrf_guard

    monkeypatch.setattr("v2.covers.admit_url", lambda _: None)
    seen: List[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.url.host, request.headers.get("authorization")))
        if request.url.host == "data.materialsdatafacility.org":
            return httpx.Response(302, headers={"location": "https://g-1.data.globus.org/fig.png"})
        return httpx.Response(200, content=b"img")

    with httpx.Client(transport=httpx.MockTransport(handler)) as http:
        _download_with_ssrf_guard(
            "https://data.materialsdatafacility.org/fig.png", globus_token="secret", client=http
        )
    assert seen == [
        ("data.materialsdatafacility.org", "Bearer secret"),
        ("g-1.data.globus.org", None),
    ]
