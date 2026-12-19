"""Dataset and file preview for MDF v2.

Provides preview capabilities so researchers can inspect data
before downloading entire datasets.

Supported previews:
- CSV/TSV: First N rows, column statistics
- JSON: Structure/schema, first N keys
- Text: First N lines
- Images: Dimensions, format info
- Binary: File info only
"""

import base64
import csv
import hashlib
import io
import json
import os
from typing import Any, Callable, Dict, List, Optional

from v2.read_cache import (
    get_cached_artifact,
    get_cached_public_preview,
    is_public_published_record,
    record_fingerprint,
    set_cached_artifact,
    set_cached_public_preview,
)
from v2.storage import get_storage_backend


def preview_csv(content: bytes, max_rows: int = 20) -> Dict[str, Any]:
    """Preview a CSV file."""
    try:
        text = content.decode("utf-8")
    except UnicodeDecodeError:
        text = content.decode("latin-1")

    reader = csv.reader(io.StringIO(text))
    rows = list(reader)

    if not rows:
        return {"type": "csv", "empty": True}

    headers = rows[0] if rows else []
    data_rows = rows[1:max_rows + 1]
    total_rows = len(rows) - 1  # Exclude header

    # Calculate column statistics
    columns = []
    for i, header in enumerate(headers):
        col_values = [row[i] for row in rows[1:] if i < len(row)]

        # Try to detect numeric columns
        numeric_values = []
        for v in col_values:
            try:
                numeric_values.append(float(v))
            except (ValueError, TypeError):
                pass

        col_info = {
            "name": header,
            "index": i,
            "non_null_count": len([v for v in col_values if v]),
            "sample_values": col_values[:5],
        }

        if len(numeric_values) > len(col_values) * 0.5:  # Mostly numeric
            col_info["type"] = "numeric"
            if numeric_values:
                col_info["min"] = min(numeric_values)
                col_info["max"] = max(numeric_values)
                col_info["mean"] = sum(numeric_values) / len(numeric_values)
        else:
            col_info["type"] = "string"
            unique = set(col_values)
            col_info["unique_count"] = len(unique)
            if len(unique) <= 10:
                col_info["unique_values"] = list(unique)[:10]

        columns.append(col_info)

    return {
        "type": "csv",
        "headers": headers,
        "columns": columns,
        "total_rows": total_rows,
        "preview_rows": len(data_rows),
        "rows": data_rows,
        "truncated": total_rows > max_rows,
    }


def preview_json(content: bytes, max_keys: int = 50) -> Dict[str, Any]:
    """Preview a JSON file."""
    try:
        data = json.loads(content.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        return {"type": "json", "error": str(e)}

    def summarize(obj, depth=0, max_depth=3):
        """Recursively summarize JSON structure."""
        if depth >= max_depth:
            return {"_truncated": True, "_type": type(obj).__name__}

        if isinstance(obj, dict):
            result = {}
            for i, (k, v) in enumerate(obj.items()):
                if i >= max_keys:
                    result["_more_keys"] = len(obj) - max_keys
                    break
                result[k] = summarize(v, depth + 1, max_depth)
            return result
        elif isinstance(obj, list):
            if not obj:
                return []
            # Show first few items
            sample = [summarize(item, depth + 1, max_depth) for item in obj[:3]]
            if len(obj) > 3:
                sample.append({"_more_items": len(obj) - 3})
            return sample
        else:
            return obj

    return {
        "type": "json",
        "structure": summarize(data),
        "size_bytes": len(content),
        "is_array": isinstance(data, list),
        "is_object": isinstance(data, dict),
        "top_level_keys": list(data.keys())[:20] if isinstance(data, dict) else None,
        "array_length": len(data) if isinstance(data, list) else None,
    }


def preview_text(content: bytes, max_lines: int = 50) -> Dict[str, Any]:
    """Preview a text file."""
    try:
        text = content.decode("utf-8")
    except UnicodeDecodeError:
        try:
            text = content.decode("latin-1")
        except UnicodeDecodeError:
            return {"type": "text", "error": "Unable to decode as text"}

    lines = text.split("\n")
    total_lines = len(lines)

    return {
        "type": "text",
        "total_lines": total_lines,
        "preview_lines": min(max_lines, total_lines),
        "lines": lines[:max_lines],
        "truncated": total_lines > max_lines,
        "size_bytes": len(content),
    }


def preview_binary(content: bytes, filename: str) -> Dict[str, Any]:
    """Preview info for binary files."""
    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""

    info = {
        "type": "binary",
        "size_bytes": len(content),
        "extension": ext,
    }

    # Check for known magic bytes
    if content[:4] == b"\x89PNG":
        info["format"] = "PNG image"
        # Parse PNG dimensions
        if len(content) > 24:
            width = int.from_bytes(content[16:20], "big")
            height = int.from_bytes(content[20:24], "big")
            info["dimensions"] = {"width": width, "height": height}

    elif content[:2] == b"\xff\xd8":
        info["format"] = "JPEG image"

    elif content[:4] == b"PK\x03\x04":
        info["format"] = "ZIP archive"

    elif content[:8] == b"\x89HDF\r\n\x1a\n":
        info["format"] = "HDF5 file"

    elif content[:4] == b"CDF\x01" or content[:4] == b"CDF\x02":
        info["format"] = "NetCDF file"

    elif ext in ("npy", "npz"):
        info["format"] = "NumPy array"

    elif ext == "cif":
        info["format"] = "Crystallographic Information File"
        # Try to extract basic CIF info
        try:
            text = content.decode("utf-8")
            for line in text.split("\n")[:100]:
                if line.startswith("_chemical_formula_sum"):
                    info["formula"] = line.split(None, 1)[1].strip().strip("'\"")
                elif line.startswith("_symmetry_space_group_name"):
                    info["space_group"] = line.split(None, 1)[1].strip().strip("'\"")
        except Exception:
            pass

    return info


def generate_preview(
    content: bytes,
    filename: str,
    content_type: str = "",
    max_rows: int = 20,
    max_lines: int = 50,
) -> Dict[str, Any]:
    """Generate a preview for any file type."""
    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else ""

    # Determine preview type
    if ext in ("csv", "tsv") or "csv" in content_type:
        return preview_csv(content, max_rows)

    elif ext == "json" or "json" in content_type:
        return preview_json(content)

    elif ext in ("txt", "md", "log", "py", "yaml", "yml", "xml", "html") or "text" in content_type:
        return preview_text(content, max_lines)

    else:
        # Try to detect if it's text
        try:
            sample = content[:1000].decode("utf-8")
            # Check if it looks like text (mostly printable)
            printable = sum(1 for c in sample if c.isprintable() or c in "\n\r\t")
            if printable > len(sample) * 0.9:
                return preview_text(content, max_lines)
        except UnicodeDecodeError:
            pass

        return preview_binary(content, filename)


def get_cached_profile(record: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Parse ``record['dataset_profile']`` with public-only bounded caching.

    Avoids re-running ``json.loads`` on large dataset profiles on every
    ``/preview/{id}``, ``/preview/{id}/files``, and ``/preview/{id}/sample``
    request while strictly refusing to cache private, restricted, or
    unpublished dataset profiles.
    """
    if not isinstance(record, dict):
        return None
    raw = record.get("dataset_profile")
    if raw is None:
        return None

    cacheable = is_public_published_record(record)
    fp = ""
    if cacheable:
        fp = record_fingerprint(record)
        cached = get_cached_artifact(
            "profile",
            str(record.get("source_id") or ""),
            str(record.get("version") or ""),
            fp,
        )
        if cached is not None:
            return cached

    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except Exception:
            return None
    elif isinstance(raw, dict):
        parsed = raw
    else:
        return None

    if not isinstance(parsed, dict):
        return None

    if cacheable:
        set_cached_artifact("profile", record, fp, parsed)
    return parsed


def get_cached_listing_profile(
    source_id: str,
    version: str,
    loader: Callable[[], Optional[Dict[str, Any]]],
    *,
    is_public: bool,
    cache_key: str = "listing",
    ttl_seconds: Optional[float] = None,
) -> Optional[Dict[str, Any]]:
    """Load an S3/storage listing profile JSON with strict public-only caching.

    When ``is_public=False``, bypasses the shared cache completely so private
    or restricted listing profiles can never leak across callers.
    """
    if is_public:
        cached = get_cached_public_preview(
            source_id, version, cache_key, "listing-profile", variant="listing"
        )
        if cached is not None:
            return cached

    profile = loader()
    if profile is not None and is_public:
        set_cached_public_preview(
            source_id,
            version,
            cache_key,
            "listing-profile",
            profile,
            is_public=True,
            variant="listing",
            ttl_seconds=ttl_seconds,
        )
    return profile


def generate_cached_preview(
    source_id: str,
    version: str,
    path: str,
    content: bytes,
    filename: str,
    *,
    is_public: bool,
    content_type: str = "",
    max_rows: int = 20,
    max_lines: int = 50,
    ttl_seconds: Optional[float] = None,
) -> Dict[str, Any]:
    """Generate a file preview with strict public-only bounded caching."""
    content_hash = ""
    variant = f"{filename}:{content_type}:{max_rows}:{max_lines}"
    if is_public:
        content_hash = hashlib.blake2b(content, digest_size=12).hexdigest()
        cached = get_cached_public_preview(
            source_id, version, path, content_hash, variant=variant
        )
        if cached is not None:
            return cached

    preview = generate_preview(
        content,
        filename,
        content_type=content_type,
        max_rows=max_rows,
        max_lines=max_lines,
    )
    if is_public:
        set_cached_public_preview(
            source_id,
            version,
            path,
            content_hash,
            preview,
            is_public=True,
            variant=variant,
            ttl_seconds=ttl_seconds,
        )
    return preview


