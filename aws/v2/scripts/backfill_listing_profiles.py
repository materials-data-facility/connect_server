#!/usr/bin/env python3
"""Backfill listing-only dataset profiles for published records.

Profiles are built only for stream-backed submissions
(``async_jobs._process_profile_submission``), so no migrated dataset has one:
its card has no size, no file count, and ``/preview/{id}/files`` answers 404.
This script fills that gap from a directory LISTING alone — names, sizes and
extensions, never file contents.

For each dataset whose newest published version has no ``dataset_profile``
(the same selection ``reindex_search_from_store`` uses):

1. Resolve the data root from ``data_sources[0]``
   (``globus://<endpoint>/<path>/``), else from the HTTPS mirror in
   ``download_url`` (``https://data.materialsdatafacility.org/<path>/`` is the
   NCSA MDF collection).
2. List it recursively with Globus Transfer ``operation_ls`` — the walk
   ``mdf clone`` does (``mdf.core.agent._ls_recursive``) — using the server's
   confidential client.
3. Write ``file_count``, ``total_bytes`` and a minimal profile::

       {"profile_kind": "listing", "total_files", "total_bytes",
        "formats": {ext: {"count", "bytes"}},
        "files": [{"path", "filename", "size_bytes", "format"}],  # <= 2 000
        "truncated": bool}

   through ``store.update_listing_profile`` (never replaces an existing
   profile, never bumps ``updated_at``).
4. Reindex the record, so ``size_bytes`` / ``file_count`` reach search.

Serial, one record at a time. A record that fails (no data root, listing
error, listing timeout, write conflict, ingest failure) is logged and
skipped; a summary is printed at the end. Records are processed in
source_id order, so ``--resume-from <source_id>`` restarts an interrupted run.

Dry run is the default and touches nothing but reads (store scan or query,
Globus listing). Writing requires ``--apply``; prod also needs --allow-prod.

Usage (from aws/):
  python v2/scripts/backfill_listing_profiles.py --env staging \\
      --source-id foundry_g4mp2_solvation --source-id bennett_origin_metalinsulator_metals
  python v2/scripts/backfill_listing_profiles.py --env staging --limit 20
  python v2/scripts/backfill_listing_profiles.py --env staging --apply --sleep 1
  python v2/scripts/backfill_listing_profiles.py --env staging --apply --resume-from m
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from v2.scripts.ingest_converted_datasets import (  # noqa: E402
    LEGACY_SEARCH_INDEX_UUID,
    apply_env,
    resolve_env_from_stack,
)
from v2.scripts.reindex_search_from_store import (  # noqa: E402
    STORE_SCAN_LIMIT,
    select_index_records,
)

#: Per-file entries kept in the stored profile; totals always cover every file.
MAX_PROFILE_FILES = 2000
#: Globus Transfer returns at most this many entries per ``operation_ls``.
GLOBUS_LS_PAGE_MAX = 100_000
#: Wall-clock cap on listing one dataset, in seconds.
DEFAULT_LISTING_TIMEOUT = 600
#: Per-request cap on one ``operation_ls`` call, in seconds.
LISTING_HTTP_TIMEOUT = 30
#: Ingest confirmation budget per record when applying.
INGEST_WAIT_SECONDS = 60

NCSA_ENDPOINT_ID = "82f1b5c6-6e9b-11e5-ba47-22000b92c6ec"
NCSA_HTTPS_BASE = "https://data.materialsdatafacility.org/"

#: ``formats`` key for files with no usable extension.
NO_EXTENSION = "(none)"


class ListingError(RuntimeError):
    """A directory could not be listed completely; totals would be wrong."""


# --- data root ----------------------------------------------------------------


def resolve_data_root(record: Dict[str, Any]) -> Optional[Tuple[str, str]]:
    """``(endpoint_id, directory_path)`` to list, or None when nothing is listable."""
    from v2.metadata import parse_metadata

    meta = parse_metadata(record)
    sources = list(meta.data_sources or [])
    first = sources[0] if sources else ""
    if first.startswith("globus://"):
        rest = first[len("globus://"):]
        slash = rest.find("/")
        if slash > 0:
            return rest[:slash], _as_dir(rest[slash:])
    download_url = meta.download_url or ""
    if download_url.startswith(NCSA_HTTPS_BASE):
        return NCSA_ENDPOINT_ID, _as_dir("/" + download_url[len(NCSA_HTTPS_BASE):])
    return None


def _as_dir(path: str) -> str:
    return path if path.endswith("/") else path + "/"


# --- listing ------------------------------------------------------------------


class GlobusLister:
    """``operation_ls`` with the server's confidential client (read-only)."""

    def __init__(self, transfer_client: Any):
        self._tc = transfer_client

    def ls(self, endpoint_id: str, path: str) -> List[Dict[str, Any]]:
        return list(self._tc.operation_ls(endpoint_id, path=path))


def server_transfer_client() -> Any:
    """TransferClient from GLOBUS_CLIENT_ID/SECRET, with a bounded transport.

    Same grant as ``v2.transfer._get_server_transfer_client``; built here so a
    hung listing call is capped at LISTING_HTTP_TIMEOUT.
    """
    import globus_sdk

    client_id = os.environ.get("GLOBUS_CLIENT_ID")
    client_secret = os.environ.get("GLOBUS_CLIENT_SECRET")
    if not client_id or not client_secret:
        raise RuntimeError("GLOBUS_CLIENT_ID and GLOBUS_CLIENT_SECRET are required to list files")
    auth = globus_sdk.ConfidentialAppAuthClient(client_id, client_secret)
    tokens = auth.oauth2_client_credentials_tokens(
        requested_scopes="urn:globus:auth:scope:transfer.api.globus.org:all",
    )
    token = tokens.by_resource_server["transfer.api.globus.org"]["access_token"]
    return globus_sdk.TransferClient(
        authorizer=globus_sdk.AccessTokenAuthorizer(token),
        transport_params={"http_timeout": LISTING_HTTP_TIMEOUT, "max_retries": 2},
    )


def file_extension(filename: str) -> str:
    """Lower-case extension, or NO_EXTENSION (``POSCAR``, ``.hidden``, ``a.b-c``)."""
    stem, dot, ext = filename.rpartition(".")
    if not dot or not stem or not ext.isalnum() or len(ext) > 10:
        return NO_EXTENSION
    return ext.lower()


def build_listing_profile(
    lister: Any,
    endpoint_id: str,
    root: str,
    *,
    source_id: str,
    timeout: Optional[float] = DEFAULT_LISTING_TIMEOUT,
    max_files: int = MAX_PROFILE_FILES,
    clock: Callable[[], float] = time.monotonic,
) -> Dict[str, Any]:
    """Walk ``root`` and summarise it. Raises ListingError on any failed listing.

    Directories are visited depth-first in name order, so the kept file
    entries are deterministic. Totals count every file, not only the kept ones.
    """
    deadline = clock() + timeout if timeout else None
    total_files = 0
    total_bytes = 0
    formats: Dict[str, Dict[str, int]] = {}
    files: List[Dict[str, Any]] = []

    stack = [root]
    while stack:
        directory = stack.pop()
        if deadline is not None and clock() > deadline:
            raise ListingError(f"listing timed out after {total_files} file(s) at {directory}")
        try:
            entries = lister.ls(endpoint_id, directory)
        except Exception as exc:
            raise ListingError(f"could not list {directory}: {exc}") from exc
        if len(entries) >= GLOBUS_LS_PAGE_MAX:
            raise ListingError(f"{directory} has {len(entries)}+ entries; one listing page cannot hold it")

        subdirs: List[str] = []
        for entry in sorted(entries, key=lambda e: str(e.get("name") or "")):
            name = str(entry.get("name") or "")
            if not name:
                continue
            if entry.get("type", entry.get("DATA_TYPE")) == "dir":
                subdirs.append(f"{directory}{name}/")
                continue
            size = int(entry.get("size") or 0)
            ext = file_extension(name)
            total_files += 1
            total_bytes += size
            bucket = formats.setdefault(ext, {"count": 0, "bytes": 0})
            bucket["count"] += 1
            bucket["bytes"] += size
            if len(files) < max_files:
                files.append({
                    "path": f"{directory}{name}"[len(root):],
                    "filename": name,
                    "size_bytes": size,
                    "format": ext,
                })
        # Reversed so the stack pops them in name order.
        stack.extend(reversed(subdirs))

    return {
        "source_id": source_id,
        "profile_kind": "listing",
        "profiled_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "root": f"globus://{endpoint_id}{root}",
        "total_files": total_files,
        "total_bytes": total_bytes,
        "formats": formats,
        "files": files,
        "truncated": total_files > len(files),
    }


# --- selection ----------------------------------------------------------------


def _has_profile(record: Dict[str, Any]) -> bool:
    return record.get("dataset_profile") not in (None, "", {})


def select_candidates(
    records: Iterable[Dict[str, Any]],
    *,
    source_ids: Optional[List[str]] = None,
    resume_from: Optional[str] = None,
) -> Tuple[List[Tuple[Dict[str, Any], int]], Dict[str, int]]:
    """Newest published version per dataset that still lacks a profile, in id order."""
    selected, stats = select_index_records(list(records))
    wanted = set(source_ids or [])
    out: List[Tuple[Dict[str, Any], int]] = []
    already = 0
    for record, version_count in selected:
        source_id = record["source_id"]
        if wanted and source_id not in wanted:
            continue
        if resume_from and source_id < resume_from:
            continue
        if _has_profile(record):
            already += 1
            continue
        out.append((record, version_count))
    return out, {
        "published_datasets": stats["entries_to_ingest"],
        "already_profiled": already,
        "candidates": len(out),
    }


def load_records(store: Any, source_ids: Optional[List[str]]) -> List[Dict[str, Any]]:
    """Every stored row (full scan), or just the named datasets' versions."""
    if not source_ids:
        return store.list_all(limit=STORE_SCAN_LIMIT)
    rows: List[Dict[str, Any]] = []
    for source_id in source_ids:
        versions = store.list_versions(source_id)
        if not versions:
            legacy = store.get_by_legacy_source_id(source_id)
            if legacy:
                print(f"note: {source_id} is a legacy id for {legacy['source_id']}", file=sys.stderr)
                versions = store.list_versions(legacy["source_id"])
        if not versions:
            print(f"note: {source_id} not found in the store", file=sys.stderr)
        rows.extend(versions)
    return rows


# --- run ----------------------------------------------------------------------


def _top_formats(formats: Dict[str, Dict[str, int]], n: int = 5) -> str:
    ranked = sorted(formats.items(), key=lambda kv: (-kv[1]["bytes"], kv[0]))[:n]
    return ", ".join(f"{ext}:{v['count']}" for ext, v in ranked) or "-"


def run(
    candidates: List[Tuple[Dict[str, Any], int]],
    *,
    lister: Any,
    store: Any,
    search: Any = None,
    apply: bool = False,
    limit: Optional[int] = None,
    sleep: float = 0.0,
    timeout: Optional[float] = DEFAULT_LISTING_TIMEOUT,
    out=sys.stdout,
) -> Dict[str, Any]:
    """Process candidates serially. Returns the summary; never raises per record."""
    if apply and search is None:
        raise ValueError("apply needs a search client to reindex with")
    summary: Dict[str, Any] = {
        "mode": "apply" if apply else "dry-run",
        "processed": 0,
        "listed": 0,
        "written": 0,
        "reindexed": 0,
        "no_data_root": 0,
        "failed": 0,
        "failures": [],
        "last_source_id": None,
    }
    todo = candidates[:limit] if limit is not None else candidates

    for index, (record, version_count) in enumerate(todo):
        source_id = record["source_id"]
        version = record["version"]
        summary["processed"] += 1
        summary["last_source_id"] = source_id

        def fail(stage: str, error: Any) -> None:
            summary["failed"] += 1
            summary["failures"].append({
                "source_id": source_id, "version": version, "stage": stage, "error": str(error),
            })
            print(f"FAIL  {source_id} v{version} [{stage}] {error}", file=out)

        root = resolve_data_root(record)
        if root is None:
            summary["no_data_root"] += 1
            print(f"SKIP  {source_id} v{version} no globus:// data source or MDF download_url", file=out)
        else:
            endpoint_id, path = root
            try:
                profile = build_listing_profile(
                    lister, endpoint_id, path, source_id=source_id, timeout=timeout,
                )
            except ListingError as exc:
                fail("list", exc)
                profile = None
            if profile is not None:
                summary["listed"] += 1
                print(
                    f"{'WRITE' if apply else 'WOULD'} {source_id} v{version} {profile['root']} "
                    f"files={profile['total_files']} bytes={profile['total_bytes']} "
                    f"kept={len(profile['files'])} truncated={profile['truncated']} "
                    f"formats=[{_top_formats(profile['formats'])}]",
                    file=out,
                )
                if apply:
                    _apply_one(store, search, record, version_count, profile, summary, fail)

        if sleep and index < len(todo) - 1:
            time.sleep(sleep)

    return summary


def _apply_one(store, search, record, version_count, profile, summary, fail) -> None:
    source_id, version = record["source_id"], record["version"]
    try:
        store.update_listing_profile(
            source_id, version, json.dumps(profile),
            profile["total_files"], profile["total_bytes"],
        )
    except Exception as exc:
        fail("write", exc)
        return
    summary["written"] += 1
    try:
        fresh = store.get_submission(source_id, version) or record
        result = search.ingest(fresh, version_count=version_count, wait_seconds=INGEST_WAIT_SECONDS)
    except Exception as exc:
        fail("reindex", exc)
        return
    if result.get("success") and result.get("confirmed", True):
        summary["reindexed"] += 1
    else:
        fail("reindex", result.get("error") or "ingest not confirmed")


# --- entry point --------------------------------------------------------------


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--env", choices=["dev", "staging", "prod"], required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", default=True,
                      help="List and report only (the default).")
    mode.add_argument("--apply", action="store_true",
                      help="Write profiles to the store and reindex each record.")
    parser.add_argument("--allow-prod", action="store_true", help="Required to --apply on prod.")
    parser.add_argument("--source-id", action="append", default=None,
                        help="Only this dataset (repeatable). Default: every published dataset.")
    parser.add_argument("--limit", type=int, default=None, help="Process at most N datasets.")
    parser.add_argument("--resume-from", default=None,
                        help="Skip datasets whose source_id sorts before this one.")
    parser.add_argument("--sleep", type=float, default=0.5,
                        help="Seconds to pause between datasets (default 0.5).")
    parser.add_argument("--listing-timeout", type=float, default=DEFAULT_LISTING_TIMEOUT,
                        help="Seconds allowed to list one dataset (default 600).")
    parser.add_argument("--no-stack", action="store_true",
                        help="Use env vars as-is instead of reading the deployed stack config.")
    args = parser.parse_args(argv)

    if not args.no_stack:
        apply_env(resolve_env_from_stack(args.env))
    if os.environ.get("SEARCH_INDEX_UUID", "") == LEGACY_SEARCH_INDEX_UUID:
        print("FATAL: refusing to run against the LEGACY v1 production index.", file=sys.stderr)
        return 2
    if args.apply and args.env == "prod" and not args.allow_prod:
        print("FATAL: --apply on prod requires --allow-prod.", file=sys.stderr)
        return 2
    if args.apply and os.environ.get("USE_MOCK_SEARCH", "").lower() == "true":
        print("FATAL: resolved config uses mock search; the reindex would be a no-op.",
              file=sys.stderr)
        return 2

    # Config-reading modules are imported only after the env is resolved.
    from v2.store import get_store

    store = get_store()
    candidates, stats = select_candidates(
        load_records(store, args.source_id),
        source_ids=args.source_id,
        resume_from=args.resume_from,
    )
    print(
        f"env={args.env} store={os.environ.get('STORE_BACKEND', '?')}:"
        f"{os.environ.get('DYNAMO_SUBMISSIONS_TABLE', '-')} "
        f"index={os.environ.get('SEARCH_INDEX_UUID', '-')} "
        f"mode={'apply' if args.apply else 'dry-run'} " + " ".join(f"{k}={v}" for k, v in stats.items()),
        file=sys.stderr,
    )

    search = None
    if args.apply:
        from v2.search_client import get_search_client

        search = get_search_client()

    summary: Dict[str, Any] = {}
    try:
        summary = run(
            candidates,
            lister=GlobusLister(server_transfer_client()),
            store=store,
            search=search,
            apply=args.apply,
            limit=args.limit,
            sleep=args.sleep,
            timeout=args.listing_timeout,
        )
    except KeyboardInterrupt:
        print("\ninterrupted; rerun with --resume-from <last source_id shown>", file=sys.stderr)
        return 130

    summary.update(stats)
    print(json.dumps(summary, indent=2, default=str))
    if not args.apply:
        print("DRY RUN: nothing was written. Pass --apply to write and reindex.", file=sys.stderr)
    return 1 if summary["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
