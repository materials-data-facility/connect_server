#!/usr/bin/env python3
"""Backfill pre-built static public JSON cards (``cards/{source_id}.json``) to S3.

Usage:
    # Dry run against staging DynamoDB table (shows how many public datasets would be written)
    STORE_BACKEND=dynamo DYNAMO_SUBMISSIONS_TABLE=mdf-submissions-staging \
      PUBLIC_CARDS_BUCKET=mdf-public-cards-staging-<ACCOUNT_ID> \
      PYTHONPATH=aws python3 aws/v2/scripts/backfill_static_cards.py --dry-run

    # Execute backfill with 8 worker threads (skips CloudFront per-item invalidation
    # unless --invalidate is passed; for a full initial backfill, S3 writes alone suffice)
    STORE_BACKEND=dynamo DYNAMO_SUBMISSIONS_TABLE=mdf-submissions-staging \
      PUBLIC_CARDS_BUCKET=mdf-public-cards-staging-<ACCOUNT_ID> \
      PYTHONPATH=aws python3 aws/v2/scripts/backfill_static_cards.py --execute --workers 8
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Set

from v2.static_cards import (
    S3StaticCardStorage,
    build_public_static_bundle,
    get_static_card_storage,
    sync_static_card,
)
from v2.store import get_store


def _collect_source_ids(store, explicit_ids: List[str], limit: int) -> List[str]:
    if explicit_ids:
        return explicit_ids[:limit] if limit > 0 else explicit_ids

    seen: Set[str] = set()
    # Use the lightweight projected candidate scan when available.
    if hasattr(store, "list_fanout_candidates"):
        rows = store.list_fanout_candidates(limit=100_000)
    elif hasattr(store, "list_by_status"):
        rows = store.list_by_status(["published"], limit=100_000)
    elif hasattr(store, "list_all"):
        rows = store.list_all(limit=100_000)
    else:
        rows = []

    for row in rows:
        sid = row.get("source_id")
        if sid:
            seen.add(str(sid))

    ordered = sorted(seen)
    return ordered[:limit] if limit > 0 else ordered


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backfill static public dataset card JSON files.")
    parser.add_argument("--execute", action="store_true", help="Actually write/delete objects in S3/local storage.")
    parser.add_argument("--dry-run", action="store_true", help="Build bundles without writing (default if --execute omitted).")
    parser.add_argument("--source-id", action="append", default=[], help="Specific source_id(s) to sync (repeatable).")
    parser.add_argument("--limit", type=int, default=0, help="Max datasets to process (0 = all).")
    parser.add_argument("--workers", type=int, default=8, help="Concurrent worker threads (default: 8).")
    parser.add_argument("--no-related", action="store_true", help="Skip co-author related lookups for faster backfill.")
    parser.add_argument(
        "--invalidate",
        action="store_true",
        help="Also send per-object CloudFront invalidations (usually unnecessary for initial backfill).",
    )
    args = parser.parse_args(argv)

    execute = bool(args.execute) and not bool(args.dry_run)
    store = get_store()
    source_ids = _collect_source_ids(store, args.source_id, args.limit)
    print(f"Found {len(source_ids)} candidate dataset(s) (mode={'EXECUTE' if execute else 'DRY-RUN'}).")

    if not source_ids:
        return 0

    storage = None
    if execute:
        bucket = (os.environ.get("PUBLIC_CARDS_BUCKET") or "").strip()
        if bucket and not args.invalidate:
            storage = S3StaticCardStorage(bucket, distribution_id=None)
        else:
            storage = get_static_card_storage()
        if not storage.enabled:
            print(
                "ERROR: Set PUBLIC_CARDS_BUCKET (or PUBLIC_CARDS_LOCAL_DIR) before running --execute.",
                file=sys.stderr,
            )
            return 2

    t0 = time.monotonic()
    counts: Dict[str, int] = {"written": 0, "deleted": 0, "skipped": 0, "error": 0}
    total_bytes = 0

    def _run_one(sid: str) -> Dict[str, object]:
        if not execute:
            bundle = build_public_static_bundle(
                store, sid, include_related=not args.no_related
            )
            return {"action": "written" if bundle else "deleted", "source_id": sid, "bytes": 0}
        return sync_static_card(
            store, sid, storage=storage, include_related=not args.no_related
        )

    workers = max(1, min(args.workers, 32))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(_run_one, sid): sid for sid in source_ids}
        done = 0
        for fut in as_completed(futures):
            done += 1
            res = fut.result()
            action = str(res.get("action") or "error")
            counts[action] = counts.get(action, 0) + 1
            total_bytes += int(res.get("bytes") or 0)
            if done % 100 == 0 or done == len(source_ids):
                elapsed = time.monotonic() - t0
                print(
                    f"  [{done}/{len(source_ids)}] written={counts['written']} "
                    f"deleted={counts['deleted']} error={counts['error']} ({elapsed:.1f}s)"
                )

    elapsed = time.monotonic() - t0
    kb = total_bytes / 1024.0
    print(
        f"Done in {elapsed:.1f}s: written={counts['written']}, deleted={counts['deleted']}, "
        f"skipped={counts['skipped']}, error={counts['error']} ({kb:.1f} KiB written)."
    )
    return 1 if counts["error"] > 0 else 0


if __name__ == "__main__":
    raise SystemExit(main())
