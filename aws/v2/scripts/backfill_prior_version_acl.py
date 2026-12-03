#!/usr/bin/env python3
"""Apply a restricted dataset's ACL to its older versions (one-off backfill).

WHY

Visibility is checked per version record: ``GET /card/{id}?version=1.0``,
``/citation?version=``, ``/versions``, ``/stats`` and ``/versions/{id}/diff``
all ask ``can_view_dataset`` about the specific row they read. Since the
security-ux-hardening branch, restricting a published dataset copies the
stricter ACL onto every prior version (``edit_metadata`` and the publish
worker's ``_propagate_stricter_acl_on_publish``). Datasets restricted BEFORE
that change were never rewritten: their newest published version is restricted
but older versions still say ``["public"]``, so anyone can read them by version.
Such a dataset is only repaired the next time it is published again. This
script repairs all of them now.

WHAT IT CHANGES

For every dataset whose newest PUBLISHED version has a non-public ACL:

  * each OLDER version (lower version number than that newest published one)
    whose ACL is broader — public, unreadable, or naming a principal the newest
    version does not — gets the newest published version's ACL;
  * only the ``acl`` attribute changes. ``updated_at`` is NOT bumped (this is a
    visibility repair, not a content edit; bumping it would reorder listings).

Left alone, and reported:

  * datasets whose newest published version is public (nothing to tighten);
  * versions NEWER than the newest published one (pending, approved, rejected):
    they carry their own requested ACL and are only served to owners/curators;
  * older versions that are already as strict or stricter (a subset ACL);
  * datasets whose newest published ACL cannot be read — fix those by hand.

No index rebuild is needed afterwards: the Globus Search entry, the author index
and the embedding snapshot all describe only the newest published version,
which is already restricted.

SAFETY

  * Dry run by default; ``--execute`` writes, and prod also needs
    ``--allow-prod``.
  * Each dataset is rewritten under its publish lock (the same lock the publish
    worker holds), each row is re-read inside the lock immediately before the
    write, and writes use targeted ``update_submission_acl`` (updating only the
    ``acl`` attribute without bumping ``updated_at``) so concurrent
    ``view_count``, ``download_count``, ``link_health``, or metadata updates
    are never clobbered. A dataset whose lock is busy is reported as ``locked``
    and can be re-run.
  * Per-dataset errors are captured in ``errors`` so a single transient failure
    never aborts before printing the report. Exits non-zero when any dataset is
    unreadable, errored, or locked during ``--execute``.
  * Idempotent: a second run reports nothing to change.

USAGE

  python v2/scripts/backfill_prior_version_acl.py --env staging            # dry run
  python v2/scripts/backfill_prior_version_acl.py --env staging --execute
  python v2/scripts/backfill_prior_version_acl.py --env prod --execute --allow-prod
  python v2/scripts/backfill_prior_version_acl.py --env staging --source-id mdf-abc --execute
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

STORE_SCAN_LIMIT = 1_000_000
DEFAULT_LOCK_WAIT_SECONDS = 10.0


def _version_key(value: Any) -> List[Tuple[int, int, str]]:
    return [
        (0, int(p), "") if p.isdigit() else (1, 0, p)
        for p in str(value or "0").split(".")
    ]


def _is_broader(prior_acl: Optional[List[str]], target_acl: List[str]) -> bool:
    """True when ``prior_acl`` lets in someone ``target_acl`` does not.

    An unreadable prior ACL (``None``) counts as broader: fail closed.
    A ``target_acl`` containing ``"public"`` is never considered narrower.
    """
    from v2.submission_utils import normalize_acl

    target_norm = normalize_acl(target_acl)
    if not target_norm or "public" in target_norm:
        return False
    if prior_acl is None:
        return True
    prior_norm = normalize_acl(prior_acl)
    if "public" in prior_norm:
        return True
    return bool(set(prior_norm) - set(target_norm))


def plan_dataset(versions: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Decide what to rewrite for one dataset's version rows (pure; no I/O).

    Returns ``{"action": ..., "target_acl": [...], "versions": [...]}`` where
    ``action`` is one of ``public``, ``unpublished``, ``unreadable``,
    ``consistent`` or ``update``, and ``versions`` lists the version strings
    that would get ``target_acl``.
    """
    from v2.submission_utils import normalize_acl, resolve_record_acl

    published = [v for v in versions if v.get("status") == "published" and v.get("version")]
    if not published:
        return {"action": "unpublished", "target_acl": None, "versions": []}

    newest = max(published, key=lambda r: _version_key(r["version"]))
    target = resolve_record_acl(newest)
    if target is None:
        return {"action": "unreadable", "target_acl": None, "versions": []}
    target = normalize_acl(target)
    if not target or "public" in target:
        return {"action": "public", "target_acl": target, "versions": []}

    newest_key = _version_key(newest["version"])
    to_update = sorted(
        (
            v["version"]
            for v in versions
            if v.get("version")
            and _version_key(v["version"]) < newest_key
            and _is_broader(resolve_record_acl(v), target)
        ),
        key=_version_key,
    )
    return {
        "action": "update" if to_update else "consistent",
        "target_acl": target,
        "versions": to_update,
    }


def _apply_dataset(store, source_id: str, lock_wait_seconds: float) -> Dict[str, Any]:
    """Re-plan from fresh rows under the publish lock and write only ``acl``."""
    from v2.store import PublishLockUnavailable, publish_lock
    from v2.submission_utils import resolve_record_acl

    try:
        with publish_lock(store, source_id, wait_seconds=lock_wait_seconds):
            fresh_plan = plan_dataset(store.list_versions(source_id) or [])
            written: List[str] = []
            for version in fresh_plan["versions"]:
                row = store.get_submission(source_id, version)
                if row is None:
                    continue
                if not _is_broader(resolve_record_acl(row), fresh_plan["target_acl"]):
                    continue
                store.update_submission_acl(
                    source_id,
                    version,
                    fresh_plan["target_acl"],
                    preserve_updated_at=True,
                )
                written.append(version)
            return {"status": "written", "versions": written, "target_acl": fresh_plan["target_acl"]}
    except PublishLockUnavailable:
        return {"status": "locked", "versions": []}


def backfill(
    store,
    execute: bool,
    source_ids: Optional[List[str]] = None,
    limit: Optional[int] = None,
    lock_wait_seconds: float = DEFAULT_LOCK_WAIT_SECONDS,
) -> Dict[str, Any]:
    """Plan (and with ``execute``, apply) the backfill across the store."""
    if source_ids:
        by_source = {sid: list(store.list_versions(sid) or []) for sid in source_ids}
    else:
        by_source: Dict[str, List[Dict[str, Any]]] = {}
        for record in store.list_all(limit=STORE_SCAN_LIMIT):
            source_id = record.get("source_id")
            if not source_id or record.get("version") == "__publish_lock__":
                continue
            by_source.setdefault(source_id, []).append(record)

    counts = {"public": 0, "unpublished": 0, "unreadable": 0, "consistent": 0, "update": 0}
    planned: List[Dict[str, Any]] = []
    unreadable: List[str] = []
    errors: List[Dict[str, str]] = []
    for source_id in sorted(by_source):
        try:
            plan = plan_dataset(by_source[source_id])
        except Exception as exc:
            errors.append({"source_id": source_id, "error": str(exc)})
            continue
        counts[plan["action"]] += 1
        if plan["action"] == "unreadable":
            unreadable.append(source_id)
        elif plan["action"] == "update":
            planned.append({"source_id": source_id, **plan})

    if limit is not None:
        planned = planned[:limit]

    report: Dict[str, Any] = {
        "mode": "execute" if execute else "dry-run",
        "datasets_scanned": len(by_source),
        **{f"datasets_{k}": v for k, v in counts.items()},
        "unreadable_source_ids": unreadable,
        "datasets_to_update": len(planned),
        "versions_to_update": sum(len(p["versions"]) for p in planned),
        "planned": [
            {"source_id": p["source_id"], "versions": p["versions"], "target_acl": p["target_acl"]}
            for p in planned
        ],
    }

    if execute:
        written = 0
        locked: List[str] = []
        for item in planned:
            try:
                outcome = _apply_dataset(store, item["source_id"], lock_wait_seconds)
            except Exception as exc:
                errors.append({"source_id": item["source_id"], "error": str(exc)})
                continue
            if outcome["status"] == "locked":
                locked.append(item["source_id"])
            written += len(outcome["versions"])
        report["versions_written"] = written
        report["locked_source_ids"] = locked
    report["errors"] = errors
    return report


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--env", choices=["dev", "staging", "prod"], required=True)
    parser.add_argument("--execute", action="store_true",
                        help="Write the changes (default: dry run that only reports).")
    parser.add_argument("--allow-prod", action="store_true",
                        help="Required to write the prod store.")
    parser.add_argument("--source-id", action="append", dest="source_ids", default=None,
                        help="Only this dataset (repeatable).")
    parser.add_argument("--limit", type=int, default=None,
                        help="Rewrite at most N datasets (smoke test).")
    parser.add_argument("--lock-wait-seconds", type=float, default=DEFAULT_LOCK_WAIT_SECONDS,
                        help="How long to wait for a dataset's publish lock.")
    parser.add_argument("--no-stack", action="store_true",
                        help="Use env vars as-is instead of reading the deployed stack config.")
    parser.add_argument("--json", action="store_true", help="Print the report as JSON.")
    args = parser.parse_args(argv)

    if args.env == "prod" and args.execute and not args.allow_prod:
        print("FATAL: writing the prod store requires --allow-prod.", file=sys.stderr)
        return 2

    if not args.no_stack:
        from v2.scripts.ingest_converted_datasets import apply_env, resolve_env_from_stack

        apply_env(resolve_env_from_stack(args.env))

    from v2.store import get_store

    report = backfill(
        get_store(),
        execute=args.execute,
        source_ids=args.source_ids,
        limit=args.limit,
        lock_wait_seconds=args.lock_wait_seconds,
    )
    report = {"env": args.env, **report}

    if args.json:
        print(json.dumps(report, indent=2, default=str))
    else:
        for key, value in report.items():
            if key == "planned":
                for item in value:
                    print(f"  {item['source_id']}: v{', v'.join(item['versions'])} -> {item['target_acl']}")
                continue
            print(f"{key}: {value}")
        if not args.execute:
            print("DRY RUN: pass --execute to write.")

    if report.get("unreadable_source_ids") or report.get("errors"):
        return 1
    if args.execute and report.get("locked_source_ids"):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
