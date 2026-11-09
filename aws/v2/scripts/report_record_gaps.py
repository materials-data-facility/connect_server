#!/usr/bin/env python3
"""Report metadata gaps on published records as CSV (read-only).

One row per dataset (its newest published version, as served by search and
the detail page) that has at least one of these gaps:

- ``empty_description`` — no description text.
- ``no_license`` — no license name or identifier.
- ``test_like`` — a title that reads as a test (``^test\\b`` or
  ``test submission``, case-insensitive) or a DOI under the DataCite test
  prefix ``10.23677``.
- ``no_keywords`` — no non-blank keyword.
- ``identical_affiliations`` — a multi-author record on which every author
  carries the same non-empty affiliation list. Often legitimate (one lab), but
  it is also what a publishing tool that applied one list to everyone leaves
  behind (``foundry_g4mp2_solvation``: eight authors, the same three
  institutions each). ``shared_affiliation_count`` > 1 is the stronger signal.

Usage (from aws/):
  python v2/scripts/report_record_gaps.py --env staging --out gaps.csv
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from v2.metadata import license_display, parse_metadata  # noqa: E402
from v2.scripts.ingest_converted_datasets import apply_env, resolve_env_from_stack  # noqa: E402
from v2.scripts.reindex_search_from_store import (  # noqa: E402
    STORE_SCAN_LIMIT,
    select_index_records,
)

TEST_TITLE = re.compile(r"^test\b|test submission", re.IGNORECASE)
DATACITE_TEST_PREFIX = "10.23677/"

GAPS = (
    "empty_description",
    "no_license",
    "test_like",
    "no_keywords",
    "identical_affiliations",
)

COLUMNS = [
    "source_id",
    "version",
    "title",
    "organization",
    "doi",
    "author_count",
    *GAPS,
    "shared_affiliation_count",
    "shared_affiliations",
    "gaps",
]


def _strip_doi(value: Any) -> str:
    doi = str(value or "").strip().lower()
    for prefix in ("https://doi.org/", "http://doi.org/", "doi:"):
        if doi.startswith(prefix):
            doi = doi[len(prefix):]
    return doi


def classify_record(record: Dict[str, Any]) -> Dict[str, Any]:
    """Gap flags and context for one record (every column of the CSV)."""
    meta = parse_metadata(record)
    title = (meta.title or "").strip()
    dois = [_strip_doi(record.get("doi")), _strip_doi(record.get("dataset_doi"))]

    affiliation_lists = [
        tuple(a.strip() for a in (author.affiliations or []) if a and a.strip())
        for author in meta.authors
    ]
    identical = (
        len(affiliation_lists) > 1
        and all(affiliation_lists)
        and len(set(affiliation_lists)) == 1
    )
    shared = list(affiliation_lists[0]) if identical else []

    flags = {
        "empty_description": not (meta.description or "").strip(),
        "no_license": license_display(meta.license) is None,
        "test_like": bool(TEST_TITLE.search(title))
        or any(d.startswith(DATACITE_TEST_PREFIX) for d in dois),
        "no_keywords": not any((k or "").strip() for k in meta.keywords or []),
        "identical_affiliations": identical,
    }
    return {
        "source_id": record.get("source_id"),
        "version": record.get("version"),
        "title": title,
        "organization": record.get("organization") or meta.organization or "",
        "doi": record.get("doi") or record.get("dataset_doi") or "",
        "author_count": len(meta.authors),
        **flags,
        "shared_affiliation_count": len(shared),
        "shared_affiliations": "; ".join(shared),
        "gaps": ";".join(name for name in GAPS if flags[name]),
    }


def build_report(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Rows with at least one gap, plus per-gap counts over all published datasets."""
    selected, _stats = select_index_records(records)
    rows: List[Dict[str, Any]] = []
    counts: Counter = Counter()
    errors: List[Dict[str, str]] = []
    for record, _version_count in selected:
        try:
            row = classify_record(record)
        except Exception as exc:  # one unreadable record must not sink the report
            errors.append({"source_id": str(record.get("source_id")), "error": str(exc)})
            continue
        for name in GAPS:
            counts[name] += int(bool(row[name]))
        if row["gaps"]:
            rows.append(row)
    return {
        "published_datasets": len(selected),
        "with_gaps": len(rows),
        "counts": {name: counts[name] for name in GAPS},
        "errors": errors,
        "rows": rows,
    }


def write_csv(rows: List[Dict[str, Any]], path: str) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=COLUMNS)
        writer.writeheader()
        for row in rows:
            writer.writerow({
                key: (int(value) if isinstance(value, bool) else value)
                for key, value in row.items()
            })


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--env", choices=["dev", "staging", "prod"], required=True)
    parser.add_argument("--out", required=True, help="CSV path to write.")
    parser.add_argument("--no-stack", action="store_true",
                        help="Use env vars as-is instead of reading the deployed stack config.")
    args = parser.parse_args(argv)

    if not args.no_stack:
        apply_env(resolve_env_from_stack(args.env))

    from v2.store import get_store

    report = build_report(get_store().list_all(limit=STORE_SCAN_LIMIT))
    write_csv(report["rows"], args.out)
    print(
        f"{report['with_gaps']} of {report['published_datasets']} published datasets have gaps "
        f"-> {args.out}",
        file=sys.stderr,
    )
    for name, count in report["counts"].items():
        print(f"  {name}: {count}", file=sys.stderr)
    if report["errors"]:
        print(f"  unreadable records: {len(report['errors'])} {report['errors'][:5]}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
