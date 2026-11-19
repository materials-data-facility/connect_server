"""Curation handlers for MDF v2.

Provides API endpoints for curators to review, approve, or reject submissions.
This replaces the Globus Automate weboption-based curation workflow.

Curation states:
- pending_curation: Awaiting curator review
- approved: Curator approved, ready for DOI/indexing
- rejected: Curator rejected with reason
- published: DOI minted and indexed

Endpoints:
- GET /curation/pending - List submissions awaiting curation
- GET /curation/{source_id} - Get submission details for curation
- POST /curation/{source_id}/approve - Approve a submission
- POST /curation/{source_id}/reject - Reject a submission
"""

import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from v2.doi_utils import landing_url
from v2.metadata import parse_metadata, to_datacite
from v2.search_client import _detail_base
from v2.store import get_store as get_submission_store


# Curators can be defined by user ID or group
CURATOR_USER_IDS = {
    entry.strip()
    for entry in os.environ.get("CURATOR_USER_IDS", "").split(",")
    if entry.strip()
}

CURATOR_GROUP_IDS = {
    entry.strip()
    for entry in os.environ.get("CURATOR_GROUP_IDS", "").split(",")
    if entry.strip()
}


def _portal_url() -> str:
    """Canonical detail base shared with Globus Search subject identities."""
    return _detail_base().rstrip("/")


def _is_curator(auth: Dict[str, Any]) -> bool:
    """Check if the authenticated user is a curator."""
    from v2.app.auth import _allow_local_dev_auth, get_auth_mode

    user_id = auth.get("user_id", "")

    curator_user_ids = {
        entry.strip()
        for entry in os.environ.get("CURATOR_USER_IDS", "").split(",")
        if entry.strip()
    }
    curator_group_ids = {
        entry.strip()
        for entry in os.environ.get("CURATOR_GROUP_IDS", "").split(",")
        if entry.strip()
    }

    if user_id in curator_user_ids:
        return True

    group_info = auth.get("group_info", "{}")
    if isinstance(group_info, str):
        try:
            group_info = json.loads(group_info)
        except Exception:
            group_info = {}

    user_groups = set(group_info.keys()) if isinstance(group_info, dict) else set()
    if user_groups & curator_group_ids:
        return True

    if (
        get_auth_mode() == "dev"
        and _allow_local_dev_auth()
        and os.environ.get("ALLOW_ALL_CURATORS", "").strip().lower() in ("true", "1", "yes")
    ):
        return True

    return False


def _extract_title(submission: Dict[str, Any]) -> str:
    """Extract title from submission metadata."""
    meta = parse_metadata(submission)
    return meta.title


def _extract_doi_metadata(submission: Dict[str, Any]) -> Dict[str, Any]:
    """Extract DataCite-compatible metadata dict from a submission."""
    meta = parse_metadata(submission)
    source_id = submission.get("source_id", "unknown")

    doi_payload = to_datacite(
        meta,
        doi="",
        url=f"{_portal_url()}/{source_id}",
        source_id=source_id,
        created_at=submission.get("created_at"),
        published_at=submission.get("published_at"),
    )

    attrs = doi_payload["data"]["attributes"]
    doi_metadata = {
        "titles": attrs.get("titles", []),
        "creators": attrs.get("creators", []),
        "publisher": attrs.get("publisher", "Materials Data Facility"),
        "publication_year": attrs.get("publicationYear", datetime.now().year),
    }
    if attrs.get("descriptions"):
        doi_metadata["descriptions"] = attrs["descriptions"]
    if attrs.get("subjects"):
        doi_metadata["subjects"] = attrs["subjects"]
    if attrs.get("rightsList"):
        doi_metadata["rightsList"] = attrs["rightsList"]
    if attrs.get("fundingReferences"):
        doi_metadata["fundingReferences"] = attrs["fundingReferences"]
    if attrs.get("relatedIdentifiers"):
        doi_metadata["relatedIdentifiers"] = attrs["relatedIdentifiers"]

    return doi_metadata


def _find_dataset_doi(all_versions: List[Dict[str, Any]]) -> Optional[str]:
    """Find the dataset (concept) DOI from prior published versions."""
    for v in all_versions:
        ddoi = v.get("dataset_doi")
        if ddoi:
            return ddoi
    # Fallback: look for doi on any published version
    for v in all_versions:
        if v.get("doi") and v.get("status") == "published":
            return v["doi"]
    return None


def _mint_doi_for_submission(
    submission: Dict[str, Any],
    all_versions: Optional[List[Dict[str, Any]]] = None,
    mint_doi: bool = True,
) -> Dict[str, Any]:
    """Mint or update a DOI for an approved submission.

    Version-aware logic:
    - First version (no prior DOI): mint dataset DOI, store as both doi and dataset_doi
    - Subsequent + mint_doi=True: mint version-specific DOI with -v suffix,
      add IsVersionOf relation, update dataset DOI metadata + HasVersion
    - Subsequent + mint_doi=False: no new DOI, but update dataset DOI metadata
      on DataCite to reflect this version
    """
    from v2.datacite import get_datacite_client
    from v2.search import dataset_is_public

    if not dataset_is_public(submission):
        # Never publish restricted dataset metadata (title, authors, abstract,
        # keywords, funding) as a public findable DataCite DOI.
        return {
            "success": True,
            "skipped": True,
            "doi": None,
            "dataset_doi": _find_dataset_doi(all_versions or []),
            "reason": "Public findable DataCite DOI minting is disabled for restricted datasets",
        }

    try:
        client = get_datacite_client()
        source_id = submission.get("source_id", "unknown")
        version = submission.get("version", "1.0")
        doi_metadata = _extract_doi_metadata(submission)

        dataset_doi = _find_dataset_doi(all_versions or [])

        if not dataset_doi:
            if not mint_doi:
                # First version with mint_doi=False: no DOI at all
                client.close()
                return {"success": True, "doi": None, "dataset_doi": None}
            # First version: mint the dataset DOI
            result = client.mint_doi(
                source_id=source_id,
                metadata=doi_metadata,
                url=landing_url(source_id),
                publish=True,
                related_identifiers=doi_metadata.get("relatedIdentifiers"),
            )
            if result.get("success"):
                result["dataset_doi"] = result["doi"]
            client.close()
            return result

        # Subsequent version
        if mint_doi:
            # Mint a version-specific DOI with -v{version} suffix
            version_suffix = client._generate_suffix(source_id) + f"-v{version}"
            related = [
                {
                    "relatedIdentifier": dataset_doi,
                    "relatedIdentifierType": "DOI",
                    "relationType": "IsVersionOf",
                }
            ]
            # Merge external relations (e.g. cross-publish provenance)
            for ri in doi_metadata.get("relatedIdentifiers", []):
                related.append(ri)
            result = client.mint_doi(
                source_id=source_id,
                metadata=doi_metadata,
                url=landing_url(source_id, version),
                publish=True,
                doi_suffix=version_suffix,
                related_identifiers=related,
                source_version=version,
            )

            # Also update the dataset DOI metadata to reflect latest version
            # and add HasVersion pointing to the new version DOI. Repointing
            # the landing URL to the unversioned detail page keeps the concept
            # DOI resolving to the latest version — including DOIs migrated
            # from v1, whose registered URLs pin a specific version.
            if result.get("success"):
                version_doi = result["doi"]
                has_version = [
                    {
                        "relatedIdentifier": version_doi,
                        "relatedIdentifierType": "DOI",
                        "relationType": "HasVersion",
                    }
                ]
                client.update_metadata(
                    doi=dataset_doi,
                    metadata=doi_metadata,
                    url=landing_url(source_id),
                    related_identifiers=has_version,
                )
                result["dataset_doi"] = dataset_doi

            client.close()
            return result
        else:
            # No new DOI — update the dataset DOI metadata on DataCite and
            # repoint its landing URL at the unversioned detail page so the
            # concept DOI resolves to the latest version (v1-era DOIs are
            # registered against version-pinned URLs).
            update_result = client.update_metadata(
                doi=dataset_doi,
                metadata=doi_metadata,
                url=landing_url(source_id),
            )
            client.close()
            return {
                "success": update_result.get("success", False),
                "dataset_doi": dataset_doi,
                "doi": None,
                "metadata_updated": True,
            }

    except Exception as e:
        return {"success": False, "error": str(e)}
