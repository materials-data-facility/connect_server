"""One license spelling across /search (both paths) and the dataset card.

The cases mirror mdf-next2 lib/display.test.ts (normalizeLicense) so the API
and the web pages agree on every canonical form.
"""

import json

import pytest

from v2.dataset_card import build_dataset_card
from v2.metadata import License, license_display, normalize_license
from v2.search import _format_dataset_result
from v2.search_client import _result_from_content


@pytest.mark.parametrize(
    "raw, expected",
    [
        # Every string here appears verbatim in the staging search index.
        ("CC-BY-4.0", "CC-BY-4.0"),
        ("Creative Commons Attribution 4.0", "CC-BY-4.0"),
        ("CC-BY 4.0", "CC-BY-4.0"),
        ("CC0 1.0 Universal", "CC0-1.0"),
        ("https://creativecommons.org/publicdomain/zero/1.0/", "CC0-1.0"),
        ("Attribution 3.0 United States", "CC-BY-3.0-US"),
        ("Attribution-ShareAlike 3.0 United States", "CC-BY-SA-3.0-US"),
        ("Attribution-NonCommercial 3.0 United States", "CC-BY-NC-3.0-US"),
        ("Attribution-NonCommercial-ShareAlike 3.0 United States", "CC-BY-NC-SA-3.0-US"),
        ("Attribution-NonCommercial-NoDerivs 3.0 United States", "CC-BY-NC-ND-3.0-US"),
        ("http://creativecommons.org/licenses/by/3.0/us/", "CC-BY-3.0-US"),
        ("http://creativecommons.org/licenses/by-nc-sa/3.0/us/", "CC-BY-NC-SA-3.0-US"),
        ("MIT License", "MIT"),
        # Other spellings.
        ("CC BY 4.0", "CC-BY-4.0"),
        ("cc-by-4.0", "CC-BY-4.0"),
        ("Creative Commons Attribution 4.0 International", "CC-BY-4.0"),
        ("Creative Commons Attribution-ShareAlike 4.0 International License", "CC-BY-SA-4.0"),
        ("CC BY-NC 4.0", "CC-BY-NC-4.0"),
        ("CC0", "CC0-1.0"),
        ("The MIT License", "MIT"),
        ("GNU General Public License v3.0", "GPL-3.0"),
        ("GPLv3", "GPL-3.0"),
        ("Apache License 2.0", "Apache-2.0"),
        ("BSD 3-Clause License", "BSD-3-Clause"),
        ("Mozilla Public License 2.0", "MPL-2.0"),
        ("The Unlicense", "Unlicense"),
        # SPDX ids are fixed points.
        ("CC0-1.0", "CC0-1.0"),
        ("CC-BY-SA-4.0", "CC-BY-SA-4.0"),
        ("CC-BY-NC-4.0", "CC-BY-NC-4.0"),
        ("GPL-3.0", "GPL-3.0"),
        ("Apache-2.0", "Apache-2.0"),
        ("BSD-3-Clause", "BSD-3-Clause"),
    ],
)
def test_normalize_license(raw, expected):
    assert normalize_license(raw) == expected


def test_unknown_names_pass_through_trimmed():
    notice = "©2012 copyright by the U.S. Secretary of Commerce. All rights reserved."
    assert normalize_license(notice) == notice
    assert normalize_license("  Custom lab license  ") == "Custom lab license"
    # A CC-looking name with a word it does not recognise is not guessed at.
    assert normalize_license("Attribution required on reuse") == "Attribution required on reuse"


@pytest.mark.parametrize("raw", [None, "", "   ", 4])
def test_blank_is_none(raw):
    assert normalize_license(raw) is None


def test_license_display_prefers_identifier_then_name():
    assert license_display(License(name="Creative Commons Attribution 4.0", identifier="CC-BY-4.0")) == "CC-BY-4.0"
    assert license_display(License(name="Creative Commons Attribution 4.0")) == "CC-BY-4.0"
    assert license_display(License(name="Lab terms v2")) == "Lab terms v2"
    assert license_display(License(name="", identifier="")) is None
    assert license_display(None) is None


def _record(license_value):
    return {
        "source_id": "lic",
        "version": "1.0",
        "status": "published",
        "dataset_mdata": json.dumps({
            "title": "License dataset",
            "authors": [{"name": "A B"}],
            "data_sources": ["https://x.org/a.csv"],
            "license": license_value,
        }),
    }


@pytest.mark.parametrize(
    "license_value, expected",
    [
        ({"name": "Creative Commons Attribution 4.0"}, "CC-BY-4.0"),
        ({"name": "CC-BY 4.0", "identifier": "CC-BY-4.0"}, "CC-BY-4.0"),
        ({"name": "Lab terms"}, "Lab terms"),
    ],
)
def test_card_and_fallback_search_emit_the_normalised_license(license_value, expected):
    record = _record(license_value)
    assert build_dataset_card(record)["license"] == expected
    assert _format_dataset_result(record, 1.0)["license"] == expected


def test_card_and_fallback_search_without_license():
    record = _record(None)
    assert "license" not in build_dataset_card(record)
    assert _format_dataset_result(record, 1.0)["license"] is None


@pytest.mark.parametrize(
    "content",
    [
        {"source_id": "x", "license": "Creative Commons Attribution 4.0"},
        {"source_id": "x", "license": "CC-BY 4.0"},
        # A pre-flatten entry still in the index.
        {"mdf": {"source_id": "x"}, "dc": {"license": "CC BY 4.0"}},
    ],
)
def test_indexed_search_results_are_normalised_at_response_time(content):
    assert _result_from_content(content)["license"] == "CC-BY-4.0"


def test_indexed_search_result_without_license_is_none():
    assert _result_from_content({"source_id": "x", "license": ""})["license"] is None
