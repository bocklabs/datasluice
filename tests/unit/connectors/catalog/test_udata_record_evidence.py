from __future__ import annotations

import json
from typing import TYPE_CHECKING, cast

import pytest

from datasluice.connectors.catalog.udata import mapping
from datasluice.connectors.catalog.udata.wire import (
    activity_discussions,
    contact_visualization,
    dataservices,
    datasets,
    organizations,
    posts_reports,
    reuses,
    spatial,
    taxonomies,
    topics,
)
from datasluice.domain.catalog.redaction import MAX_METADATA_ENTRIES, TRUNCATED

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from datasluice.domain.catalog.models import MappingRecord


@pytest.mark.parametrize(
    "parser",
    [
        activity_discussions.parse_mapping,
        posts_reports.parse_mapping,
        reuses.parse_mapping,
        spatial.parse_mapping,
        dataservices.parse_mapping,
        topics.parse_mapping,
        taxonomies.parse_mapping,
    ],
)
def test_family_records_preserve_runtime_data_but_exclude_all_values_from_evidence(
    parser: Callable[[object, str], MappingRecord],
) -> None:
    payload = {
        "id": "private-identifier",
        "name": "Private Person",
        "email": "private@example.test",
        "content": "private-discussion-or-notification",
        "url": "http://private-origin.example.test/",
        "locale": {"fr": "private-translated-value"},
        "extension-with-private-name": "unrecognized-private-value",
        "rows": [{"token": "private-credential"}] * 100,
    }
    record = parser(payload, "udata/test-evidence")

    evidence = json.dumps(record.to_evidence_dict())
    assert "private" not in evidence
    assert "object" in evidence
    assert "string" in evidence
    assert TRUNCATED in evidence
    assert record.payload["name"] == "Private Person"
    assert record.payload["email"] == "private@example.test"
    assert len(cast("tuple[object, ...]", record.payload["rows"])) == 100
    assert "private@example.test" not in json.dumps(record.to_dict())


@pytest.mark.parametrize(
    "parser", [contact_visualization.parse_contact_point, contact_visualization.parse_visualization]
)
def test_contact_and_visualization_evidence_excludes_names_contacts_and_private_origins(
    parser: Callable[[object], MappingRecord],
) -> None:
    record = parser(
        {
            "id": "private-identifier",
            "name": "Private Person",
            "title": "Private title",
            "email": "private@example.test",
            "url": "http://private-origin.example.test/",
        }
    )

    assert "private" not in json.dumps(record.to_evidence_dict()).lower()


def test_native_dataset_and_organization_evidence_excludes_payload_and_extensions() -> None:
    description = "Description détaillée. " * 24
    trailing_text = " Retain the text after the link."
    payload = {
        "id": "private-identifier",
        "name": "Private Person",
        "title": "Private title",
        "slug": "private-title",
        "description": description,
        "long_link": f"{description}https://example.test/data?access_token=fixture-value{trailing_text}",
        "custom_extension_name": "private-extension-value",
    }
    records = (
        mapping.parse_dataset_summary(payload),
        datasets.parse_dataset_detail(payload),
        organizations.parse_organization(payload),
    )

    for record in records:
        assert record.payload["description"] == description
        assert "private" not in json.dumps(record.to_evidence_dict()).lower()
        assert "custom_extension_name" not in json.dumps(record.to_evidence_dict())
    expected_link = f"{description}https://example.test/data?access_token=***{trailing_text}"
    for record in records[:2]:
        dataset_extensions = cast("Mapping[str, object]", record.extensions["udata.dataset"])
        assert dataset_extensions["long_link"] == expected_link


def test_native_page_evidence_excludes_private_pagination_and_deployment_metadata() -> None:
    payload = {"id": "private-identifier", "title": "Private title", "long_text": "p" * 1024}
    link = f"http://private-origin.example.test/?q={'x' * 300}&page=2&token="
    page = mapping.parse_native_page(
        {
            "data": [payload] * 100,
            "page": 1,
            "next_page": f"{link}private-token",
        }
    )
    envelope = mapping.shape_dataset_page(page)

    evidence = envelope.to_evidence_dict()
    assert len(cast("list[object]", evidence["items"])) == MAX_METADATA_ENTRIES
    assert evidence["item_count"] == 100
    assert evidence["truncated"] is True
    assert "private" not in json.dumps(evidence)
    assert envelope.native_page.next_page == f"{link}***"
    record = envelope.items[0]
    assert cast("Mapping[str, object]", record.extensions["udata.dataset"])["long_text"] == payload["long_text"]
    serialized = cast("dict[str, dict[str, object]]", record.to_dict()["extensions"])
    assert serialized["udata.dataset"]["long_text"] == "p" * 256
    assert envelope.items[0].payload["title"] == "Private title"


def test_lossless_dataset_export_preserves_the_public_access_request_link() -> None:
    link = f"https://example.test/access?topic={'x' * 300}&flag&q=a%20b"
    nested: object = {
        "antibody_count": 12,
        "api%5Fkey": "fixture-value",
        "%73ig=fixture-value": "ignored",
        "original_title": "Original",
        "secretariat": "Public office",
    }
    for _ in range(10):
        nested = [nested]
    record = datasets.parse_dataset_detail(
        {
            "id": "dataset-1",
            "slug": "weather",
            "title": "Weather",
            "authorization_request_url": f"{link}#%73ig=fixture",
            "private": False,
            "contact_points": [{"id": "public-contact-id", "email": "fixture@example.test"}],
            "extras": {"deep": nested},
        }
    )

    restored = type(record).from_dict(json.loads(json.dumps(record.to_lossless_dict())))

    assert restored.payload["authorization_request_url"] == f"{link}#%73ig=***"
    assert restored.payload["private"] is False
    assert restored.payload["contact_points"] == ({"id": "public-contact-id", "email": "***"},)
    expected: object = {
        "antibody_count": 12,
        "api%5Fkey": "***",
        "original_title": "Original",
        "secretariat": "Public office",
    }
    for _ in range(10):
        expected = (expected,)
    assert record.payload["extras"] == {"deep": expected}
    assert restored.payload["extras"] == record.payload["extras"]
