from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from itertools import islice
from typing import ClassVar, Self, cast

from datasluice._uri import sanitize_uri
from datasluice.domain._json import object_dict
from datasluice.domain.artifact import _freeze_extensions as _artifact_freeze_extensions
from datasluice.domain.artifact import _freeze_json as _artifact_freeze_json
from datasluice.domain.artifact import _thaw_json
from datasluice.domain.catalog.ids import CatalogId, CatalogPlatform, ResourceKind
from datasluice.domain.catalog.redaction import (
    MAX_METADATA_DEPTH,
    MAX_METADATA_ENTRIES,
    MAX_TEXT_LENGTH,
    REDACTED,
    TRUNCATED,
    is_sensitive_record_key,
    normalize_record_key,
    record_key_matches,
    redact_string,
)
from datasluice.exceptions import DataSluiceError

_VALUE_RECORD_VALUE_PATH = "value_record.value"
_MAPPING_RECORD_PAYLOAD_PATH = "mapping_record.payload"
_NATIVE_RECORD_PAYLOAD_PATH = "native_record.payload"
_MAX_RECORD_NODES = 256
_PRIVATE_RECORD_PARTS = frozenset(
    {"private", "internal", "email", "e_mail", "phone", "address", "contact_details", "contact_info", "origin"}
)


def _envelope_item(item: object) -> dict[str, object]:
    to_dict = getattr(item, "to_dict", None)
    if not callable(to_dict):
        raise _contract_error("result_envelope.items")
    return cast("dict[str, object]", to_dict())


def _contract_error(path: str) -> DataSluiceError:
    return DataSluiceError(f"Invalid schema-v1 catalog contract at {path}")


def _object_dict(value: object, path: str) -> dict[str, object]:
    return object_dict(value, path, _contract_error)


def _freeze_json(value: object, path: str) -> object:
    return _artifact_freeze_json(value, path, error=_contract_error)


def _redacted_record_value(value: object, *, bounded_text: bool, _mask_private: bool, _depth: int) -> object:
    if isinstance(value, str):
        return redact_string(value) if bounded_text else _redact_export_text(value)
    if isinstance(value, bytes | bytearray):
        return redact_string(bytes(value).decode("utf-8", errors="replace"))
    if value is None or isinstance(value, bool | int | float):
        return value
    if bounded_text and _depth >= MAX_METADATA_DEPTH:
        return TRUNCATED
    if isinstance(value, Mapping):
        return redact_record_payload(value, bounded_text=bounded_text, _mask_private=_mask_private, _depth=_depth)
    if isinstance(value, list | tuple):
        return [
            _redacted_record_value(nested, bounded_text=bounded_text, _mask_private=_mask_private, _depth=_depth + 1)
            for nested in value
        ]
    return redact_string(repr(value))


def redact_record_payload(
    value: Mapping[str, object],
    *,
    bounded_text: bool = False,
    public_fields: frozenset[str] = frozenset(),
    _mask_private: bool = False,
    _depth: int = 0,
) -> dict[str, object]:
    """Copy runtime fields and redact credential content.

    Preserve text and nesting in live records. Use ``to_evidence_dict`` for retained evidence without field values.
    """
    if bounded_text and _depth >= MAX_METADATA_DEPTH:
        return {TRUNCATED: TRUNCATED}
    redacted: dict[str, object] = {}
    for key, nested in value.items():
        if not isinstance(key, str) or _redact_export_text(key) != key:
            continue
        if _mask_private:
            nested = _private_masked(key, nested)
        elif key not in public_fields and is_sensitive_record_key(key):
            nested = REDACTED
        redacted[key] = _redacted_record_value(
            nested, bounded_text=bounded_text, _mask_private=_mask_private, _depth=_depth + 1
        )
    return redacted


def _record_projection(value: object, *, budget: list[int], depth: int = 0, structural: bool = False) -> object:
    if budget[0] <= 0 or depth >= MAX_METADATA_DEPTH:
        return TRUNCATED
    budget[0] -= 1
    if isinstance(value, Mapping | tuple | list):
        return _container_projection(value, budget=budget, depth=depth, structural=structural)
    if structural:
        return _structural_scalar(value)
    if isinstance(value, str):
        return redact_string(value)
    if type(value) is int and value.bit_length() > MAX_TEXT_LENGTH * 3:
        return TRUNCATED
    return value


def _container_projection(
    value: Mapping[object, object] | tuple[object, ...] | list[object],
    *,
    budget: list[int],
    depth: int,
    structural: bool,
) -> object:
    entries: list[object] = []
    fields: dict[str, object] = {}
    source = value.items() if isinstance(value, Mapping) else enumerate(value)
    for key, nested in islice(source, MAX_METADATA_ENTRIES):
        if budget[0] <= 0:
            break
        if structural:
            entries.append(_record_projection(nested, budget=budget, depth=depth + 1, structural=True))
        elif isinstance(value, Mapping):
            name = cast("str", key)
            fields[redact_string(name)] = _record_projection(
                _private_masked(name, nested, bounded=True), budget=budget, depth=depth + 1
            )
        else:
            entries.append(_record_projection(nested, budget=budget, depth=depth + 1))
    if structural:
        _mark_truncation(entries, source_size=len(value))
        return {"type": "object" if isinstance(value, Mapping) else "array", "size": len(value), "entries": entries}
    output: dict[str, object] | list[object] = fields if isinstance(value, Mapping) else entries
    _mark_truncation(output, source_size=len(value))
    return output


def _private_masked(name: str, nested: object, *, bounded: bool = False) -> object:
    """Return the redaction marker for sensitive or private field names, else the value."""
    normalized = normalize_record_key(name)
    if (
        is_sensitive_record_key(name)
        or normalized == "contact"
        or (bounded and "contact" in normalized)
        or record_key_matches(normalized, _PRIVATE_RECORD_PARTS)
    ):
        return REDACTED
    return nested


def _mark_truncation(output: dict[str, object] | list[object], *, source_size: int) -> None:
    """Append the shared truncation marker when entries were dropped."""
    if len(output) >= source_size:
        return
    if len(output) == MAX_METADATA_ENTRIES:
        if isinstance(output, dict):
            output.popitem()
        else:
            output.pop()
    if isinstance(output, dict):
        output[TRUNCATED] = TRUNCATED
    else:
        output.append(TRUNCATED)


def _structural_scalar(value: object) -> str:
    if value is None:
        return "null"
    return {str: "string", bool: "boolean", int: "integer", float: "number"}.get(type(value), "unknown")


def _serialized_record_payload(value: Mapping[str, object]) -> dict[str, object]:
    return cast("dict[str, object]", _record_projection(value, budget=[_MAX_RECORD_NODES]))


def _redact_export_text(value: str) -> str:
    return redact_string(sanitize_uri(value), bounded=False)


def _record_evidence(kind: str, value: object) -> dict[str, object]:
    return {
        "schema_version": 1,
        "kind": f"{kind}_evidence",
        "value": _record_projection(value, budget=[_MAX_RECORD_NODES], structural=True),
    }


def _freeze_extensions(value: object) -> Mapping[str, object]:
    return _artifact_freeze_extensions(value, error=_contract_error)


def _strict_envelope(
    value: object, path: str, kind: str, keys: frozenset[str], *, versions: frozenset[int] = frozenset({1})
) -> dict[str, object]:
    data = _object_dict(value, path)
    if set(data) != keys or data["schema_version"] not in versions or type(data["schema_version"]) is not int:
        raise _contract_error(path)
    if data["kind"] != kind:
        raise _contract_error(path)
    return data


def _optional_string(value: object, path: str) -> str | None:
    if value is not None and not isinstance(value, str):
        raise _contract_error(path)
    return value


@dataclass(frozen=True)
class DatasetRecord:
    """A normalized immutable dataset record."""

    id: CatalogId
    name: str
    description: str | None = None
    extensions: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.id, CatalogId) or self.id.resource_kind != ResourceKind.DATASET:
            raise _contract_error("dataset.id")
        if not isinstance(self.name, str) or not self.name:
            raise _contract_error("dataset.name")
        _optional_string(self.description, "dataset.description")
        object.__setattr__(self, "extensions", _freeze_extensions(self.extensions))

    def to_dict(self) -> dict[str, object]:
        """Return a fresh JSON-safe dataset envelope."""
        return {
            "schema_version": 1,
            "kind": "dataset",
            "id": self.id.to_dict(),
            "name": self.name,
            "description": self.description,
            "extensions": _thaw_json(self.extensions),
        }

    def to_evidence_dict(self) -> dict[str, object]:
        """Return bounded structure without identifiers, field names, or scalar values."""
        return _record_evidence("dataset", (self.name, self.description, self.extensions))

    @classmethod
    def from_dict(cls, value: object) -> DatasetRecord:
        """Decode one strict schema-v1 dataset envelope."""
        data = _strict_envelope(
            value,
            "dataset",
            "dataset",
            frozenset({"schema_version", "kind", "id", "name", "description", "extensions"}),
        )
        name = data["name"]
        if not isinstance(name, str):
            raise _contract_error("dataset.name")
        return cls(
            id=CatalogId.from_dict(data["id"]),
            name=name,
            description=_optional_string(data["description"], "dataset.description"),
            extensions=_object_dict(data["extensions"], "dataset.extensions"),
        )


@dataclass(frozen=True)
class ResourceRecord:
    """A normalized immutable resource record."""

    id: CatalogId
    dataset_id: CatalogId
    name: str
    url: str | None = None
    extensions: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.id, CatalogId) or self.id.resource_kind != ResourceKind.RESOURCE:
            raise _contract_error("resource.id")
        if not isinstance(self.dataset_id, CatalogId) or self.dataset_id.resource_kind != ResourceKind.DATASET:
            raise _contract_error("resource.dataset_id")
        if self.id.platform != self.dataset_id.platform:
            raise _contract_error("resource.dataset_id")
        if not isinstance(self.name, str) or not self.name:
            raise _contract_error("resource.name")
        _optional_string(self.url, "resource.url")
        object.__setattr__(self, "extensions", _freeze_extensions(self.extensions))

    def to_dict(self) -> dict[str, object]:
        """Return a fresh JSON-safe resource envelope."""
        return {
            "schema_version": 1,
            "kind": "resource",
            "id": self.id.to_dict(),
            "dataset_id": self.dataset_id.to_dict(),
            "name": self.name,
            "url": self.url,
            "extensions": _thaw_json(self.extensions),
        }

    def to_evidence_dict(self) -> dict[str, object]:
        """Return bounded structure without identifiers, field names, or scalar values."""
        return _record_evidence("resource", (self.name, self.url, self.extensions))

    @classmethod
    def from_dict(cls, value: object) -> ResourceRecord:
        """Decode one strict schema-v1 resource envelope."""
        data = _strict_envelope(
            value,
            "resource",
            "resource",
            frozenset({"schema_version", "kind", "id", "dataset_id", "name", "url", "extensions"}),
        )
        name = data["name"]
        if not isinstance(name, str):
            raise _contract_error("resource.name")
        return cls(
            id=CatalogId.from_dict(data["id"]),
            dataset_id=CatalogId.from_dict(data["dataset_id"]),
            name=name,
            url=_optional_string(data["url"], "resource.url"),
            extensions=_object_dict(data["extensions"], "resource.extensions"),
        )


@dataclass(frozen=True)
class OrganizationRecord:
    """A normalized immutable organization record."""

    id: CatalogId
    name: str
    description: str | None = None
    extensions: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.id, CatalogId) or self.id.resource_kind != ResourceKind.ORGANIZATION:
            raise _contract_error("organization.id")
        if not isinstance(self.name, str) or not self.name:
            raise _contract_error("organization.name")
        _optional_string(self.description, "organization.description")
        object.__setattr__(self, "extensions", _freeze_extensions(self.extensions))

    def to_dict(self) -> dict[str, object]:
        """Return a fresh JSON-safe organization envelope."""
        return {
            "schema_version": 1,
            "kind": "organization",
            "id": self.id.to_dict(),
            "name": self.name,
            "description": self.description,
            "extensions": _thaw_json(self.extensions),
        }

    def to_evidence_dict(self) -> dict[str, object]:
        """Return bounded structure without identifiers, field names, or scalar values."""
        return _record_evidence("organization", (self.name, self.description, self.extensions))

    @classmethod
    def from_dict(cls, value: object) -> OrganizationRecord:
        """Decode one strict schema-v1 organization envelope."""
        data = _strict_envelope(
            value,
            "organization",
            "organization",
            frozenset({"schema_version", "kind", "id", "name", "description", "extensions"}),
        )
        name = data["name"]
        if not isinstance(name, str):
            raise _contract_error("organization.name")
        return cls(
            id=CatalogId.from_dict(data["id"]),
            name=name,
            description=_optional_string(data["description"], "organization.description"),
            extensions=_object_dict(data["extensions"], "organization.extensions"),
        )


@dataclass(frozen=True)
class UserRecord:
    """A normalized immutable user record."""

    id: CatalogId
    username: str
    display_name: str | None = None
    extensions: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.id, CatalogId) or self.id.resource_kind != ResourceKind.USER:
            raise _contract_error("user.id")
        if not isinstance(self.username, str) or not self.username:
            raise _contract_error("user.username")
        _optional_string(self.display_name, "user.display_name")
        object.__setattr__(self, "extensions", _freeze_extensions(self.extensions))

    def to_dict(self) -> dict[str, object]:
        """Return a fresh JSON-safe user envelope."""
        return {
            "schema_version": 1,
            "kind": "user",
            "id": self.id.to_dict(),
            "username": self.username,
            "display_name": self.display_name,
            "extensions": _thaw_json(self.extensions),
        }

    def to_evidence_dict(self) -> dict[str, object]:
        """Return bounded structure without identifiers, field names, or scalar values."""
        return _record_evidence("user", (self.username, self.display_name, self.extensions))

    @classmethod
    def from_dict(cls, value: object) -> UserRecord:
        """Decode one strict schema-v1 user envelope."""
        data = _strict_envelope(
            value,
            "user",
            "user",
            frozenset({"schema_version", "kind", "id", "username", "display_name", "extensions"}),
        )
        username = data["username"]
        if not isinstance(username, str):
            raise _contract_error("user.username")
        return cls(
            id=CatalogId.from_dict(data["id"]),
            username=username,
            display_name=_optional_string(data["display_name"], "user.display_name"),
            extensions=_object_dict(data["extensions"], "user.extensions"),
        )


@dataclass(frozen=True)
class NativeRecord:
    """An immutable envelope for one platform-native record.

    The in-memory payload keeps every captured field; ``to_dict`` returns a bounded, redacted copy.
    """

    kind: ClassVar[str] = "native_record"

    platform: CatalogPlatform
    resource_kind: ResourceKind
    id: CatalogId
    payload: Mapping[str, object] = field(repr=False)
    extensions: Mapping[str, object] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.platform, CatalogPlatform) or not isinstance(self.resource_kind, ResourceKind):
            raise _contract_error("native_record.identity")
        if not isinstance(self.id, CatalogId) or (self.id.platform, self.id.resource_kind) != (
            self.platform,
            self.resource_kind,
        ):
            raise _contract_error("native_record.id")
        payload = _freeze_json(self.payload, _NATIVE_RECORD_PAYLOAD_PATH)
        if not isinstance(payload, Mapping):
            raise _contract_error(_NATIVE_RECORD_PAYLOAD_PATH)
        object.__setattr__(self, "payload", payload)
        object.__setattr__(self, "extensions", _freeze_extensions(self.extensions))

    def to_dict(self) -> dict[str, object]:
        """Return a bounded, redacted copy, not a lossless or value-free evidence export."""
        return {
            "schema_version": 2,
            "kind": "native_record",
            "platform": redact_string(self.platform.value),
            "resource_kind": redact_string(self.resource_kind.value),
            "id": _serialized_record_payload(self.id.to_dict()),
            "payload": _serialized_record_payload(self.payload),
            "extensions": _serialized_record_payload(self.extensions),
        }

    def to_lossless_dict(self) -> dict[str, object]:
        """Export a schema-v1 record with full non-sensitive data.

        Raise DataSluiceError if the identifier cannot be exported without redaction.
        """
        if _redact_export_text(self.id.value) != self.id.value:
            raise _contract_error("native_record.id")
        payload = redact_record_payload(self.payload, _mask_private=True)
        if self.platform == CatalogPlatform.UDATA and self.resource_kind == ResourceKind.DATASET:
            visibility = self.payload.get("private")
            if isinstance(visibility, bool):
                payload["private"] = visibility
            url = self.payload.get("authorization_request_url")
            if isinstance(url, str):
                payload["authorization_request_url"] = _redact_export_text(url)
            elif url is None and "authorization_request_url" in self.payload:
                payload["authorization_request_url"] = None
        return {
            "schema_version": 1,
            "kind": self.kind,
            "platform": self.platform.value,
            "resource_kind": self.resource_kind.value,
            "id": self.id.to_dict(),
            "payload": payload,
            "extensions": redact_record_payload(self.extensions, _mask_private=True),
        }

    def to_evidence_dict(self) -> dict[str, object]:
        """Return bounded structure without identifiers, field names, or scalar values."""
        return _record_evidence("native_record", (self.payload, self.extensions))

    @classmethod
    def from_dict(cls, value: object) -> Self:
        """Decode one strict native record envelope; the lossless wire form is v1 and the bounded artifact is v2."""
        data = _strict_envelope(
            value,
            "native_record",
            "native_record",
            frozenset({"schema_version", "kind", "platform", "resource_kind", "id", "payload", "extensions"}),
            versions=frozenset({1, 2}),
        )
        platform = data["platform"]
        resource_kind = data["resource_kind"]
        if not isinstance(platform, str) or not isinstance(resource_kind, str):
            raise _contract_error("native_record.identity")
        return cls(
            platform=CatalogPlatform(platform),
            resource_kind=ResourceKind(resource_kind),
            id=CatalogId.from_dict(data["id"]),
            payload=_object_dict(data["payload"], _NATIVE_RECORD_PAYLOAD_PATH),
            extensions=_object_dict(data["extensions"], "native_record.extensions"),
        )


@dataclass(frozen=True)
class ValueRecord:
    """A lossless immutable envelope for one scalar platform result."""

    kind: ClassVar[str] = "value_record"

    value: None | bool | int | float | str = field(repr=False)

    def __post_init__(self) -> None:
        if self.value is None or isinstance(self.value, (str, bool)) or type(self.value) is int:
            return
        if type(self.value) is float:
            if math.isfinite(self.value):
                return
            raise _contract_error(_VALUE_RECORD_VALUE_PATH)
        raise _contract_error(_VALUE_RECORD_VALUE_PATH)

    def to_dict(self) -> dict[str, object]:
        """Return a fresh JSON-safe value record envelope."""
        return {"schema_version": 1, "kind": "value_record", "value": self.value}

    def to_evidence_dict(self) -> dict[str, object]:
        """Return only the scalar type for retained evidence."""
        return _record_evidence("value_record", self.value)

    @classmethod
    def from_dict(cls, value: object) -> ValueRecord:
        """Decode one strict schema-v1 value record envelope."""
        data = _strict_envelope(value, "value_record", "value_record", frozenset({"schema_version", "kind", "value"}))
        record_value = data["value"]
        if record_value is not None and not isinstance(record_value, (str, bool, int, float)):
            raise _contract_error(_VALUE_RECORD_VALUE_PATH)
        return cls(value=record_value)


@dataclass(frozen=True)
class MappingRecord:
    """An immutable envelope for one arbitrary platform JSON object.

    The in-memory payload keeps every captured field; ``to_dict`` returns a bounded, redacted copy.
    """

    kind: ClassVar[str] = "mapping_record"

    payload: Mapping[str, object] = field(repr=False)

    def __post_init__(self) -> None:
        frozen = _freeze_json(self.payload, _MAPPING_RECORD_PAYLOAD_PATH)
        if not isinstance(frozen, Mapping):
            raise _contract_error(_MAPPING_RECORD_PAYLOAD_PATH)
        object.__setattr__(self, "payload", frozen)

    def to_dict(self) -> dict[str, object]:
        """Return a bounded, redacted copy, not a lossless or value-free evidence export."""
        return {"schema_version": 2, "kind": "mapping_record", "payload": _serialized_record_payload(self.payload)}

    def to_lossless_dict(self) -> dict[str, object]:
        """Export a schema-v1 record with full non-sensitive data."""
        return {
            "schema_version": 1,
            "kind": self.kind,
            "payload": redact_record_payload(self.payload, _mask_private=True),
        }

    def to_evidence_dict(self) -> dict[str, object]:
        """Return bounded structure without field names or scalar values."""
        return _record_evidence("mapping_record", self.payload)

    @classmethod
    def from_dict(cls, value: object) -> MappingRecord:
        """Decode one strict mapping record envelope; the lossless wire form is v1 and the bounded artifact is v2."""
        data = _strict_envelope(
            value,
            "mapping_record",
            "mapping_record",
            frozenset({"schema_version", "kind", "payload"}),
            versions=frozenset({1, 2}),
        )
        return cls(payload=_object_dict(data["payload"], _MAPPING_RECORD_PAYLOAD_PATH))


@dataclass(frozen=True)
class PageInfo:
    """Pagination state preserved with a result envelope."""

    cursor: str | None = None
    next_cursor: str | None = None
    total_items: int | None = None

    def __post_init__(self) -> None:
        _optional_string(self.cursor, "page_info.cursor")
        _optional_string(self.next_cursor, "page_info.next_cursor")
        if self.total_items is not None and (type(self.total_items) is not int or self.total_items < 0):
            raise _contract_error("page_info.total_items")

    def to_dict(self) -> dict[str, object]:
        """Return a fresh JSON-safe pagination envelope."""
        return {
            "schema_version": 1,
            "kind": "page_info",
            "cursor": self.cursor,
            "next_cursor": self.next_cursor,
            "total_items": self.total_items,
        }

    @classmethod
    def from_dict(cls, value: object) -> PageInfo:
        """Decode one strict schema-v1 pagination envelope."""
        data = _strict_envelope(
            value,
            "page_info",
            "page_info",
            frozenset({"schema_version", "kind", "cursor", "next_cursor", "total_items"}),
        )
        total_items = data["total_items"]
        if total_items is not None and type(total_items) is not int:
            raise _contract_error("page_info.total_items")
        return cls(
            cursor=_optional_string(data["cursor"], "page_info.cursor"),
            next_cursor=_optional_string(data["next_cursor"], "page_info.next_cursor"),
            total_items=total_items,
        )


@dataclass(frozen=True)
class WarningRecord:
    """A typed warning emitted alongside a catalog result."""

    code: str
    message: str

    def __post_init__(self) -> None:
        if not isinstance(self.code, str) or not self.code or not isinstance(self.message, str) or not self.message:
            raise _contract_error("warning")

    def to_dict(self) -> dict[str, object]:
        """Return a fresh JSON-safe warning envelope."""
        return {"schema_version": 1, "kind": "warning", "code": self.code, "message": self.message}

    @classmethod
    def from_dict(cls, value: object) -> WarningRecord:
        """Decode one strict schema-v1 warning envelope."""
        data = _strict_envelope(value, "warning", "warning", frozenset({"schema_version", "kind", "code", "message"}))
        code = data["code"]
        message = data["message"]
        if not isinstance(code, str) or not isinstance(message, str):
            raise _contract_error("warning")
        return cls(code=code, message=message)


@dataclass(frozen=True)
class PlatformMetadata:
    """Deployment metadata carried by a platform result envelope."""

    platform: CatalogPlatform
    api_version: str | None = None
    deployment: str | None = None
    extensions: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.platform, CatalogPlatform):
            raise _contract_error("platform_metadata.platform")
        _optional_string(self.api_version, "platform_metadata.api_version")
        _optional_string(self.deployment, "platform_metadata.deployment")
        object.__setattr__(self, "extensions", _freeze_extensions(self.extensions))

    def to_dict(self) -> dict[str, object]:
        """Return a fresh JSON-safe platform metadata envelope with redacted extensions."""
        return {
            "schema_version": 1,
            "kind": "platform_metadata",
            "platform": self.platform.value,
            "api_version": self.api_version,
            "deployment": self.deployment,
            "extensions": redact_record_payload(
                cast("Mapping[str, object]", _thaw_json(self.extensions)), bounded_text=True
            ),
        }

    @classmethod
    def from_dict(cls, value: object) -> PlatformMetadata:
        """Decode one strict schema-v1 platform metadata envelope."""
        data = _strict_envelope(
            value,
            "platform_metadata",
            "platform_metadata",
            frozenset({"schema_version", "kind", "platform", "api_version", "deployment", "extensions"}),
        )
        platform = data["platform"]
        if not isinstance(platform, str):
            raise _contract_error("platform_metadata.platform")
        return cls(
            platform=CatalogPlatform(platform),
            api_version=_optional_string(data["api_version"], "platform_metadata.api_version"),
            deployment=_optional_string(data["deployment"], "platform_metadata.deployment"),
            extensions=_object_dict(data["extensions"], "platform_metadata.extensions"),
        )


@dataclass(frozen=True)
class ResultEnvelope[T]:
    """A typed immutable result collection with its catalog metadata."""

    items: tuple[T, ...]
    page: PageInfo | None = None
    warnings: tuple[WarningRecord, ...] = ()
    platform: PlatformMetadata | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.items, tuple):
            object.__setattr__(self, "items", tuple(self.items))
        if self.page is not None and not isinstance(self.page, PageInfo):
            raise _contract_error("result_envelope.page")
        if not isinstance(self.warnings, tuple):
            object.__setattr__(self, "warnings", tuple(self.warnings))
        if not all(isinstance(warning, WarningRecord) for warning in self.warnings):
            raise _contract_error("result_envelope.warnings")
        if self.platform is not None and not isinstance(self.platform, PlatformMetadata):
            raise _contract_error("result_envelope.platform")
        if not all(hasattr(item, "to_dict") for item in self.items):
            raise _contract_error("result_envelope.items")

    def to_dict(self) -> dict[str, object]:
        """Return a fresh JSON-safe result envelope."""
        return {
            "schema_version": 1,
            "kind": "result_envelope",
            "items": [_envelope_item(item) for item in self.items],
            "page": self.page.to_dict() if self.page is not None else None,
            "warnings": [warning.to_dict() for warning in self.warnings],
            "platform": self.platform.to_dict() if self.platform is not None else None,
        }

    def to_evidence_dict(self) -> dict[str, object]:
        """Return bounded item evidence without pagination, warnings, or deployment values."""
        items: list[object] = []
        for item in self.items[:MAX_METADATA_ENTRIES]:
            project = getattr(item, "to_evidence_dict", None)
            if not callable(project):
                raise _contract_error("result_envelope.evidence")
            items.append(project())
        return {
            "schema_version": 1,
            "kind": "result_envelope_evidence",
            "items": items,
            "item_count": len(self.items),
            "truncated": len(self.items) > MAX_METADATA_ENTRIES,
        }

    @classmethod
    def from_dict(cls, value: object, *, item_decoder: Callable[[object], T]) -> ResultEnvelope[T]:
        """Decode one strict schema-v1 result envelope with an item decoder."""
        data = _strict_envelope(
            value,
            "result_envelope",
            "result_envelope",
            frozenset({"schema_version", "kind", "items", "page", "warnings", "platform"}),
        )
        items = data["items"]
        warnings = data["warnings"]
        page = data["page"]
        platform = data["platform"]
        if not isinstance(items, list) or not isinstance(warnings, list):
            raise _contract_error("result_envelope")
        return cls(
            items=tuple(item_decoder(item) for item in items),
            page=PageInfo.from_dict(page) if page is not None else None,
            warnings=tuple(WarningRecord.from_dict(warning) for warning in warnings),
            platform=PlatformMetadata.from_dict(platform) if platform is not None else None,
        )
