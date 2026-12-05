"""Immutable uData dataset inputs and typed query values."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from types import MappingProxyType

from datasluice.connectors.catalog.udata.models._segment import paging
from datasluice.connectors.catalog.udata.models.reuses import ReuseFollowersQuery
from datasluice.domain.catalog.models import NativeRecord, _freeze_json, _thaw_json
from datasluice.domain.catalog.receipts import MutationReceipt
from datasluice.domain.catalog.udata import _query_params
from datasluice.exceptions import DataSluiceError

DatasetFollowersQuery = ReuseFollowersQuery

_DATASET_DATE_FIELDS = frozenset(
    {"created_at", "last_modified", "last_update", "deleted", "archived", "frequency_date"}
)


def _dataset_timestamp(field: str, value: object) -> datetime | date | None:
    if value is None:
        return None
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
        if parsed.utcoffset() is not None:
            return parsed
        if field == "frequency_date" and value == parsed.date().isoformat():
            return parsed.date()
    raise ValueError("The uData dataset timestamp requires a timezone.")


@dataclass(frozen=True)
class NativeDatasetRecord(NativeRecord):
    """A uData dataset with typed timestamps and original JSON values."""

    @property
    def timestamps(self) -> Mapping[str, datetime | date | None]:
        """Return date fields present in the record as timezone-aware instants or dates."""
        return MappingProxyType(
            {
                field: _dataset_timestamp(field, self.payload[field])
                for field in _DATASET_DATE_FIELDS
                if field in self.payload
            }
        )


_V1_LIST_SORTS = frozenset({"title", "created", "last_update", "reuses", "followers", "views"})
_V1_LIST_FILTERS = frozenset(
    {
        "tag",
        "license",
        "featured",
        "geozone",
        "granularity",
        "temporal_coverage",
        "access_type",
        "organization",
        "badge",
        "organization_badge",
        "owner",
        "followed_by",
        "format",
        "schema",
        "schema_version",
        "topic",
        "credit",
        "dataservice",
        "reuse",
        "archived",
        "deleted",
        "private",
    }
)
_V1_LIST_BOOLEAN_FILTERS = frozenset({"featured", "archived", "deleted", "private"})


_RESERVED_CREATE_FIELDS = frozenset({"title", "description", "private", "tags"})
_RESERVED_UPDATE_FIELDS = frozenset({"title", "description", "private", "tags"})


def _required_text(value: object, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"uData dataset {field} must be a non-empty string.")
    return value


def _optional_text(value: object, field: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"uData dataset {field} must be a string when supplied.")
    return value


def _frozen_json(value: dict[str, object], path: str) -> object:
    try:
        return _freeze_json(value, path)
    except DataSluiceError as error:
        raise ValueError(f"uData dataset input at {path} must contain JSON-safe values only.") from error


def _validate_sort(value: object, field: str) -> None:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} sort must be a non-empty string.")
    key = value[1:] if value.startswith("-") else value
    if key.startswith("-") or key not in _V1_LIST_SORTS:
        raise ValueError(f"{field} sort must be one of {sorted(_V1_LIST_SORTS)} with optional '-'.")


def _validate_filters(
    value: Mapping[str, object], allowed: frozenset[str], field: str, *, boolean_filters: frozenset[str]
) -> None:
    for key, item in value.items():
        _validate_filter(key, item, allowed, boolean_filters, field)


def _validate_filter(
    key: object, item: object, allowed: frozenset[str], boolean_filters: frozenset[str], field: str
) -> None:
    if not isinstance(key, str) or not key:
        raise ValueError(f"{field} filter names must be non-empty strings.")
    if key not in allowed:
        raise ValueError(f"Unknown {field} filters: {[key]}.")
    if isinstance(item, tuple):
        if key in boolean_filters:
            raise ValueError(f"{field} filter {key!r} does not accept repeated values.")
        if not item or not all(isinstance(part, str) and part for part in item):
            raise ValueError(f"{field} repeated filters must contain non-empty strings.")
    elif type(item) is bool:
        if key not in boolean_filters:
            raise ValueError(f"{field} filter {key!r} does not accept a boolean value.")
    elif not isinstance(item, str) or not item:
        raise ValueError(f"{field} filter values must be strings, booleans, or string tuples.")


@dataclass(frozen=True, slots=True)
class DatasetListQuery:
    """The pinned v1/v2 dataset collection query surface.

    ``sort`` accepts the stock keys (optionally ``-`` prefixed); ``tag`` accepts repeated values; ``featured``,
    ``archived``, ``deleted``, and ``private`` accept explicit booleans only.
    """

    q: str | None = None
    sort: str | None = None
    page: int = 1
    page_size: int = 20
    filters: Mapping[str, str | bool | tuple[str, ...]] | None = None

    def __post_init__(self) -> None:
        paging(self.page, self.page_size, "Dataset list")
        if self.sort is not None:
            _validate_sort(self.sort, "Dataset list")
        if self.q is not None and not isinstance(self.q, str):
            raise ValueError("Dataset list q must be a string when supplied.")
        if self.filters is not None:
            if not isinstance(self.filters, Mapping):
                raise ValueError("Dataset list filters must be a mapping.")
            _validate_filters(self.filters, _V1_LIST_FILTERS, "dataset list", boolean_filters=_V1_LIST_BOOLEAN_FILTERS)
            object.__setattr__(self, "filters", _freeze_json(dict(self.filters), "udata.dataset.filters"))

    def query_params(self) -> list[tuple[str, str]]:
        """Encode the query into exact stock query-string parameter pairs."""
        return _query_params(
            self.page,
            self.page_size,
            self.q,
            self.sort,
            self.filters,
            encode=_required_text,
            encode_repeated=_required_text,
        )


@dataclass(frozen=True, slots=True)
class DatasetCreateInput:
    """Presence-aware create payload for POST /api/1/datasets/."""

    title: str
    description: str
    private: bool = False
    tags: tuple[str, ...] = ()
    fields: Mapping[str, object] | None = None

    def __post_init__(self) -> None:
        _required_text(self.title, "title")
        _required_text(self.description, "description")
        if type(self.private) is not bool:
            raise ValueError("Dataset create private flag must be a boolean.")
        if not isinstance(self.tags, tuple) or not all(isinstance(tag, str) and tag for tag in self.tags):
            raise ValueError("Dataset create tags must be a tuple of non-empty strings.")
        if self.fields is not None:
            if not isinstance(self.fields, Mapping):
                raise ValueError("Dataset create extra fields must be a mapping.")
            reserved = set(self.fields) & _RESERVED_CREATE_FIELDS
            if reserved:
                raise ValueError(f"Dataset create fields cannot override typed fields: {sorted(reserved)}.")
            object.__setattr__(self, "fields", _frozen_json(dict(self.fields), "udata.dataset.fields"))

    def payload(self) -> dict[str, object]:
        """Encode the exact create JSON body."""
        body: dict[str, object] = {
            "title": self.title,
            "description": self.description,
            "private": self.private,
        }
        if self.tags:
            body["tags"] = list(self.tags)
        for key, value in (self.fields or {}).items():
            body[key] = _thaw_json(value)
        return body


@dataclass(frozen=True, slots=True)
class DatasetUpdateInput:
    """Presence-aware full-replace payload for PUT /api/1/datasets/<id>/.

    Only supplied fields are sent; absent fields are omitted from the JSON body exactly as the stock form performs a
    partial-safe replace.
    """

    title: str | None = None
    description: str | None = None
    private: bool | None = None
    tags: tuple[str, ...] | None = None
    fields: Mapping[str, object] | None = None

    def __post_init__(self) -> None:
        _optional_text(self.title, "title")
        _optional_text(self.description, "description")
        if self.private is not None and type(self.private) is not bool:
            raise ValueError("Dataset update private flag must be a boolean when supplied.")
        if self.tags is not None and (
            not isinstance(self.tags, tuple) or not all(isinstance(tag, str) and tag for tag in self.tags)
        ):
            raise ValueError("Dataset update tags must be a tuple of non-empty strings when supplied.")
        if self.fields is not None:
            if not isinstance(self.fields, Mapping):
                raise ValueError("Dataset update extra fields must be a mapping.")
            reserved = set(self.fields) & _RESERVED_UPDATE_FIELDS
            if reserved:
                raise ValueError(f"Dataset update fields cannot override typed fields: {sorted(reserved)}.")
            object.__setattr__(self, "fields", _frozen_json(dict(self.fields), "udata.dataset.fields"))

    def payload(self) -> dict[str, object]:
        """Encode the exact update JSON body with omission semantics."""
        body: dict[str, object] = {}
        if self.title is not None:
            body["title"] = self.title
        if self.description is not None:
            body["description"] = self.description
        if self.private is not None:
            body["private"] = self.private
        if self.tags is not None:
            body["tags"] = list(self.tags)
        for key, value in (self.fields or {}).items():
            body[key] = _thaw_json(value)
        return body


@dataclass(frozen=True, slots=True)
class DatasetDeleteOptions:
    """DELETE options for /api/1/datasets/<id>/."""

    send_legal_notice: bool = False

    def __post_init__(self) -> None:
        if type(self.send_legal_notice) is not bool:
            raise ValueError("Dataset delete send_legal_notice must be a boolean.")

    def query_params(self) -> list[tuple[str, str]]:
        """Encode the exact delete query string."""
        if not self.send_legal_notice:
            return []
        return [("send_legal_notice", "true")]


@dataclass(frozen=True, slots=True)
class DatasetSuggestQuery:
    """GET /api/1/datasets/suggest/ parameters."""

    q: str
    size: int = 10

    def __post_init__(self) -> None:
        _required_text(self.q, "suggest q")
        if type(self.size) is not int or self.size < 1:
            raise ValueError("Dataset suggest size must be a positive integer.")

    def query_params(self) -> list[tuple[str, str]]:
        """Encode the exact suggest query string."""
        return [("q", self.q), ("size", str(self.size))]


@dataclass(frozen=True, slots=True)
class DatasetExtrasUpdate:
    """PUT /api/2/datasets/<id>/extras/ payload with null-deletes semantics."""

    values: Mapping[str, object]

    def __post_init__(self) -> None:
        if not isinstance(self.values, Mapping):
            raise ValueError("Dataset extras update values must be a mapping.")
        object.__setattr__(self, "values", _frozen_json(dict(self.values), "udata.dataset.values"))

    def payload(self) -> dict[str, object]:
        """Encode the exact extras JSON body."""
        return {key: _thaw_json(value) for key, value in self.values.items()}


@dataclass(frozen=True, slots=True)
class DatasetExtrasDelete:
    """DELETE /api/2/datasets/<id>/extras/ payload."""

    keys: tuple[str, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.keys, tuple) or not all(isinstance(key, str) and key for key in self.keys):
            raise ValueError("Dataset extras delete keys must be a tuple of non-empty strings.")

    def payload(self) -> list[str]:
        """Encode the exact extras delete JSON body."""
        return list(self.keys)


_V2_SEARCH_FILTERS = frozenset(
    {
        "tag",
        "badge",
        "organization",
        "organization_badge",
        "organization_name",
        "owner",
        "license",
        "geozone",
        "granularity",
        "format",
        "schema",
        "temporal_coverage",
        "featured",
        "topic",
        "access_type",
        "format_family",
        "producer_type",
        "last_update_range",
    }
)
_V2_SEARCH_LAST_UPDATE_RANGES = frozenset({"last_30_days", "last_12_months", "last_3_years"})


@dataclass(frozen=True, slots=True)
class DatasetSearchQuery:
    """The documented v2 search surface (`DatasetSearch` request parser)."""

    q: str | None = None
    sort: str | None = None
    page: int = 1
    page_size: int = 20
    filters: Mapping[str, str | bool | tuple[str, ...]] | None = None

    def __post_init__(self) -> None:
        paging(self.page, self.page_size, "Dataset search")
        if self.sort is not None:
            _validate_sort(self.sort, "Dataset search")
        if self.q is not None and not isinstance(self.q, str):
            raise ValueError("Dataset search q must be a string when supplied.")
        if self.filters is not None:
            if not isinstance(self.filters, Mapping):
                raise ValueError("Dataset search filters must be a mapping.")
            range_value = self.filters.get("last_update_range")
            if range_value is not None and (
                not isinstance(range_value, str) or range_value not in _V2_SEARCH_LAST_UPDATE_RANGES
            ):
                raise ValueError("Dataset search last_update_range must be a documented range choice.")
            _validate_filters(
                self.filters, _V2_SEARCH_FILTERS, "dataset search", boolean_filters=frozenset({"featured"})
            )
            object.__setattr__(self, "filters", _freeze_json(dict(self.filters), "udata.dataset.filters"))

    def query_params(self) -> list[tuple[str, str]]:
        """Encode the exact v2 search query-string parameter pairs."""
        return _query_params(
            self.page,
            self.page_size,
            self.q,
            self.sort,
            self.filters,
            encode=_required_text,
            encode_repeated=_required_text,
        )


@dataclass(frozen=True, slots=True)
class DatasetMutationResult:
    """The unified mutation outcome: a redacted receipt plus any returned value.

    Every dataset mutation produces this result on success; failures raise typed errors carrying the same bounded
    receipt in their metadata.
    """

    receipt: MutationReceipt
    record: NativeRecord | None = None
    extras: Mapping[str, object] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.receipt, MutationReceipt):
            raise ValueError("uData mutation results require a shared mutation receipt.")
        if self.record is not None:
            from datasluice.domain.catalog.models import NativeRecord as NativeRecordType

            if not isinstance(self.record, NativeRecordType):
                raise ValueError("uData mutation result records require NativeRecord.")
        if self.extras is not None:
            if not isinstance(self.extras, Mapping):
                raise ValueError("uData mutation result extras require a mapping.")
            frozen = _freeze_json(dict(self.extras), "udata.dataset_mutation_result.extras")
            if not isinstance(frozen, Mapping):
                raise ValueError("uData mutation result extras require a mapping.")
            object.__setattr__(self, "extras", frozen)

    def to_dict(self) -> dict[str, object]:
        """Return the immutable mutation result as a fresh JSON-safe mapping."""
        return {
            "schema_version": 1,
            "kind": "udata_dataset_mutation_result",
            "receipt": self.receipt.to_dict(),
            "record": self.record.to_dict() if self.record is not None else None,
            "extras": _thaw_json(self.extras) if self.extras is not None else None,
        }


DatasetMutationOutcome = MutationReceipt
