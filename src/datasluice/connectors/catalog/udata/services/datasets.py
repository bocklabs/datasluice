"""Complete dual-mode uData dataset service over the shared guarded dispatch."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from typing import TYPE_CHECKING, Never, cast
from urllib.parse import unquote, urlsplit

from datasluice.connectors.catalog.udata.mapping import UDataPageEnvelope, parse_native_page, shape_dataset_page
from datasluice.connectors.catalog.udata.models.datasets import (
    DatasetCreateInput,
    DatasetDeleteOptions,
    DatasetExtrasDelete,
    DatasetExtrasUpdate,
    DatasetFollowersQuery,
    DatasetListQuery,
    DatasetMutationResult,
    DatasetSearchQuery,
    DatasetSuggestQuery,
    DatasetUpdateInput,
    NativeDatasetRecord,
)
from datasluice.connectors.catalog.udata.services._receipts import (
    FailureReceipt,
    ResultShaper,
    _error_status,
    _mutation_outcome,
    _operation_id,
    _policy_metadata,
    _receipt_policy,
    _run_receipted_mutation,
    _run_receipted_mutation_async,
)
from datasluice.connectors.catalog.udata.settlement import ASYNC_SETTLEMENT_ERRORS, SETTLEMENT_ERRORS
from datasluice.connectors.catalog.udata.wire import datasets as wire
from datasluice.domain.catalog.auth import EffectivePermissions, UDataCredential, credential_scope
from datasluice.domain.catalog.ids import CatalogId, CatalogPlatform, ResourceKind
from datasluice.domain.catalog.models import MappingRecord, NativeRecord, PlatformMetadata, redact_record_payload
from datasluice.domain.catalog.redaction import contains_credential_content, redact_string
from datasluice.domain.catalog.safety import MutationPolicy
from datasluice.errors.catalog import (
    ForbiddenError,
    NativeCatalogError,
    UnauthenticatedError,
)
from datasluice.runtime.mutation import build_mutation_receipt

if TYPE_CHECKING:
    from datasluice.connectors.catalog.udata.clients import AsyncUDataClient, SyncUDataClient
    from datasluice.domain.catalog.receipts import MutationReceipt

_CREATE_OPERATION = "<create>"


def _require_mutation_permission(
    resolved: object,
    operation: str,
    permissions: EffectivePermissions | None,
    *,
    admin: bool = False,
) -> UDataCredential:
    """Require a resolved uData credential plus permission evidence before dispatch."""
    if not isinstance(resolved, UDataCredential):
        raise UnauthenticatedError(
            "Dataset mutations require an explicitly resolved uData API credential.",
            operation=operation,
            platform="udata",
            capability_state="unauthorized",
            safe_action="Construct the client with UDataCredential or a resolver yielding one.",
        )
    if permissions is None:
        raise ForbiddenError(
            "Dataset mutations require explicit effective-permission evidence.",
            operation=operation,
            platform="udata",
            capability_state="forbidden",
            safe_action="Pass EffectivePermissions.for_credential for the resolved credential identity.",
        )
    if permissions.platform != CatalogPlatform.UDATA:
        raise ForbiddenError(
            "Dataset mutation permission evidence must declare the uData platform.",
            operation=operation,
            platform="udata",
            capability_state="forbidden",
            safe_action="Pass EffectivePermissions for the uData platform.",
        )
    if not permissions.authenticated:
        raise ForbiddenError(
            "Dataset mutation permission evidence must be authenticated.",
            operation=operation,
            platform="udata",
            capability_state="forbidden",
            safe_action="Pass authenticated EffectivePermissions derived from the resolved credential.",
        )
    expected_scope = credential_scope(resolved)
    if permissions.credential_scope != expected_scope:
        raise ForbiddenError(
            "Dataset mutation permission evidence does not match the resolved credential identity.",
            operation=operation,
            platform="udata",
            capability_state="forbidden",
            safe_action="Build permission evidence with EffectivePermissions.for_credential using this credential.",
        )
    permissions.require(operation, roles={"admin"} if admin else frozenset())
    return resolved


def _safe_target_value(target_id: object, *, opaque: bool = False) -> str:
    """Return a bounded receipt target without retaining credential-shaped input."""
    raw = target_id if isinstance(target_id, str) else type(target_id).__name__
    if not opaque and not contains_credential_content(raw):
        scrubbed = redact_string(raw)
        if scrubbed and len(scrubbed) <= 64 and scrubbed.isprintable():
            return scrubbed
    return f"request:{hashlib.sha256(raw.encode(errors='surrogatepass')).hexdigest()[:24]}"


def _receipt_target(target_id: object, *, opaque: bool = False) -> CatalogId:
    return CatalogId(
        platform=CatalogPlatform.UDATA,
        resource_kind=ResourceKind.DATASET,
        value=_safe_target_value(target_id, opaque=opaque),
    )


def _build_receipt(
    operation: str,
    target_id: object,
    policy: MutationPolicy | None,
    outcome: str,
    *,
    status_code: int = 0,
    mutation: str,
    opaque_target: bool = False,
) -> MutationReceipt:
    return build_mutation_receipt(
        _operation_id(operation),
        _receipt_target(target_id, opaque=opaque_target),
        _receipt_policy(policy),
        outcome,
        {
            "mutation": mutation,
            "status_code": status_code,
            "policy": _policy_metadata(policy),
        },
    )


def _header(headers: Mapping[str, str], name: str) -> str | None:
    """Read one response header without depending on its casing."""
    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return value
    return None


def _rdf_redirect_receipt(
    operation: str,
    requested_id: str,
    headers: Mapping[str, str],
    status_code: int,
    origin: str,
    path_pattern: str,
    subject: str,
) -> MutationReceipt:
    """Validate a native RDF redirect for one record kind and retain a redacted receipt."""
    location = _header(headers, "location")
    if not location:
        raise NativeCatalogError(
            "The uData RDF redirect response omits its Location header.",
            operation=operation,
            platform="udata",
            status_code=status_code,
        )
    parsed = urlsplit(location)
    configured = urlsplit(origin)
    if parsed.query or parsed.fragment or parsed.scheme not in ("", configured.scheme):
        raise NativeCatalogError(
            "The uData RDF redirect target is not a same-origin URL.",
            operation=operation,
            platform="udata",
            status_code=status_code,
        )
    if parsed.netloc and parsed.netloc != configured.netloc:
        raise NativeCatalogError(
            "The uData RDF redirect points outside the configured deployment origin.",
            operation=operation,
            platform="udata",
            status_code=status_code,
        )
    match = re.fullmatch(path_pattern, parsed.path)
    if match is None:
        raise NativeCatalogError(
            f"The uData RDF redirect target is not a {subject} RDF document.",
            operation=operation,
            platform="udata",
            status_code=status_code,
        )
    record_id = unquote(match.group(1))
    if record_id != requested_id or any(character in record_id for character in "/?#"):
        raise NativeCatalogError(
            f"The uData RDF redirect target does not identify the requested {subject}.",
            operation=operation,
            platform="udata",
            status_code=status_code,
        )
    extension = match.group(2)
    if extension is not None:
        wire.media_type_for_format(extension, operation=operation)
    receipt = _build_receipt(
        operation,
        requested_id,
        None,
        "skipped",
        status_code=status_code,
        mutation="rdf_redirect",
    )
    return cast(
        "MutationReceipt", replace(receipt, target=replace(receipt.target, resource_kind=ResourceKind(subject)))
    )


def _redirect_receipt(
    operation: str,
    requested_id: str,
    headers: Mapping[str, str],
    status_code: int,
    origin: str,
) -> MutationReceipt:
    """Validate a native dataset RDF redirect and retain a shared redacted receipt."""
    return _rdf_redirect_receipt(
        operation,
        requested_id,
        headers,
        status_code,
        origin,
        r"/api/1/datasets/([^/]+)/rdf(?:\.([A-Za-z0-9_-]+))?",
        "dataset",
    )


def _sync_create_dispatch(
    client: SyncUDataClient,
    client_input: DatasetCreateInput,
    operation: str,
    permissions: EffectivePermissions,
    mutation_policy: MutationPolicy | None,
) -> tuple[int, object, object]:
    resolved = _require_mutation_permission(client._resolved_credential(operation), operation, permissions)
    _enforce_mutation_policy(operation, client_input.title, mutation_policy)
    method, path, _, body = wire.create_request(client_input)
    return client._dataset_call(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


def _sync_update_dispatch(
    client: SyncUDataClient,
    dataset_id: str,
    client_input: DatasetUpdateInput,
    operation: str,
    permissions: EffectivePermissions,
    mutation_policy: MutationPolicy | None,
) -> tuple[int, object, object]:
    identifier = wire._required_id(dataset_id, operation=operation)
    resolved = _require_mutation_permission(client._resolved_credential(operation), operation, permissions)
    _enforce_mutation_policy(operation, identifier, mutation_policy)
    method, path, _, body = wire.update_request(identifier, client_input)
    return client._dataset_call(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


def _sync_delete_dispatch(
    client: SyncUDataClient,
    dataset_id: str,
    permissions: EffectivePermissions,
    options: DatasetDeleteOptions,
    mutation_policy: MutationPolicy | None,
    operation: str,
) -> tuple[int, object, object]:
    identifier = wire._required_id(dataset_id, operation=operation)
    resolved = _require_mutation_permission(client._resolved_credential(operation), operation, permissions)
    _enforce_mutation_policy(operation, identifier, mutation_policy, destructive=True)
    method, path, _, body = wire.delete_request(identifier, options)
    return client._dataset_call(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


def _sync_feature_dispatch(
    client: SyncUDataClient,
    dataset_id: str,
    permissions: EffectivePermissions | None,
    mutation_policy: MutationPolicy | None,
    operation: str,
    *,
    featured: bool,
) -> tuple[int, object, object]:
    identifier = wire._required_id(dataset_id, operation=operation)
    resolved = _require_mutation_permission(client._resolved_credential(operation), operation, permissions, admin=True)
    _enforce_mutation_policy(operation, identifier, mutation_policy, destructive=not featured)
    method, path, _, body = wire.featured_request(identifier, featured)
    return client._dataset_call(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


def _sync_follower_dispatch(
    client: SyncUDataClient,
    dataset_id: str,
    operation: str,
    permissions: EffectivePermissions,
    mutation_policy: MutationPolicy | None,
    *,
    following: bool,
) -> tuple[int, object, object]:
    method, path, _, _ = (
        wire.follow_dataset_request(dataset_id) if following else wire.unfollow_dataset_request(dataset_id)
    )
    resolved = _require_mutation_permission(client._resolved_credential(operation), operation, permissions)
    _enforce_mutation_policy(operation, dataset_id, mutation_policy, destructive=not following)
    return client._dataset_call(
        method=method,
        path=path,
        owning_operation=operation,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


def _sync_extras_update_dispatch(
    client: SyncUDataClient,
    dataset_id: str,
    client_input: DatasetExtrasUpdate,
    operation: str,
    permissions: EffectivePermissions,
    mutation_policy: MutationPolicy | None,
) -> tuple[int, object, object]:
    identifier = wire._required_id(dataset_id, operation=operation)
    resolved = _require_mutation_permission(client._resolved_credential(operation), operation, permissions)
    _enforce_mutation_policy(
        operation, identifier, mutation_policy, destructive=any(value is None for value in client_input.values.values())
    )
    method, path, _, body = wire.v2_extras_put_request(identifier, client_input)
    return client._dataset_call(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


def _sync_extras_delete_dispatch(
    client: SyncUDataClient,
    dataset_id: str,
    client_input: DatasetExtrasDelete,
    operation: str,
    permissions: EffectivePermissions,
    mutation_policy: MutationPolicy | None,
) -> tuple[int, object, object]:
    identifier = wire._required_id(dataset_id, operation=operation)
    resolved = _require_mutation_permission(client._resolved_credential(operation), operation, permissions)
    _enforce_mutation_policy(operation, identifier, mutation_policy, destructive=True)
    method, path, _, body = wire.v2_extras_delete_request(identifier, client_input)
    return client._dataset_call(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


async def _async_create_dispatch(
    client: AsyncUDataClient,
    client_input: DatasetCreateInput,
    operation: str,
    permissions: EffectivePermissions,
    mutation_policy: MutationPolicy | None,
) -> tuple[int, object, object]:
    resolved = await client._resolved_credential_async(operation)
    _require_mutation_permission(resolved, operation, permissions)
    _enforce_mutation_policy(operation, client_input.title, mutation_policy)
    method, path, _, body = wire.create_request(client_input)
    return await client._dataset_call_async(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


async def _async_update_dispatch(
    client: AsyncUDataClient,
    dataset_id: str,
    client_input: DatasetUpdateInput,
    operation: str,
    permissions: EffectivePermissions,
    mutation_policy: MutationPolicy | None,
) -> tuple[int, object, object]:
    identifier = wire._required_id(dataset_id, operation=operation)
    resolved = await client._resolved_credential_async(operation)
    _require_mutation_permission(resolved, operation, permissions)
    _enforce_mutation_policy(operation, identifier, mutation_policy)
    method, path, _, body = wire.update_request(identifier, client_input)
    return await client._dataset_call_async(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


async def _async_delete_dispatch(
    client: AsyncUDataClient,
    dataset_id: str,
    permissions: EffectivePermissions,
    options: DatasetDeleteOptions,
    mutation_policy: MutationPolicy | None,
    operation: str,
) -> tuple[int, object, object]:
    identifier = wire._required_id(dataset_id, operation=operation)
    resolved = await client._resolved_credential_async(operation)
    _require_mutation_permission(resolved, operation, permissions)
    _enforce_mutation_policy(operation, identifier, mutation_policy, destructive=True)
    method, path, _, body = wire.delete_request(identifier, options)
    return await client._dataset_call_async(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


async def _async_feature_dispatch(
    client: AsyncUDataClient,
    dataset_id: str,
    permissions: EffectivePermissions | None,
    mutation_policy: MutationPolicy | None,
    operation: str,
    *,
    featured: bool,
) -> tuple[int, object, object]:
    identifier = wire._required_id(dataset_id, operation=operation)
    resolved = await client._resolved_credential_async(operation)
    _require_mutation_permission(resolved, operation, permissions, admin=True)
    _enforce_mutation_policy(operation, identifier, mutation_policy, destructive=not featured)
    method, path, _, body = wire.featured_request(identifier, featured)
    return await client._dataset_call_async(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


async def _async_follower_dispatch(
    client: AsyncUDataClient,
    dataset_id: str,
    operation: str,
    permissions: EffectivePermissions,
    mutation_policy: MutationPolicy | None,
    *,
    following: bool,
) -> tuple[int, object, object]:
    method, path, _, _ = (
        wire.follow_dataset_request(dataset_id) if following else wire.unfollow_dataset_request(dataset_id)
    )
    resolved = await client._resolved_credential_async(operation)
    _require_mutation_permission(resolved, operation, permissions)
    _enforce_mutation_policy(operation, dataset_id, mutation_policy, destructive=not following)
    return await client._dataset_call_async(
        method=method,
        path=path,
        owning_operation=operation,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


async def _async_extras_update_dispatch(
    client: AsyncUDataClient,
    dataset_id: str,
    client_input: DatasetExtrasUpdate,
    operation: str,
    permissions: EffectivePermissions,
    mutation_policy: MutationPolicy | None,
) -> tuple[int, object, object]:
    identifier = wire._required_id(dataset_id, operation=operation)
    resolved = await client._resolved_credential_async(operation)
    _require_mutation_permission(resolved, operation, permissions)
    _enforce_mutation_policy(
        operation, identifier, mutation_policy, destructive=any(value is None for value in client_input.values.values())
    )
    method, path, _, body = wire.v2_extras_put_request(identifier, client_input)
    return await client._dataset_call_async(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


async def _async_extras_delete_dispatch(
    client: AsyncUDataClient,
    dataset_id: str,
    client_input: DatasetExtrasDelete,
    operation: str,
    permissions: EffectivePermissions,
    mutation_policy: MutationPolicy | None,
) -> tuple[int, object, object]:
    identifier = wire._required_id(dataset_id, operation=operation)
    resolved = await client._resolved_credential_async(operation)
    _require_mutation_permission(resolved, operation, permissions)
    _enforce_mutation_policy(operation, identifier, mutation_policy, destructive=True)
    method, path, _, body = wire.v2_extras_delete_request(identifier, client_input)
    return await client._dataset_call_async(
        method=method,
        path=path,
        owning_operation=operation,
        json_body=body,
        permissions=permissions,
        credential=resolved,
        idempotency_policy=mutation_policy.idempotency if mutation_policy is not None else None,
    )


def _mutation_shapers(
    operation: str,
    target_id: object,
    policy: MutationPolicy | None,
    decode: Callable[[object], object],
    mutation: str,
    *,
    opaque_target: bool,
    success_target: Callable[[object], object] | None,
) -> tuple[FailureReceipt, ResultShaper[DatasetMutationResult]]:
    def failure_receipt(error: BaseException, response: object | None) -> MutationReceipt:
        return _build_receipt(
            operation,
            target_id,
            policy,
            _mutation_outcome(error, response),
            status_code=_error_status(error, response),
            mutation=mutation,
            opaque_target=opaque_target,
        )

    def completed(status: int, payload: object, response: object | None) -> DatasetMutationResult:
        try:
            value = decode(payload)
        except NativeCatalogError as error:
            error.status_code = status
            raise
        receipt_target = success_target(value) if success_target is not None else target_id
        receipt = _build_receipt(operation, receipt_target, policy, "succeeded", status_code=status, mutation=mutation)
        return DatasetMutationResult(
            receipt=receipt,
            record=value if isinstance(value, NativeRecord) else None,
            extras=value if isinstance(value, Mapping) else None,
        )

    return failure_receipt, completed


def _mutating(
    operation: str,
    target_id: object,
    policy: MutationPolicy | None,
    dispatch: Callable[[], tuple[int, object, object]],
    decode: Callable[[object], object],
    mutation: str,
    *,
    opaque_target: bool = False,
    success_target: Callable[[object], object] | None = None,
) -> DatasetMutationResult:
    """Run one mutation with a receipt for every rejected, failed, and successful path."""
    failure_receipt, completed = _mutation_shapers(
        operation, target_id, policy, decode, mutation, opaque_target=opaque_target, success_target=success_target
    )
    return _run_receipted_mutation(dispatch, failure_receipt, completed, errors=SETTLEMENT_ERRORS)


async def _amutating(
    operation: str,
    target_id: object,
    policy: MutationPolicy | None,
    dispatch: Callable[[], Awaitable[tuple[int, object, object]]],
    decode: Callable[[object], object],
    mutation: str,
    *,
    opaque_target: bool = False,
    success_target: Callable[[object], object] | None = None,
) -> DatasetMutationResult:
    """Run one async mutation with the same receipt seam as the sync path."""
    failure_receipt, completed = _mutation_shapers(
        operation, target_id, policy, decode, mutation, opaque_target=opaque_target, success_target=success_target
    )
    return await _run_receipted_mutation_async(dispatch, failure_receipt, completed, errors=ASYNC_SETTLEMENT_ERRORS)


class SyncDatasetsService:
    """Typed synchronous dataset operations for every assigned coverage row."""

    def __init__(self, client: SyncUDataClient) -> None:
        """Bind the service to one strict sync client."""
        self._client = client

    def list_dataset_followers(self, dataset_id: str, query: DatasetFollowersQuery | None = None) -> MappingRecord:
        operation = wire.DATASET_OPERATIONS["list_followers"]
        method, path, _, _ = wire.list_dataset_followers_request(dataset_id, query or DatasetFollowersQuery())
        status, payload, _ = self._client._dataset_call(method=method, path=path, owning_operation=operation)
        return wire.parse_dataset_followers(payload, status_code=status)

    def follow_dataset(
        self,
        dataset_id: str,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        operation = wire.DATASET_OPERATIONS["follow"]
        return _mutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _sync_follower_dispatch(
                self._client, dataset_id, operation, permissions, mutation_policy, following=True
            ),
            lambda payload: wire.parse_dataset_follower_count(payload, operation=operation),
            "followed",
        )

    def unfollow_dataset(
        self,
        dataset_id: str,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        operation = wire.DATASET_OPERATIONS["unfollow"]
        return _mutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _sync_follower_dispatch(
                self._client, dataset_id, operation, permissions, mutation_policy, following=False
            ),
            lambda payload: wire.parse_dataset_follower_count(payload, operation=operation),
            "unfollowed",
        )

    def list(self, query: DatasetListQuery | None = None) -> UDataPageEnvelope[NativeDatasetRecord]:
        """GET /api/1/datasets/ (row 39)."""
        operation = wire.DATASET_OPERATIONS["list"]
        method, path, _, _ = wire.list_request(query or DatasetListQuery())
        status, payload, _ = self._client._dataset_call(method=method, path=path, owning_operation=operation)
        return _shape_page(payload, operation=operation, status_code=status)

    def create(
        self,
        client_input: DatasetCreateInput,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """POST /api/1/datasets/ (row 40)."""
        operation = wire.DATASET_OPERATIONS["create"]
        return _mutating(
            operation,
            getattr(client_input, "title", _CREATE_OPERATION),
            mutation_policy,
            lambda: _sync_create_dispatch(self._client, client_input, operation, permissions, mutation_policy),
            lambda payload: wire.parse_dataset_detail(payload, operation=operation),
            "created",
            opaque_target=True,
            success_target=lambda value: value.id.value if isinstance(value, NativeRecord) else _CREATE_OPERATION,
        )

    def recent_atom(self, query: DatasetListQuery | None = None) -> NativeRecord:
        """GET /api/1/datasets/recent.atom (row 41)."""
        operation = wire.DATASET_OPERATIONS["atom"]
        method, path, _, _ = wire.atom_request(query or DatasetListQuery())
        _, text, response = self._client._dataset_call(
            method=method, path=path, owning_operation=operation, raw_text=True
        )
        negotiated = _header(response.headers, "content-type")
        return wire.parse_text_document(
            cast("bytes", text), "application/atom+xml", response_media_type=negotiated, operation=operation
        )

    def get(self, dataset_id: str) -> NativeDatasetRecord:
        """GET /api/1/datasets/<id>/ (row 42)."""
        operation = wire.DATASET_OPERATIONS["get"]
        status, payload, _ = self._client._dataset_call(
            method="GET",
            path=f"/api/1/datasets/{wire._path_segment(wire._required_id(dataset_id, operation=operation))}/",
            owning_operation=operation,
        )
        return wire.parse_dataset_detail(payload, operation=operation, status_code=status)

    def update(
        self,
        dataset_id: str,
        client_input: DatasetUpdateInput,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """PUT /api/1/datasets/<id>/ (row 43)."""
        operation = wire.DATASET_OPERATIONS["update"]
        return _mutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _sync_update_dispatch(
                self._client, dataset_id, client_input, operation, permissions, mutation_policy
            ),
            lambda payload: wire.parse_dataset_detail(payload, operation=operation),
            "updated",
        )

    def delete(
        self,
        dataset_id: str,
        permissions: EffectivePermissions,
        options: DatasetDeleteOptions | None = None,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """DELETE /api/1/datasets/<id>/ (row 44); requires explicit destructive confirmation."""
        operation = wire.DATASET_OPERATIONS["delete"]
        return _mutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _sync_delete_dispatch(
                self._client, dataset_id, permissions, options or DatasetDeleteOptions(), mutation_policy, operation
            ),
            lambda payload: _decode_mutation_extras(payload, operation),
            "deleted",
        )

    def feature(
        self,
        dataset_id: str,
        permissions: EffectivePermissions | None = None,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """POST /api/1/datasets/<id>/featured/ (row 45); requires admin evidence."""
        operation = wire.DATASET_OPERATIONS["feature"]
        return _mutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _sync_feature_dispatch(
                self._client, dataset_id, permissions, mutation_policy, operation, featured=True
            ),
            lambda payload: wire.parse_dataset_detail(payload, operation=operation),
            "featured",
        )

    def unfeature(
        self,
        dataset_id: str,
        permissions: EffectivePermissions | None = None,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """DELETE /api/1/datasets/<id>/featured/ (row 46); requires admin evidence."""
        operation = wire.DATASET_OPERATIONS["unfeature"]
        return _mutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _sync_feature_dispatch(
                self._client, dataset_id, permissions, mutation_policy, operation, featured=False
            ),
            lambda payload: wire.parse_dataset_detail(payload, operation=operation),
            "unfeatured",
        )

    def rdf(self, dataset_id: str) -> NativeRecord | MutationReceipt:
        """GET /api/1/datasets/<id>/rdf (row 47)."""
        operation = wire.DATASET_OPERATIONS["rdf"]
        method, path, _, _ = wire.rdf_request(dataset_id, None, operation=operation)
        status, text_or_headers, response = self._client._dataset_call(
            method=method, path=path, owning_operation=operation, raw_text=True, redirect_mode=True
        )
        if status in {301, 302, 303, 307, 308}:
            return _redirect_receipt(
                operation,
                dataset_id,
                cast("Mapping[str, str]", text_or_headers),
                status,
                self._client._origin,
            )
        negotiated = _header(response.headers, "content-type")
        return wire.parse_text_document(
            cast("bytes", text_or_headers), "application/rdf+xml", response_media_type=negotiated, operation=operation
        )

    def rdf_format(self, dataset_id: str, fmt: str) -> NativeRecord:
        """GET /api/1/datasets/<id>/rdf.<format> (row 48)."""
        operation = wire.DATASET_OPERATIONS["rdf_format"]
        method, path, _, _ = wire.rdf_request(dataset_id, fmt, operation=operation)
        _, body, response = self._client._dataset_call(
            method=method, path=path, owning_operation=operation, raw_text=True
        )
        negotiated = _header(response.headers, "content-type") or wire.media_type_for_format(fmt, operation=operation)
        return wire.parse_text_document(
            cast("bytes", body),
            wire.media_type_for_format(fmt, operation=operation),
            response_media_type=negotiated,
            operation=operation,
        )

    def suggest(self, query: DatasetSuggestQuery) -> tuple[NativeDatasetRecord, ...]:
        """GET /api/1/datasets/suggest/ (row 67)."""
        operation = wire.DATASET_OPERATIONS["suggest"]
        method, path, _, _ = wire.suggest_request(query)
        status, payload, _ = self._client._dataset_call(method=method, path=path, owning_operation=operation)
        return wire.parse_suggestions(payload, operation=operation, status_code=status)

    def search_v2(self, query: DatasetSearchQuery | None = None) -> UDataPageEnvelope[NativeDatasetRecord]:
        """GET /api/2/datasets/search/ (row 75); retains facets and native links."""
        operation = wire.DATASET_OPERATIONS["v2_search"]
        method, path, _, _ = wire.v2_search_request(query or DatasetSearchQuery())
        status, payload, _ = self._client._dataset_call(method=method, path=path, owning_operation=operation)
        return _shape_page(payload, operation=operation, status_code=status)

    def list_v2(self, query: DatasetListQuery | None = None) -> UDataPageEnvelope[NativeDatasetRecord]:
        """GET /api/2/datasets/ (row 76); retains native pagination links."""
        operation = wire.DATASET_OPERATIONS["v2_list"]
        method, path, _, _ = wire.v2_list_request(query or DatasetListQuery())
        status, payload, _ = self._client._dataset_call(method=method, path=path, owning_operation=operation)
        return _shape_page(payload, operation=operation, status_code=status)

    def get_v2(self, dataset_id: str) -> NativeDatasetRecord:
        """GET /api/2/datasets/<id>/ (row 77)."""
        operation = wire.DATASET_OPERATIONS["v2_get"]
        identifier = wire._required_id(dataset_id, operation=operation)
        status, payload, _ = self._client._dataset_call(
            method="GET", path=f"/api/2/datasets/{wire._path_segment(identifier)}/", owning_operation=operation
        )
        return wire.parse_dataset_detail(payload, operation=operation, status_code=status)

    def get_extras_v2(self, dataset_id: str) -> Mapping[str, object]:
        """GET /api/2/datasets/<id>/extras/ (row 78)."""
        operation = wire.DATASET_OPERATIONS["v2_get_extras"]
        identifier = wire._required_id(dataset_id, operation=operation)
        status, payload, _ = self._client._dataset_call(
            method="GET",
            path=f"/api/2/datasets/{wire._path_segment(identifier)}/extras/",
            owning_operation=operation,
        )
        return wire.parse_extras(payload, operation=operation, status_code=status)

    def update_extras_v2(
        self,
        dataset_id: str,
        client_input: DatasetExtrasUpdate,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """Update dataset extras.

        Null values delete keys and require destructive confirmation.
        """
        operation = wire.DATASET_OPERATIONS["v2_update_extras"]
        return _mutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _sync_extras_update_dispatch(
                self._client, dataset_id, client_input, operation, permissions, mutation_policy
            ),
            lambda payload: wire.parse_extras(payload, operation=operation),
            "extras_updated",
        )

    def delete_extras_v2(
        self,
        dataset_id: str,
        client_input: DatasetExtrasDelete,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """DELETE /api/2/datasets/<id>/extras/ (row 80); requires destructive confirmation."""
        operation = wire.DATASET_OPERATIONS["v2_delete_extras"]
        return _mutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _sync_extras_delete_dispatch(
                self._client, dataset_id, client_input, operation, permissions, mutation_policy
            ),
            lambda payload: _decode_mutation_extras(payload, operation),
            "extras_deleted",
        )


def _enforce_mutation_policy(
    operation: str,
    target_id: str,
    policy: MutationPolicy | None,
    *,
    destructive: bool = False,
) -> None:
    """Enforce the shared mutation policy contract for any mutating dispatch.

    Every mutation requires an explicit confirmed policy. Destructive transitions additionally require the destructive
    flag, an explicit overwrite concurrency instruction, and no unsupported dry-run request or concurrency token (the
    stock uData API supports neither). Idempotency keys alone never authorize retries because the stock uData API has no
    idempotency-key header support.
    """

    def _reject(message: str, safe_action: str) -> Never:
        raise ForbiddenError(
            message,
            operation=operation,
            platform="udata",
            capability_state="forbidden",
            safe_action=safe_action,
        )

    if not isinstance(policy, MutationPolicy):
        _reject(
            "Dataset mutations require an explicit MutationPolicy.",
            "Pass MutationPolicy(confirmation=ConfirmationPolicy(confirmed=True), ...).",
        )
    confirmation = policy.confirmation
    if confirmation is None or not confirmation.confirmed:
        _reject(
            "The dataset mutation is not explicitly confirmed.",
            "Pass MutationPolicy(confirmation=ConfirmationPolicy(confirmed=True)).",
        )
    if confirmation.operation != operation or confirmation.target != target_id:
        _reject(
            "Mutation confirmation must be bound to this operation and target.",
            "Pass ConfirmationPolicy(confirmed=True, operation=..., target=...).",
        )
    if policy.dry_run.requested:
        _reject(
            "The stock uData API does not support dry-run previews.",
            "Retry without requesting a dry-run preview.",
        )
    if policy.concurrency is None or not policy.concurrency.overwrite:
        _reject(
            "The uData mutation requires explicit overwrite intent because no conditional token is supported.",
            "Pass ConcurrencyPolicy(overwrite=True).",
        )
    if policy.concurrency.token is not None:
        _reject(
            "The stock uData API has no conditional concurrency token support.",
            "Pass ConcurrencyPolicy(overwrite=True) for unconditional writes.",
        )
    if policy.idempotency.allows_retry():
        _reject(
            "The stock uData API does not support retrying dataset mutations safely.",
            "Leave the idempotency policy at its non-retrying default.",
        )
    if destructive:
        if not policy.destructive:
            _reject(
                "The destructive dataset mutation must declare MutationPolicy(destructive=True).",
                "Pass MutationPolicy(destructive=True) for delete transitions.",
            )
    elif policy.destructive:
        _reject(
            "A standard dataset mutation cannot carry a destructive policy tier.",
            "Pass MutationPolicy(destructive=False, ...).",
        )


def _decode_mutation_extras(payload: object, operation: str) -> Mapping[str, object]:
    """Decode a documented 204 empty or object extras response identically in both modes."""
    if payload is None:
        return {}
    return wire.parse_extras(payload, operation=operation)


def _shape_page(payload: object, *, operation: str, status_code: int) -> UDataPageEnvelope[NativeDatasetRecord]:
    """Decode a native page retaining links, field presence, and v2 facets."""
    try:
        page = parse_native_page(payload, operation=operation)
        envelope = shape_dataset_page(page, operation=operation, status_code=status_code)
        extensions = dict(envelope.platform.extensions) if envelope.platform is not None else {}
        extensions.update({"udata.nextpage": page.next_page, "udata.previouspage": page.previous_page})
        if isinstance(payload, Mapping) and "facets" in payload:
            facets = payload["facets"]
            if not isinstance(facets, Mapping):
                raise wire._invalid_field("facets", operation, "a JSON object")
            wire._validate_json_value(facets, operation=operation, path="facets")
            extensions["udata.facets"] = redact_record_payload(facets)
        metadata = PlatformMetadata(platform=CatalogPlatform.UDATA, extensions=extensions)
        return UDataPageEnvelope(
            items=envelope.items,
            page=envelope.page,
            platform=metadata,
            native_page=envelope.native_page,
        )
    except RecursionError:
        pass
    raise wire._dataset_nesting_error(operation, status_code)


class AsyncDatasetsService:
    """Typed asynchronous dataset operations mirroring the sync surface."""

    def __init__(self, client: AsyncUDataClient) -> None:
        """Bind the service to one strict async client."""
        self._client = client

    async def list_dataset_followers(
        self, dataset_id: str, query: DatasetFollowersQuery | None = None
    ) -> MappingRecord:
        operation = wire.DATASET_OPERATIONS["list_followers"]
        method, path, _, _ = wire.list_dataset_followers_request(dataset_id, query or DatasetFollowersQuery())
        status, payload, _ = await self._client._dataset_call_async(
            method=method, path=path, owning_operation=operation
        )
        return wire.parse_dataset_followers(payload, status_code=status)

    async def follow_dataset(
        self,
        dataset_id: str,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        operation = wire.DATASET_OPERATIONS["follow"]
        return await _amutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _async_follower_dispatch(
                self._client, dataset_id, operation, permissions, mutation_policy, following=True
            ),
            lambda payload: wire.parse_dataset_follower_count(payload, operation=operation),
            "followed",
        )

    async def unfollow_dataset(
        self,
        dataset_id: str,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        operation = wire.DATASET_OPERATIONS["unfollow"]
        return await _amutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _async_follower_dispatch(
                self._client, dataset_id, operation, permissions, mutation_policy, following=False
            ),
            lambda payload: wire.parse_dataset_follower_count(payload, operation=operation),
            "unfollowed",
        )

    async def list(self, query: DatasetListQuery | None = None) -> UDataPageEnvelope[NativeDatasetRecord]:
        """GET /api/1/datasets/ (row 39)."""
        operation = wire.DATASET_OPERATIONS["list"]
        method, path, _, _ = wire.list_request(query or DatasetListQuery())
        status, payload, _ = await self._client._dataset_call_async(
            method=method, path=path, owning_operation=operation
        )
        return _shape_page(payload, operation=operation, status_code=status)

    async def create(
        self,
        client_input: DatasetCreateInput,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """POST /api/1/datasets/ (row 40)."""
        operation = wire.DATASET_OPERATIONS["create"]
        return await _amutating(
            operation,
            getattr(client_input, "title", _CREATE_OPERATION),
            mutation_policy,
            lambda: _async_create_dispatch(self._client, client_input, operation, permissions, mutation_policy),
            lambda payload: wire.parse_dataset_detail(payload, operation=operation),
            "created",
            opaque_target=True,
            success_target=lambda value: value.id.value if isinstance(value, NativeRecord) else _CREATE_OPERATION,
        )

    async def recent_atom(self, query: DatasetListQuery | None = None) -> NativeRecord:
        """GET /api/1/datasets/recent.atom (row 41)."""
        operation = wire.DATASET_OPERATIONS["atom"]
        method, path, _, _ = wire.atom_request(query or DatasetListQuery())
        _, body, response = await self._client._dataset_call_async(
            method=method, path=path, owning_operation=operation, raw_text=True
        )
        negotiated = _header(response.headers, "content-type")
        return wire.parse_text_document(
            cast("bytes", body), "application/atom+xml", response_media_type=negotiated, operation=operation
        )

    async def get(self, dataset_id: str) -> NativeDatasetRecord:
        """GET /api/1/datasets/<id>/ (row 42)."""
        operation = wire.DATASET_OPERATIONS["get"]
        identifier = wire._required_id(dataset_id, operation=operation)
        status, payload, _ = await self._client._dataset_call_async(
            method="GET", path=f"/api/1/datasets/{wire._path_segment(identifier)}/", owning_operation=operation
        )
        return wire.parse_dataset_detail(payload, operation=operation, status_code=status)

    async def update(
        self,
        dataset_id: str,
        client_input: DatasetUpdateInput,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """PUT /api/1/datasets/<id>/ (row 43)."""
        operation = wire.DATASET_OPERATIONS["update"]
        return await _amutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _async_update_dispatch(
                self._client, dataset_id, client_input, operation, permissions, mutation_policy
            ),
            lambda payload: wire.parse_dataset_detail(payload, operation=operation),
            "updated",
        )

    async def delete(
        self,
        dataset_id: str,
        permissions: EffectivePermissions,
        options: DatasetDeleteOptions | None = None,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """DELETE /api/1/datasets/<id>/ (row 44); requires explicit destructive confirmation."""
        operation = wire.DATASET_OPERATIONS["delete"]
        return await _amutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _async_delete_dispatch(
                self._client, dataset_id, permissions, options or DatasetDeleteOptions(), mutation_policy, operation
            ),
            lambda payload: _decode_mutation_extras(payload, operation),
            "deleted",
        )

    async def feature(
        self,
        dataset_id: str,
        permissions: EffectivePermissions | None = None,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """POST /api/1/datasets/<id>/featured/ (row 45); requires admin evidence."""
        operation = wire.DATASET_OPERATIONS["feature"]
        return await _amutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _async_feature_dispatch(
                self._client, dataset_id, permissions, mutation_policy, operation, featured=True
            ),
            lambda payload: wire.parse_dataset_detail(payload, operation=operation),
            "featured",
        )

    async def unfeature(
        self,
        dataset_id: str,
        permissions: EffectivePermissions | None = None,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """DELETE /api/1/datasets/<id>/featured/ (row 46); requires admin evidence."""
        operation = wire.DATASET_OPERATIONS["unfeature"]
        return await _amutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _async_feature_dispatch(
                self._client, dataset_id, permissions, mutation_policy, operation, featured=False
            ),
            lambda payload: wire.parse_dataset_detail(payload, operation=operation),
            "unfeatured",
        )

    async def rdf(self, dataset_id: str) -> NativeRecord | MutationReceipt:
        """GET /api/1/datasets/<id>/rdf (row 47); see the sync variant."""
        operation = wire.DATASET_OPERATIONS["rdf"]
        method, path, _, _ = wire.rdf_request(dataset_id, None, operation=operation)
        status, text_or_headers, response = await self._client._dataset_call_async(
            method=method, path=path, owning_operation=operation, raw_text=True, redirect_mode=True
        )
        if status in {301, 302, 303, 307, 308}:
            return _redirect_receipt(
                operation,
                dataset_id,
                cast("Mapping[str, str]", text_or_headers),
                status,
                self._client._origin,
            )
        negotiated = _header(response.headers, "content-type")
        return wire.parse_text_document(
            cast("bytes", text_or_headers), "application/rdf+xml", response_media_type=negotiated, operation=operation
        )

    async def rdf_format(self, dataset_id: str, fmt: str) -> NativeRecord:
        """GET /api/1/datasets/<id>/rdf.<format> (row 48)."""
        operation = wire.DATASET_OPERATIONS["rdf_format"]
        method, path, _, _ = wire.rdf_request(dataset_id, fmt, operation=operation)
        _, body, response = await self._client._dataset_call_async(
            method=method, path=path, owning_operation=operation, raw_text=True
        )
        negotiated = _header(response.headers, "content-type") or wire.media_type_for_format(fmt, operation=operation)
        return wire.parse_text_document(
            cast("bytes", body),
            wire.media_type_for_format(fmt, operation=operation),
            response_media_type=negotiated,
            operation=operation,
        )

    async def suggest(self, query: DatasetSuggestQuery) -> tuple[NativeDatasetRecord, ...]:
        """GET /api/1/datasets/suggest/ (row 67)."""
        operation = wire.DATASET_OPERATIONS["suggest"]
        method, path, _, _ = wire.suggest_request(query)
        status, payload, _ = await self._client._dataset_call_async(
            method=method, path=path, owning_operation=operation
        )
        return wire.parse_suggestions(payload, operation=operation, status_code=status)

    async def search_v2(self, query: DatasetSearchQuery | None = None) -> UDataPageEnvelope[NativeDatasetRecord]:
        """GET /api/2/datasets/search/ (row 75); retains facets and native links."""
        operation = wire.DATASET_OPERATIONS["v2_search"]
        method, path, _, _ = wire.v2_search_request(query or DatasetSearchQuery())
        status, payload, _ = await self._client._dataset_call_async(
            method=method, path=path, owning_operation=operation
        )
        return _shape_page(payload, operation=operation, status_code=status)

    async def list_v2(self, query: DatasetListQuery | None = None) -> UDataPageEnvelope[NativeDatasetRecord]:
        """GET /api/2/datasets/ (row 76); retains native pagination links."""
        operation = wire.DATASET_OPERATIONS["v2_list"]
        method, path, _, _ = wire.v2_list_request(query or DatasetListQuery())
        status, payload, _ = await self._client._dataset_call_async(
            method=method, path=path, owning_operation=operation
        )
        return _shape_page(payload, operation=operation, status_code=status)

    async def get_v2(self, dataset_id: str) -> NativeDatasetRecord:
        """GET /api/2/datasets/<id>/ (row 77)."""
        operation = wire.DATASET_OPERATIONS["v2_get"]
        identifier = wire._required_id(dataset_id, operation=operation)
        status, payload, _ = await self._client._dataset_call_async(
            method="GET", path=f"/api/2/datasets/{wire._path_segment(identifier)}/", owning_operation=operation
        )
        return wire.parse_dataset_detail(payload, operation=operation, status_code=status)

    async def get_extras_v2(self, dataset_id: str) -> Mapping[str, object]:
        """GET /api/2/datasets/<id>/extras/ (row 78)."""
        operation = wire.DATASET_OPERATIONS["v2_get_extras"]
        identifier = wire._required_id(dataset_id, operation=operation)
        status, payload, _ = await self._client._dataset_call_async(
            method="GET",
            path=f"/api/2/datasets/{wire._path_segment(identifier)}/extras/",
            owning_operation=operation,
        )
        return wire.parse_extras(payload, operation=operation, status_code=status)

    async def update_extras_v2(
        self,
        dataset_id: str,
        client_input: DatasetExtrasUpdate,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """Update dataset extras.

        Null values delete keys and require destructive confirmation.
        """
        operation = wire.DATASET_OPERATIONS["v2_update_extras"]
        return await _amutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _async_extras_update_dispatch(
                self._client, dataset_id, client_input, operation, permissions, mutation_policy
            ),
            lambda payload: wire.parse_extras(payload, operation=operation),
            "extras_updated",
        )

    async def delete_extras_v2(
        self,
        dataset_id: str,
        client_input: DatasetExtrasDelete,
        permissions: EffectivePermissions,
        mutation_policy: MutationPolicy | None = None,
    ) -> DatasetMutationResult:
        """DELETE /api/2/datasets/<id>/extras/ (row 80); requires destructive confirmation."""
        operation = wire.DATASET_OPERATIONS["v2_delete_extras"]
        return await _amutating(
            operation,
            dataset_id,
            mutation_policy,
            lambda: _async_extras_delete_dispatch(
                self._client, dataset_id, client_input, operation, permissions, mutation_policy
            ),
            lambda payload: _decode_mutation_extras(payload, operation),
            "extras_deleted",
        )
