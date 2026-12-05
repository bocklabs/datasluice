"""Typed sync and async OAuth and authentication services for stock uData /oauth routes."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from datasluice.connectors.catalog.udata.models.oauth import (
    OAuthAuthorizeDecision,
    OAuthClientRequest,
    OAuthConsentOutcome,
    OAuthConsentSummary,
    OAuthErrorDocument,
    OAuthRevokeRequest,
    OAuthTokenRequest,
    OAuthTokenResult,
)
from datasluice.connectors.catalog.udata.secrets import UDataOAuthSecret
from datasluice.connectors.catalog.udata.services._receipts import _attach_receipt as _attach
from datasluice.connectors.catalog.udata.services._receipts import (
    _error_status,
    _failure_event,
    _mutation_outcome,
)
from datasluice.connectors.catalog.udata.services.datasets import (
    _enforce_mutation_policy,
    _require_mutation_permission,
)
from datasluice.connectors.catalog.udata.services.organizations_memberships import _org_receipt
from datasluice.connectors.catalog.udata.settlement import ASYNC_SETTLEMENT_ERRORS, SETTLEMENT_ERRORS
from datasluice.connectors.catalog.udata.wire import oauth as wire
from datasluice.domain.catalog.auth import EffectivePermissions
from datasluice.domain.catalog.ids import ResourceKind
from datasluice.domain.catalog.safety import MutationPolicy
from datasluice.errors.catalog import BudgetExhaustedError, CatalogValidationError, NativeCatalogError
from datasluice.runtime.transport.base import RuntimeResponse

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from datasluice.connectors.catalog.udata.clients import AsyncUDataClient, SyncUDataClient
    from datasluice.domain.catalog.receipts import MutationReceipt

type Permissions = EffectivePermissions
type Policy = MutationPolicy | None

_DESTRUCTIVE = frozenset({"revoke_token"})
_KIND = ResourceKind("oauth-token")


def _target(name: str) -> str:
    """Bind every OAuth mutation receipt to a bounded, non-secret target."""
    return "self" if name == "authorize_post" else f"request:{name}"


def _scrub(response: RuntimeResponse | None) -> RuntimeResponse | None:
    """Drop the retained response body so no form secret survives a failure."""
    return None if response is None else RuntimeResponse(status_code=response.status_code, headers={}, body=b"")


def _discard_payload(payload: object) -> None:
    if isinstance(payload, dict):
        payload.clear()


def _discard_result(result: object) -> None:
    if isinstance(result, OAuthTokenResult):
        for secret in (result.access_token, result.refresh_token):
            if isinstance(secret, UDataOAuthSecret):
                secret.discard()


def _validate_exchange_endpoint(body: object, origin: str) -> None:
    if (
        isinstance(body, OAuthTokenRequest)
        and body.authorization is not None
        and body.authorization._descriptor.token_url != origin + "/oauth/token"
    ):
        raise CatalogValidationError(
            "The uData token endpoint must match its authorization binding.",
            operation=wire.OPERATIONS["access_token"],
            platform=wire.PLATFORM.value,
            safe_action=(
                "Bind the authorization flow to this deployment's /oauth/token endpoint before exchanging grants."
            ),
        )


def _validate_consent_redirect(body: object, response: RuntimeResponse) -> None:
    if (
        isinstance(body, OAuthAuthorizeDecision)
        and body.authorization is not None
        and 300 <= response.status_code < 400
    ):
        locations = [value for key, value in response.headers.items() if key.lower() == "location"]
        try:
            if len(locations) != 1:
                raise ValueError("The uData consent response must contain exactly one redirect location.")
            body.authorization.validate_callback_redirect(locations[0])
        finally:
            locations.clear()


def _json_or_none(payload: object, name: str, media_type: str) -> object:
    """raw_text returns bytes; only a valid JSON media body becomes a decoded document."""
    if not isinstance(payload, bytes):
        return payload
    if media_type.split(";", 1)[0].strip().lower() != "application/json":
        return None
    try:
        return json.loads(payload)
    except ValueError as error:
        raise CatalogValidationError(
            "The uData OAuth response contains malformed JSON.",
            operation=wire.OPERATIONS[name],
            platform=wire.PLATFORM.value,
            safe_action="Verify the response against the pinned OAuth schema.",
        ) from error


def _media_type(headers: Mapping[str, str]) -> str:
    for key, value in headers.items():
        if key.lower() == "content-type":
            return value
    return "application/octet-stream"


def _success_receipt(operation: str, target: str, policy: Policy, status: int) -> MutationReceipt:
    """Build the redacted receipt for one successful OAuth mutation."""
    return _org_receipt(operation, target, policy, "succeeded", status, "oauth", kind=_KIND)


def _token_result(name: str, payload: object, receipt: MutationReceipt) -> OAuthTokenResult:
    return wire.parse_token(name, payload, receipt)


def _revocation_result(payload: object, receipt: MutationReceipt) -> OAuthTokenResult:
    """RFC 7009 revocation answers 200 with an empty body and no document."""
    return (
        OAuthTokenResult(receipt=receipt, token_type="Bearer")
        if payload is None
        else wire.parse_token("revoke_token", payload, receipt)
    )


def _consent_outcome(accepted: bool, status: int, media_type: str) -> OAuthConsentOutcome:
    """Report the status stock returned instead of inventing a consent document."""
    return OAuthConsentOutcome(
        accepted=accepted, status_code=status, media_type=media_type.split(";", 1)[0].strip().lower()
    )


def _error_receipt(
    error: BaseException,
    name: str,
    policy: Policy,
    response: RuntimeResponse | None,
    *,
    interrupted: bool,
    dispatched: bool,
) -> None:
    operation = wire.OPERATIONS[name]
    outcome = (
        "ambiguous"
        if dispatched and (interrupted or isinstance(error, BudgetExhaustedError))
        else _mutation_outcome(error, response, dispatched=dispatched)
    )
    _attach(
        error, _org_receipt(operation, _target(name), policy, outcome, _error_status(error, response), name, kind=_KIND)
    )


def _begin_write(
    origin: str,
    name: str,
    body: object,
    operation: str,
    mutation_policy: Policy,
) -> tuple[str, str, dict[str, str], wire.OAuthForm | None]:
    _validate_exchange_endpoint(body, origin)
    if name != "access_token":
        _enforce_mutation_policy(operation, _target(name), mutation_policy, destructive=name in _DESTRUCTIVE)
    return wire.build_request(name, body)


def _write_arguments(
    name: str,
    operation: str,
    permissions: Permissions,
    credential: object,
    mutation_policy: Policy,
    encoded: wire.OAuthForm | None,
) -> Any:
    return {
        "owning_operation": operation,
        "permissions": permissions,
        "credential": credential,
        "idempotency_policy": mutation_policy.idempotency if mutation_policy else None,
        "emit_success": False,
        "form_body": encoded,
        "omit_credential": not wire.sends_credential(name),
        "raw_text": name == "authorize_post",
        "redirect_mode": True,
    }


def _finish_write[Result](
    body: object,
    status: int,
    payload: object,
    response: RuntimeResponse,
    decode: Callable[[int, object, str], Result],
) -> Result:
    _validate_consent_redirect(body, response)
    return decode(status, payload, _media_type(response.headers))


def _settle_write_failure(
    error: BaseException,
    name: str,
    mutation_policy: Policy,
    payload: object,
    result: object,
    response: RuntimeResponse | None,
    encoded: wire.OAuthForm | None,
) -> None:
    _discard_payload(payload)
    _discard_result(result)
    _error_receipt(
        error,
        name,
        mutation_policy,
        _scrub(response),
        interrupted=isinstance(error, (KeyboardInterrupt, SystemExit, GeneratorExit)),
        dispatched=encoded is not None and encoded.send_started,
    )


class SyncAuthOAuthService:
    """Named synchronous stock uData /oauth routes."""

    def __init__(self, client: SyncUDataClient) -> None:
        self._client = client

    @property
    def error_type(self) -> type[NativeCatalogError]:
        return NativeCatalogError

    def _read[Result](
        self,
        name: str,
        query: OAuthClientRequest,
        permissions: Permissions,
        decode: Callable[[int, object, str], Result],
    ) -> Result:
        operation = wire.OPERATIONS[name]
        response: RuntimeResponse | None = None
        try:
            credential = _require_mutation_permission(
                self._client._resolved_credential(operation), operation, permissions
            )
            method, path, headers, body = wire.build_request(name, query)
            status, payload, response = self._client._dataset_call(
                method=method,
                path=path,
                headers=headers,
                owning_operation=operation,
                permissions=permissions,
                credential=credential,
                raw_text=True,
                emit_success=False,
                form_body=body,
                omit_credential=not wire.sends_credential(name),
                redirect_mode=True,
            )
            result = decode(status, payload, _media_type(response.headers))
        except SETTLEMENT_ERRORS as error:
            self._client._emit(operation, _failure_event(error))
            raise error
        self._client._emit(operation, "succeeded")
        return result

    def _write[Result](
        self,
        name: str,
        body: object,
        permissions: Permissions,
        mutation_policy: Policy,
        decode: Callable[[int, object, str], Result],
    ) -> Result:
        operation = wire.OPERATIONS[name]
        response: RuntimeResponse | None = None
        payload: object = None
        encoded: wire.OAuthForm | None = None
        result: object = None
        try:
            credential = _require_mutation_permission(
                self._client._resolved_credential(operation), operation, permissions
            )
            method, path, headers, encoded = _begin_write(self._client._origin, name, body, operation, mutation_policy)
            status, payload, response = self._client._dataset_call(
                method=method,
                path=path,
                headers=headers,
                **_write_arguments(name, operation, permissions, credential, mutation_policy, encoded),
            )
            decoded = _finish_write(body, status, payload, response, decode)
            result = decoded
            self._client._emit(operation, "succeeded")
            return decoded
        except SETTLEMENT_ERRORS as error:
            self._client._emit(operation, _failure_event(error))
            _settle_write_failure(error, name, mutation_policy, payload, result, response, encoded)
            raise
        finally:
            _discard_payload(payload)
            if encoded is not None:
                encoded.discard()

    def access_token(self, body: OAuthTokenRequest, permissions: Permissions) -> OAuthTokenResult:
        """Exchange one typed grant for a token without retaining its secrets."""
        return self._write(
            "access_token",
            body,
            permissions,
            None,
            lambda status, payload, _media: _token_result(
                "access_token",
                payload,
                _success_receipt(wire.OPERATIONS["access_token"], _target("access_token"), None, status),
            ),
        )

    def revoke_token(
        self, body: OAuthRevokeRequest, permissions: Permissions, mutation_policy: Policy = None
    ) -> OAuthTokenResult:
        """Revoke one typed token under an explicit confirmed mutation policy."""
        return self._write(
            "revoke_token",
            body,
            permissions,
            mutation_policy,
            lambda status, payload, _media: _revocation_result(
                payload,
                _success_receipt(wire.OPERATIONS["revoke_token"], _target("revoke_token"), mutation_policy, status),
            ),
        )

    def client_info(self, query: OAuthClientRequest, permissions: Permissions) -> OAuthConsentSummary:
        return self._read(
            "client_info",
            query,
            permissions,
            lambda status, payload, media_type: wire.parse_consent_summary(
                "client_info", _json_or_none(payload, "client_info", media_type), status, media_type
            ),
        )

    def authorize(self, query: OAuthClientRequest, permissions: Permissions) -> OAuthConsentSummary:
        """Read the consent page for one client, sending the query stock requires."""
        return self._read(
            "authorize",
            query,
            permissions,
            lambda status, payload, media_type: wire.parse_consent_summary(
                "authorize", _json_or_none(payload, "authorize", media_type), status, media_type
            ),
        )

    def authorize_post(
        self,
        body: OAuthAuthorizeDecision,
        permissions: Permissions,
        mutation_policy: Policy = None,
    ) -> OAuthConsentOutcome:
        """Submit one consent decision and report the status stock returned."""
        return self._write(
            "authorize_post",
            body,
            permissions,
            mutation_policy,
            lambda status, _payload, media_type: _consent_outcome(body.accept, status, media_type),
        )

    def oauth_error(self) -> OAuthErrorDocument:
        """Read the one public OAuth route without credential evidence."""
        operation = wire.OPERATIONS["oauth_error"]
        response: RuntimeResponse | None = None
        try:
            method, path, headers, _ = wire.build_request("oauth_error")
            status, _, response = self._client._dataset_call(
                method=method,
                path=path,
                headers=headers,
                owning_operation=operation,
                raw_text=True,
                emit_success=False,
                omit_credential=not wire.sends_credential("oauth_error"),
                accept_status=wire.is_error_page,
            )
            document = wire.parse_error_document("oauth_error", status, _media_type(response.headers))
        except SETTLEMENT_ERRORS as error:
            self._client._emit(operation, _failure_event(error))
            raise error
        self._client._emit(operation, "succeeded")
        return document


class AsyncAuthOAuthService:
    """Named asynchronous stock uData /oauth routes."""

    def __init__(self, client: AsyncUDataClient) -> None:
        self._client = client

    @property
    def error_type(self) -> type[NativeCatalogError]:
        return NativeCatalogError

    async def _read_async[Result](
        self,
        name: str,
        query: OAuthClientRequest,
        permissions: Permissions,
        decode: Callable[[int, object, str], Result],
    ) -> Result:
        operation = wire.OPERATIONS[name]
        response: RuntimeResponse | None = None
        try:
            credential = _require_mutation_permission(
                await self._client._resolved_credential_async(operation), operation, permissions
            )
            method, path, headers, body = wire.build_request(name, query)
            status, payload, response = await self._client._dataset_call_async(
                method=method,
                path=path,
                headers=headers,
                owning_operation=operation,
                permissions=permissions,
                credential=credential,
                raw_text=True,
                emit_success=False,
                form_body=body,
                omit_credential=not wire.sends_credential(name),
                redirect_mode=True,
            )
            result = decode(status, payload, _media_type(response.headers))
        except ASYNC_SETTLEMENT_ERRORS as error:
            self._client._emit(operation, _failure_event(error))
            raise error
        self._client._emit(operation, "succeeded")
        return result

    async def _write_async[Result](
        self,
        name: str,
        body: object,
        permissions: Permissions,
        mutation_policy: Policy,
        decode: Callable[[int, object, str], Result],
    ) -> Result:
        operation = wire.OPERATIONS[name]
        response: RuntimeResponse | None = None
        payload: object = None
        encoded: wire.OAuthForm | None = None
        result: object = None
        try:
            credential = _require_mutation_permission(
                await self._client._resolved_credential_async(operation), operation, permissions
            )
            method, path, headers, encoded = _begin_write(self._client._origin, name, body, operation, mutation_policy)
            status, payload, response = await self._client._dataset_call_async(
                method=method,
                path=path,
                headers=headers,
                **_write_arguments(name, operation, permissions, credential, mutation_policy, encoded),
            )
            decoded = _finish_write(body, status, payload, response, decode)
            result = decoded
            self._client._emit(operation, "succeeded")
            return decoded
        except ASYNC_SETTLEMENT_ERRORS as error:
            self._client._emit(operation, _failure_event(error))
            _settle_write_failure(error, name, mutation_policy, payload, result, response, encoded)
            raise
        finally:
            _discard_payload(payload)
            if encoded is not None:
                encoded.discard()

    async def access_token(self, body: OAuthTokenRequest, permissions: Permissions) -> OAuthTokenResult:
        """Exchange one typed grant for a token without retaining its secrets."""
        return await self._write_async(
            "access_token",
            body,
            permissions,
            None,
            lambda status, payload, _media: _token_result(
                "access_token",
                payload,
                _success_receipt(wire.OPERATIONS["access_token"], _target("access_token"), None, status),
            ),
        )

    async def revoke_token(
        self, body: OAuthRevokeRequest, permissions: Permissions, mutation_policy: Policy = None
    ) -> OAuthTokenResult:
        """Revoke one typed token under an explicit confirmed mutation policy."""
        return await self._write_async(
            "revoke_token",
            body,
            permissions,
            mutation_policy,
            lambda status, payload, _media: _revocation_result(
                payload,
                _success_receipt(wire.OPERATIONS["revoke_token"], _target("revoke_token"), mutation_policy, status),
            ),
        )

    async def client_info(self, query: OAuthClientRequest, permissions: Permissions) -> OAuthConsentSummary:
        return await self._read_async(
            "client_info",
            query,
            permissions,
            lambda status, payload, media_type: wire.parse_consent_summary(
                "client_info", _json_or_none(payload, "client_info", media_type), status, media_type
            ),
        )

    async def authorize(self, query: OAuthClientRequest, permissions: Permissions) -> OAuthConsentSummary:
        """Read the consent page for one client, sending the query stock requires."""
        return await self._read_async(
            "authorize",
            query,
            permissions,
            lambda status, payload, media_type: wire.parse_consent_summary(
                "authorize", _json_or_none(payload, "authorize", media_type), status, media_type
            ),
        )

    async def authorize_post(
        self,
        body: OAuthAuthorizeDecision,
        permissions: Permissions,
        mutation_policy: Policy = None,
    ) -> OAuthConsentOutcome:
        """Submit one consent decision and report the status stock returned."""
        return await self._write_async(
            "authorize_post",
            body,
            permissions,
            mutation_policy,
            lambda status, _payload, media_type: _consent_outcome(body.accept, status, media_type),
        )

    async def oauth_error(self) -> OAuthErrorDocument:
        """Read the one public OAuth route without credential evidence."""
        operation = wire.OPERATIONS["oauth_error"]
        response: RuntimeResponse | None = None
        try:
            method, path, headers, _ = wire.build_request("oauth_error")
            status, _, response = await self._client._dataset_call_async(
                method=method,
                path=path,
                headers=headers,
                owning_operation=operation,
                raw_text=True,
                emit_success=False,
                omit_credential=not wire.sends_credential("oauth_error"),
                accept_status=wire.is_error_page,
            )
            document = wire.parse_error_document("oauth_error", status, _media_type(response.headers))
        except ASYNC_SETTLEMENT_ERRORS as error:
            self._client._emit(operation, _failure_event(error))
            raise error
        self._client._emit(operation, "succeeded")
        return document
