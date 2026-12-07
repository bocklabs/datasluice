from __future__ import annotations

import asyncio
import hashlib
import io
import json
import os
import sys
import traceback
from contextlib import ExitStack, redirect_stdout
from dataclasses import replace
from types import FunctionType, ModuleType
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import patch

import httpx
import pytest

from datasluice.connectors.catalog.udata import clients as udata_clients
from datasluice.connectors.catalog.udata.clients import (
    AsyncUDataClient,
    SyncUDataClient,
    create_async_client,
    create_sync_client,
    declared_udata_profile,
)
from datasluice.connectors.catalog.udata.models.root_profile import (
    SiteCatalogQuery,
    SiteDataserviceCsvQuery,
    SiteDatasetCatalogQuery,
    SiteDatasetCsvQuery,
    SiteDocument,
    SiteMutationResult,
    SiteOrganizationCsvQuery,
    SitePatchInput,
    SiteProfile,
    SiteReuseCsvQuery,
)
from datasluice.connectors.catalog.udata.probes import SiteVersionGate, UDataVersionError
from datasluice.connectors.catalog.udata.settings import UDataClientSettings
from datasluice.connectors.catalog.udata.wire import root_profile as wire
from datasluice.domain.catalog.auth import EffectivePermissions, UDataCredential
from datasluice.domain.catalog.ids import CatalogPlatform
from datasluice.domain.catalog.models import NativeRecord
from datasluice.domain.catalog.receipts import MutationReceipt
from datasluice.domain.catalog.safety import ConcurrencyPolicy, ConfirmationPolicy, MutationPolicy
from datasluice.errors.catalog import (
    BudgetExhaustedError,
    CatalogUnavailableError,
    CatalogValidationError,
    ForbiddenError,
    NativeCatalogError,
)
from datasluice.exceptions import DataSluiceError
from datasluice.runtime.events import EventEmitter, EventEnvelope
from datasluice.runtime.transport.base import (
    AsyncRuntimeStreamResponse,
    RuntimeRequest,
    RuntimeResponse,
    RuntimeStreamResponse,
    TransportError,
)
from tests.helpers import udata_controlled as udata_evidence
from tests.helpers.udata_controlled import _create_controlled_sync_client
from tests.helpers.udata_test_support import swagger_response

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Generator, Mapping
    from pathlib import Path

_ORIGIN = "http://127.0.0.1:5640"
_SITE_URL = f"{_ORIGIN}/api/1/site/"
_CREDENTIAL = UDataCredential(api_key="site-key")
_PERMISSIONS = EffectivePermissions.for_credential(
    _CREDENTIAL, platform=CatalogPlatform.UDATA, roles=frozenset({"admin"})
)
_CONTROLLED_UDATA_TEST_LAYERS = ["sha256:" + "1" * 64, "sha256:" + "2" * 64]
_TEST_CONTROLLED_IMAGE_SPECS = (
    (
        "udata",
        "udata-evidence-udata",
        "sha256:" + hashlib.sha256("".join(_CONTROLLED_UDATA_TEST_LAYERS).encode()).hexdigest(),
        None,
    ),
    (
        "mongo",
        "mongo@sha256:d3d7c7fbbbb18f61baac3f8d13f0834c28a0e000cae444691def321d568abe47",
        "sha256:d3d7c7fbbbb18f61baac3f8d13f0834c28a0e000cae444691def321d568abe47",
        "mongo@sha256:d3d7c7fbbbb18f61baac3f8d13f0834c28a0e000cae444691def321d568abe47",
    ),
    (
        "redis",
        "redis@sha256:28bd5e15c3674c48a472a3dd475ba446d0a3cd876e7addb988b5840a286b2256",
        "sha256:28bd5e15c3674c48a472a3dd475ba446d0a3cd876e7addb988b5840a286b2256",
        "redis@sha256:28bd5e15c3674c48a472a3dd475ba446d0a3cd876e7addb988b5840a286b2256",
    ),
    (
        "search",
        "docker.elastic.co/elasticsearch/elasticsearch@sha256:5496dd095a610571a02c362cd5f60ddd29a2cac5225d52f953241a5189871356",
        "sha256:5496dd095a610571a02c362cd5f60ddd29a2cac5225d52f953241a5189871356",
        "docker.elastic.co/elasticsearch/elasticsearch@sha256:5496dd095a610571a02c362cd5f60ddd29a2cac5225d52f953241a5189871356",
    ),
    (
        "storage",
        "quay.io/minio/aistor/minio@sha256:a94e1fe399bd050fe6d6148839597a4995350c0e62c9e83f0cec8b5630ed0a1e",
        "sha256:a94e1fe399bd050fe6d6148839597a4995350c0e62c9e83f0cec8b5630ed0a1e",
        "quay.io/minio/aistor/minio@sha256:a94e1fe399bd050fe6d6148839597a4995350c0e62c9e83f0cec8b5630ed0a1e",
    ),
    (
        "mailpit",
        "axllent/mailpit@sha256:fa9d90f91a042f92cc28cf6dc4c75c6d57ac693b2737cdd30a6bfd9879838bbf",
        "sha256:fa9d90f91a042f92cc28cf6dc4c75c6d57ac693b2737cdd30a6bfd9879838bbf",
        "axllent/mailpit@sha256:fa9d90f91a042f92cc28cf6dc4c75c6d57ac693b2737cdd30a6bfd9879838bbf",
    ),
)
_TEST_CONTROLLED_SERVICE_NAMES = tuple(spec[0] for spec in _TEST_CONTROLLED_IMAGE_SPECS)
_CONTROLLED_DOCKER_ENDPOINT = "unix:///run/docker.sock"
_CONTROLLED_PROGRAM_SITE_URL = "http://127.0.0.1:7000/api/1/site/"
_CONTROLLED_PROGRAM_TIMEOUT_SECONDS = 10


def test_gate_does_not_chain_untrusted_transport_errors() -> None:
    class Transport:
        def send(self, request: RuntimeRequest) -> RuntimeResponse:
            raise TransportError("Connection refused by an injected transport at fixture-origin")

        def close(self) -> None:
            return None

    gate = SiteVersionGate(origin=_ORIGIN, transport=Transport(), ttl_seconds=60)
    with pytest.raises(CatalogUnavailableError) as raised:
        gate.require_current(None)
    cause = raised.value.__cause__
    assert cause is not None
    assert cause.__cause__ is None
    assert cause.__context__ is None
    assert raised.value.__context__ is None
    assert "fixture-origin" not in "".join(traceback.format_exception(raised.value))


def test_site_probe_preserves_budget_failure_without_transport_details() -> None:
    class Transport:
        def send(self, request: RuntimeRequest) -> RuntimeResponse:
            raise BudgetExhaustedError(
                "Untrusted error from fixture-origin",
                operation="fixture-probe",
                platform="udata",
                elapsed_seconds=2.0,
                budget_seconds=1.0,
                safe_action="Retry fixture-origin",
            ) from TransportError("Connection refused by fixture-origin")

        def close(self) -> None:
            return None

    gate = SiteVersionGate(origin=_ORIGIN, transport=Transport(), ttl_seconds=60)
    with pytest.raises(BudgetExhaustedError) as raised:
        gate.require_current(None)
    assert raised.value.elapsed_seconds == 2.0
    assert raised.value.budget_seconds == 1.0
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert "fixture-origin" not in "".join(traceback.format_exception(raised.value))


def _controlled_evidence(site_id: str = "site", *, nonce: str = "unit-test-stack") -> Any:
    image_specs: dict[str, tuple[str, str, str | None]] = {
        service: (config_image, image_id, repository_digest)
        for service, config_image, image_id, repository_digest in _TEST_CONTROLLED_IMAGE_SPECS
    }
    image_identities = []
    for service in _TEST_CONTROLLED_SERVICE_NAMES:
        config_image, image_id, repository_digest = image_specs[service]
        image_identities.append(f"{service}|{config_image}|{image_id}|{repository_digest}")
    return udata_clients._ControlledStackEvidence(
        nonce_sha256=hashlib.sha256(nonce.encode()).hexdigest(),
        site_id=site_id,
        docker_endpoint_sha256=hashlib.sha256(_CONTROLLED_DOCKER_ENDPOINT.encode()).hexdigest(),
        image_digests=tuple(image_identities),
    )


def _controlled_compose_files(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    compose_file = tmp_path / "compose.yaml"
    env_file = tmp_path / ".env"
    compose_file.write_text("compose", encoding="utf-8")
    env_file.write_text("env", encoding="utf-8")
    monkeypatch.setattr(udata_evidence, "_CONTROLLED_COMPOSE_FILE", compose_file)
    monkeypatch.setattr(udata_evidence, "_CONTROLLED_ENV_FILE", env_file)


def test_controlled_command_reaps_a_process_after_pipe_eof(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _controlled_compose_files(monkeypatch, tmp_path)
    reads = iter((b"ok", b""))
    waits = iter(((0, 0), (7, 0)))

    monkeypatch.setattr(udata_evidence.os, "pipe", lambda: (10, 11))
    monkeypatch.setattr(udata_evidence.os, "posix_spawnp", lambda *args, **kwargs: 7)
    monkeypatch.setattr(udata_evidence.os, "close", lambda _: None)
    monkeypatch.setattr(udata_evidence.os, "read", lambda *_: next(reads))
    monkeypatch.setattr(udata_evidence.os, "waitpid", lambda *_: next(waits))
    monkeypatch.setattr(udata_evidence.os, "waitstatus_to_exitcode", lambda _: 0)
    monkeypatch.setattr(
        udata_evidence.select, "select", lambda readers, *_: ([10], [], []) if readers else ([], [], [])
    )

    assert udata_evidence._compose_read("ps") == "ok"


def test_controlled_command_decode_failure_is_redacted(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _controlled_compose_files(monkeypatch, tmp_path)
    reads = iter((b"\xff", b""))

    monkeypatch.setattr(udata_evidence.os, "pipe", lambda: (10, 11))
    monkeypatch.setattr(udata_evidence.os, "posix_spawnp", lambda *args, **kwargs: 7)
    monkeypatch.setattr(udata_evidence.os, "close", lambda _: None)
    monkeypatch.setattr(udata_evidence.os, "read", lambda *_: next(reads))
    monkeypatch.setattr(udata_evidence.os, "waitpid", lambda *_: (7, 0))
    monkeypatch.setattr(udata_evidence.os, "waitstatus_to_exitcode", lambda _: 0)
    monkeypatch.setattr(
        udata_evidence.select, "select", lambda readers, *_: ([10], [], []) if readers else ([], [], [])
    )

    with pytest.raises(CatalogValidationError) as excinfo:
        udata_evidence._compose_read("ps")

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__context__ is None


def test_controlled_command_timeout_terminates_the_child(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _controlled_compose_files(monkeypatch, tmp_path)
    times = iter((0.0, 16.0, 16.0))
    killed: list[int] = []

    monkeypatch.setattr(udata_evidence.os, "pipe", lambda: (10, 11))
    monkeypatch.setattr(udata_evidence.os, "posix_spawnp", lambda *args, **kwargs: 7)
    monkeypatch.setattr(udata_evidence.os, "close", lambda _: None)
    monkeypatch.setattr(udata_evidence.os, "kill", lambda pid, _: killed.append(pid))
    monkeypatch.setattr(udata_evidence.os, "waitpid", lambda *_: (7, 0))
    monkeypatch.setattr(udata_evidence, "monotonic", lambda: next(times))

    with pytest.raises(CatalogValidationError):
        udata_evidence._compose_read("ps")

    assert killed == [7]


def test_controlled_sync_reap_uses_a_separate_bounded_cleanup_window() -> None:
    waits = iter(((0, 0), (7, 0)))
    killed: list[int] = []
    runtime = replace(
        udata_evidence._current_controlled_sync_runtime(),
        kill=lambda pid, _: killed.append(pid),
        waitpid=lambda *_: next(waits),
        monotonic=lambda: 0.0,
        select=lambda *_: ([], [], []),
    )

    udata_evidence._terminate_controlled_process_sync(7, runtime)

    assert killed == [7]


def test_controlled_async_reap_uses_a_bounded_cleanup_timeout() -> None:
    class PendingProcess:
        returncode: int | None = None

        def __init__(self) -> None:
            self.killed = False

        def kill(self) -> None:
            self.killed = True

        def wait(self) -> object:
            return object()

    process = PendingProcess()
    observed_timeouts: list[float] = []

    async def bounded_wait(_awaitable: object, timeout: float) -> object:
        observed_timeouts.append(timeout)
        raise TimeoutError

    async def run() -> None:
        await udata_evidence._terminate_controlled_process(
            cast("Any", process), wait_for=bounded_wait, clock=lambda: 0.0
        )

    asyncio.run(run())

    assert process.killed is True
    assert observed_timeouts == [1.0]


def test_controlled_command_output_limit_terminates_the_child(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _controlled_compose_files(monkeypatch, tmp_path)
    killed: list[int] = []

    monkeypatch.setattr(udata_evidence, "_CONTROLLED_COMMAND_MAX_OUTPUT_BYTES", 1)
    monkeypatch.setattr(udata_evidence.os, "pipe", lambda: (10, 11))
    monkeypatch.setattr(udata_evidence.os, "posix_spawnp", lambda *args, **kwargs: 7)
    monkeypatch.setattr(udata_evidence.os, "close", lambda _: None)
    monkeypatch.setattr(udata_evidence.os, "read", lambda *_: b"too much")
    monkeypatch.setattr(udata_evidence.os, "kill", lambda pid, _: killed.append(pid))
    monkeypatch.setattr(udata_evidence.os, "waitpid", lambda *_: (7, 0))
    monkeypatch.setattr(udata_evidence.select, "select", lambda readers, *_: ([10], [], []))

    with pytest.raises(CatalogValidationError):
        udata_evidence._compose_read("ps")

    assert killed == [7]


def test_controlled_command_nonzero_exit_is_sanitized(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _controlled_compose_files(monkeypatch, tmp_path)
    reads = iter((b"ok", b""))

    monkeypatch.setattr(udata_evidence.os, "pipe", lambda: (10, 11))
    monkeypatch.setattr(udata_evidence.os, "posix_spawnp", lambda *args, **kwargs: 7)
    monkeypatch.setattr(udata_evidence.os, "close", lambda _: None)
    monkeypatch.setattr(udata_evidence.os, "read", lambda *_: next(reads))
    monkeypatch.setattr(udata_evidence.os, "waitpid", lambda *_: (7, 0))
    monkeypatch.setattr(udata_evidence.os, "waitstatus_to_exitcode", lambda _: 1)
    monkeypatch.setattr(
        udata_evidence.select, "select", lambda readers, *_: ([10], [], []) if readers else ([], [], [])
    )

    with pytest.raises(CatalogValidationError) as excinfo:
        udata_evidence._compose_read("ps")

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__context__ is None


def test_controlled_command_closes_output_pipe_when_input_setup_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _controlled_compose_files(monkeypatch, tmp_path)
    closed: list[int] = []
    calls = 0

    def pipe() -> tuple[int, int]:
        nonlocal calls
        calls += 1
        if calls == 1:
            return 10, 11
        raise OSError("input pipe")

    monkeypatch.setattr(udata_evidence.os, "pipe", pipe)
    monkeypatch.setattr(udata_evidence.os, "close", closed.append)

    with pytest.raises(CatalogValidationError):
        udata_evidence._controlled_command(
            ("ps",),
            input_data=b"input",
            timeout_message="timeout",
            output_message="output",
            failure_message="failure",
        )

    assert closed == [10, 11]


def test_controlled_command_cleanup_failure_does_not_replace_primary_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _controlled_compose_files(monkeypatch, tmp_path)
    monkeypatch.setattr(udata_evidence.os, "pipe", lambda: (10, 11))

    def spawn_failure(*_: object, **__: object) -> int:
        raise OSError("spawn")

    monkeypatch.setattr(udata_evidence.os, "posix_spawnp", spawn_failure)

    def close(fd: int) -> None:
        if fd == 10:
            raise RuntimeError("cleanup")

    monkeypatch.setattr(udata_evidence.os, "close", close)

    with pytest.raises(CatalogValidationError, match="failure") as excinfo:
        udata_evidence._controlled_command(
            ("ps",),
            timeout_message="timeout",
            output_message="output",
            failure_message="failure",
        )

    assert str(excinfo.value) == "failure"
    assert isinstance(excinfo.value.__cause__, RuntimeError)
    assert str(excinfo.value.__cause__) == "cleanup"


@pytest.mark.parametrize(
    ("mismatch", "message"),
    (
        ("config", "dependency image is not approved"),
        ("image", "image ID is not approved"),
        ("repository", "repository digest is not approved"),
    ),
)
def test_controlled_dependency_image_identity_rejects_unapproved_identity(mismatch: str, message: str) -> None:
    container_id = "a" * 64
    approved_config_image = "mongo@sha256:" + "c" * 64
    approved_image_id = "sha256:" + "c" * 64
    approved_repository_digest = "mongo@sha256:" + "c" * 64
    observed_config_image = approved_config_image
    observed_image_id = approved_image_id
    observed_repository_digest = approved_repository_digest
    if mismatch == "config":
        observed_config_image = "mongo@sha256:" + "d" * 64
    elif mismatch == "image":
        observed_image_id = "sha256:" + "d" * 64
    else:
        observed_repository_digest = "mongo@sha256:" + "d" * 64

    def read(*args: str, **_: object) -> str:
        if args[:2] == ("ps", "-q"):
            return container_id
        if args[:2] == ("inspect", "--format"):
            return (
                json.dumps(container_id) + " " + json.dumps(observed_image_id) + " " + json.dumps(observed_config_image)
            )
        if args[:3] == ("image", "inspect", "--format"):
            return json.dumps(observed_image_id) + " " + json.dumps([observed_repository_digest])
        raise AssertionError(f"unexpected image identity command {args}")

    with pytest.raises(CatalogValidationError, match=message):
        udata_evidence._controlled_service_image_identity(
            read,
            "mongo",
            "unix:///tmp/docker.sock",
            (approved_config_image, approved_image_id, approved_repository_digest),
            "udata-evidence-udata",
            ("udata-evidence-udata", "sha256:" + "d" * 64, "udata-evidence-udata@sha256:" + "d" * 64),
            udata_clients._controlled_error,
        )


@pytest.mark.parametrize(
    ("mismatch", "message"),
    (
        ("config", "not the approved build"),
        ("spec", "not the approved build"),
        ("layers", "not the approved build"),
    ),
)
def test_controlled_service_image_identity_rejects_unapproved_service_identity(mismatch: str, message: str) -> None:
    container_id = "a" * 64
    repository = "udata-evidence-udata"
    image_id = "sha256:" + "c" * 64
    observed_config_image = repository
    layers = ["sha256:" + "1" * 64, "sha256:" + "2" * 64]
    layers_digest = "sha256:" + hashlib.sha256("".join(layers).encode()).hexdigest()
    observed_layers = layers
    approved_spec = (repository, layers_digest, repository)
    if mismatch == "config":
        observed_config_image = "udata-evidence-other"
    elif mismatch == "spec":
        approved_spec = (repository, "sha256:" + "d" * 64, repository)
    else:
        observed_layers = ["sha256:" + "3" * 64]

    def read(*args: str, **_: object) -> str:
        if args[:2] == ("ps", "-q"):
            return container_id
        if args[:2] == ("inspect", "--format"):
            return json.dumps(container_id) + " " + json.dumps(image_id) + " " + json.dumps(observed_config_image)
        if args[:3] == ("image", "inspect", "--format"):
            return json.dumps(image_id) + " " + json.dumps(observed_layers)
        raise AssertionError(f"unexpected image identity command {args}")

    with pytest.raises(CatalogValidationError, match=message):
        udata_evidence._controlled_service_image_identity(
            read,
            "udata",
            "unix:///tmp/docker.sock",
            approved_spec,
            repository,
            approved_spec,
            udata_clients._controlled_error,
        )


def test_controlled_service_image_identity_accepts_a_rebuilt_manifest_with_the_pinned_layers() -> None:
    container_id = "a" * 64
    repository = "udata-evidence-udata"
    image_id = "sha256:" + "e" * 64
    layers = ["sha256:" + "1" * 64, "sha256:" + "2" * 64]
    layers_digest = "sha256:" + hashlib.sha256("".join(layers).encode()).hexdigest()
    spec = (repository, layers_digest, repository)

    def read(*args: str, **_: object) -> str:
        if args[:2] == ("ps", "-q"):
            return container_id
        if args[:2] == ("inspect", "--format"):
            return json.dumps(container_id) + " " + json.dumps(image_id) + " " + json.dumps(repository)
        if args[:3] == ("image", "inspect", "--format"):
            return json.dumps(image_id) + " " + json.dumps(layers)
        raise AssertionError(f"unexpected image identity command {args}")

    _container_id, identity = udata_evidence._controlled_service_image_identity(
        read,
        "udata",
        "unix:///tmp/docker.sock",
        spec,
        repository,
        spec,
        udata_clients._controlled_error,
    )

    assert identity == f"udata|{repository}|{layers_digest}|None"


@pytest.mark.parametrize("observed", ("17.7.0", "17.6.1", "", "17.6.0.dev0"))
def test_controlled_stack_rejects_a_service_that_is_not_the_pinned_version(observed: str) -> None:
    with pytest.raises(CatalogValidationError, match="not the approved build"):
        udata_evidence._require_controlled_version(observed, "17.6.0", udata_clients._controlled_error)


@pytest.mark.parametrize("udata_version", ("17.7.0", "17.6.1", ""))
def test_controlled_client_rejects_a_stack_running_an_unapproved_udata_version(udata_version: str) -> None:
    transport = RouterTransport(
        {("GET", _SITE_URL): _json_response(200, _site_body(), {"Content-Type": "application/json"})}
    )
    with ExitStack() as stack:
        _controlled_stack_fixture(stack, transport, udata_version=udata_version)
        with pytest.raises(CatalogValidationError, match="not the approved build"):
            udata_evidence._ControlledSyncTransport()


def test_controlled_client_accepts_a_stack_running_the_pinned_udata_version() -> None:
    transport = RouterTransport(
        {("GET", _SITE_URL): _json_response(200, _site_body(), {"Content-Type": "application/json"})}
    )
    with ExitStack() as stack:
        _controlled_stack_fixture(stack, transport)
        controlled_transport = udata_evidence._ControlledSyncTransport()
        response = controlled_transport.send(RuntimeRequest(method="GET", url=_SITE_URL, headers={}))

    assert response.status_code == 200


def test_controlled_service_image_identity_skips_the_repo_digest_for_a_locally_built_image() -> None:
    """An approved layer list does not require publication to a registry."""
    container_id = "a" * 64
    repository = "udata-evidence-udata"
    image_id = "sha256:" + "f" * 64
    layers = ["sha256:" + "1" * 64, "sha256:" + "2" * 64]
    layers_digest = "sha256:" + hashlib.sha256("".join(layers).encode()).hexdigest()
    spec = (repository, layers_digest, repository)

    def read(*args: str, **_: object) -> str:
        if args[:2] == ("ps", "-q"):
            return container_id
        if args[:2] == ("inspect", "--format"):
            return json.dumps(container_id) + " " + json.dumps(image_id) + " " + json.dumps(repository)
        if args[:3] == ("image", "inspect", "--format"):
            return json.dumps(image_id) + " " + json.dumps(layers)
        raise AssertionError(f"unexpected image identity command {args}")

    _container_id, identity = udata_evidence._controlled_service_image_identity(
        read,
        "udata",
        "unix:///tmp/docker.sock",
        spec,
        repository,
        spec,
        udata_clients._controlled_error,
    )

    assert identity == f"udata|{repository}|{layers_digest}|None"


def test_controlled_command_rejects_docker_environment_overrides(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _controlled_compose_files(monkeypatch, tmp_path)
    monkeypatch.setenv("DOCKER_CONTEXT", "remote")

    with pytest.raises(CatalogValidationError, match="environment overrides"):
        udata_evidence._compose_read("ps")


def test_bound_controlled_command_spec_ignores_mutable_module_configuration(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _controlled_compose_files(monkeypatch, tmp_path)
    monkeypatch.delenv("DOCKER_HOST", raising=False)
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)
    docker_stub = tmp_path / "docker"
    docker_stub.write_text("", encoding="utf-8")
    docker_stub.chmod(0o755)
    monkeypatch.setattr(udata_evidence, "_CONTROLLED_DOCKER_EXECUTABLES", (docker_stub,))
    bound_spec = udata_evidence._make_bound_controlled_command_spec()
    original = bound_spec(("ps",))

    monkeypatch.setattr(udata_evidence, "_CONTROLLED_COMPOSE_FILE", tmp_path / "other-compose.yaml")
    monkeypatch.setattr(udata_evidence, "_CONTROLLED_ENV_FILE", tmp_path / "other.env")
    monkeypatch.setattr(udata_evidence, "_CONTROLLED_DOCKER_EXECUTABLES", ())

    assert bound_spec(("ps",)) == original


def test_controlled_peer_decode_failure_is_redacted() -> None:
    response = RuntimeResponse(status_code=200, headers={"Content-Type": "application/json"}, body=b"not-json")

    with pytest.raises(CatalogValidationError) as excinfo:
        udata_evidence._controlled_peer_evidence(response)

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__context__ is None


def test_root_document_decode_failure_is_redacted() -> None:
    with pytest.raises(NativeCatalogError) as excinfo:
        wire.parse_document(
            b"\xffpayload",
            endpoint=_SITE_URL,
            expected_media_type="text/csv",
            response_media_type="text/csv",
        )

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__context__ is None


def test_stream_document_decode_failure_is_redacted() -> None:
    response = RuntimeStreamResponse(
        status_code=200,
        headers={"Content-Type": "text/csv"},
        chunks=iter((b"\xff",)),
        close_callback=lambda: None,
    )

    with pytest.raises(NativeCatalogError) as excinfo:
        wire.digest_stream_document(
            response,
            endpoint=_SITE_URL,
            expected_media_type="text/csv",
            max_bytes=8,
        )

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__context__ is None


def test_async_stream_document_decode_failure_is_redacted() -> None:
    async def chunks() -> AsyncIterator[bytes]:
        yield b"\xff"

    response = AsyncRuntimeStreamResponse(
        status_code=200,
        headers={"Content-Type": "text/csv"},
        chunks=chunks(),
        close_callback=lambda: None,
    )

    async def run() -> None:
        with pytest.raises(NativeCatalogError) as excinfo:
            await wire.digest_stream_document_async(
                response,
                endpoint=_SITE_URL,
                expected_media_type="text/csv",
                max_bytes=8,
            )
        assert excinfo.value.__cause__ is None
        assert excinfo.value.__context__ is None

    asyncio.run(run())


def test_stream_document_cleanup_failure_preserves_primary_error() -> None:
    def chunks() -> Generator[bytes]:
        yield b"valid\n"
        raise ValueError("primary")

    def close() -> None:
        raise RuntimeError("cleanup")

    response = RuntimeStreamResponse(
        status_code=200,
        headers={"Content-Type": "text/csv"},
        chunks=chunks(),
        close_callback=close,
    )

    with pytest.raises(ValueError, match="primary") as excinfo:
        wire.digest_stream_document(
            response,
            endpoint=_SITE_URL,
            expected_media_type="text/csv",
            max_bytes=8,
        )

    assert isinstance(excinfo.value.__cause__, RuntimeError)
    assert str(excinfo.value.__cause__) == "cleanup"


def test_stream_document_interrupt_closes_and_settles_failure() -> None:
    closed: list[bool] = []
    failures: list[BaseException] = []

    def interrupt(_: bytes) -> None:
        raise KeyboardInterrupt

    response = RuntimeStreamResponse(
        status_code=200,
        headers={"Content-Type": "text/csv"},
        chunks=iter((b"valid\n",)),
        close_callback=lambda: closed.append(True),
        failure_callback=failures.append,
    )

    with pytest.raises(KeyboardInterrupt) as excinfo:
        wire.digest_stream_document(
            response,
            endpoint=_SITE_URL,
            expected_media_type="text/csv",
            max_bytes=8,
            sink=interrupt,
        )

    assert closed == [True]
    assert failures == [excinfo.value]


def test_async_stream_document_interrupt_closes_and_settles_failure() -> None:
    closed: list[bool] = []
    failures: list[BaseException] = []

    async def interrupt(_: bytes) -> None:
        raise KeyboardInterrupt

    async def chunks() -> AsyncIterator[bytes]:
        yield b"valid\n"

    async def close() -> None:
        closed.append(True)

    async def fail(error: BaseException) -> None:
        failures.append(error)

    response = AsyncRuntimeStreamResponse(
        status_code=200,
        headers={"Content-Type": "text/csv"},
        chunks=chunks(),
        close_callback=close,
        failure_callback=fail,
    )

    async def run() -> None:
        with pytest.raises(KeyboardInterrupt) as excinfo:
            await wire.digest_stream_document_async(
                response,
                endpoint=_SITE_URL,
                expected_media_type="text/csv",
                max_bytes=8,
                sink=interrupt,
            )
        assert closed == [True]
        assert failures == [excinfo.value]

    asyncio.run(run())


def test_async_stream_document_cleanup_failure_preserves_primary_error() -> None:
    async def chunks() -> AsyncIterator[bytes]:
        yield b"valid\n"
        raise ValueError("primary")

    async def close() -> None:
        raise RuntimeError("cleanup")

    response = AsyncRuntimeStreamResponse(
        status_code=200,
        headers={"Content-Type": "text/csv"},
        chunks=chunks(),
        close_callback=close,
    )

    async def run() -> None:
        with pytest.raises(ValueError, match="primary") as excinfo:
            await wire.digest_stream_document_async(
                response,
                endpoint=_SITE_URL,
                expected_media_type="text/csv",
                max_bytes=8,
            )

        assert isinstance(excinfo.value.__cause__, RuntimeError)
        assert str(excinfo.value.__cause__) == "cleanup"

    asyncio.run(run())


def test_sync_root_json_decode_failure_does_not_retain_response_body() -> None:
    transport, client = _sync_client(
        _routes(("GET", _SITE_URL, _json_response(200, _site_body(), {"Content-Type": "application/json"})))
    )
    with client:
        client.site_version()
        transport.routes[("GET", _SITE_URL)] = RuntimeResponse(200, {"Content-Type": "application/json"}, b"not-json")
        with pytest.raises(NativeCatalogError) as excinfo:
            client.root_profile.get()

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__context__ is None
    assert len(transport.requests) == 2


def test_async_root_json_decode_failure_does_not_retain_response_body() -> None:
    transport, client = _async_client(
        _routes(("GET", _SITE_URL, _json_response(200, _site_body(), {"Content-Type": "application/json"})))
    )

    async def run() -> None:
        async with client:
            await client.site_version()
            transport.routes[("GET", _SITE_URL)] = RuntimeResponse(
                200, {"Content-Type": "application/json"}, b"not-json"
            )
            with pytest.raises(NativeCatalogError) as excinfo:
                await client.root_profile.get()
        assert excinfo.value.__cause__ is None
        assert excinfo.value.__context__ is None

    asyncio.run(run())
    assert len(transport.requests) == 2


def test_sync_site_probe_decode_failure_does_not_retain_response_body() -> None:
    transport, client = _sync_client(
        _routes(("GET", _SITE_URL, RuntimeResponse(200, {"Content-Type": "application/json"}, b"not-json")))
    )
    with client, pytest.raises(UDataVersionError) as excinfo:
        client.site_version()

    assert excinfo.value.__cause__ is None
    assert excinfo.value.__context__ is None
    assert len(transport.requests) == 1


def test_async_site_probe_decode_failure_does_not_retain_response_body() -> None:
    transport, client = _async_client(
        _routes(("GET", _SITE_URL, RuntimeResponse(200, {"Content-Type": "application/json"}, b"not-json")))
    )

    async def run() -> None:
        async with client:
            with pytest.raises(UDataVersionError) as excinfo:
                await client.site_version()
        assert excinfo.value.__cause__ is None
        assert excinfo.value.__context__ is None

    asyncio.run(run())
    assert len(transport.requests) == 1


def _site_body(*, title: str = "uData") -> dict[str, object]:
    return {
        "id": "site",
        "title": title,
        "keywords": ["open", "data"],
        "feed_size": 20,
        "configs": {"default_language": "en"},
        "themes": {"name": "default"},
        "settings": {"home_datasets": [], "home_reuses": []},
        "datasets_blocs": [],
        "reuses_blocs": [],
        "dataservices_blocs": [],
        "metrics": {"datasets": 1},
        "version": "17.6.0",
        "portal_extension": {"enabled": True},
    }


def _json_response(status: int, payload: object, headers: Mapping[str, str] | None = None) -> RuntimeResponse:
    body = b"" if payload is None else payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    return RuntimeResponse(status_code=status, headers=dict(headers or {}), body=body)


class RouterTransport:
    """A deterministic transport that records every wire request."""

    def __init__(self, routes: Mapping[tuple[str, str], RuntimeResponse]) -> None:
        self.routes = dict(routes)
        self.requests: list[RuntimeRequest] = []
        self.close_count = 0
        self._suppress_next = False

    def send(self, request: RuntimeRequest) -> RuntimeResponse:
        if response := swagger_response(request, self.routes):
            return response
        suppress = self._suppress_next
        self._suppress_next = False
        if not suppress:
            self.requests.append(request)
        try:
            return self.routes[(request.method, request.url)]
        except KeyError as error:
            raise AssertionError(f"unexpected request {(request.method, request.url)}") from error

    def send_stream(self, request: RuntimeRequest) -> RuntimeStreamResponse:
        response = self.send(request)
        return RuntimeStreamResponse(
            response.status_code,
            response.headers,
            iter((response.body,)),
            lambda: None,
            response.retry_after,
        )

    def close(self) -> None:
        self.close_count += 1


class AsyncRouterTransport:
    """An asynchronous deterministic transport with the same request map."""

    def __init__(self, routes: Mapping[tuple[str, str], RuntimeResponse]) -> None:
        self.routes = dict(routes)
        self.requests: list[RuntimeRequest] = []
        self.close_count = 0
        self._suppress_next = False

    async def send(self, request: RuntimeRequest) -> RuntimeResponse:
        if response := swagger_response(request, self.routes):
            return response
        suppress = self._suppress_next
        self._suppress_next = False
        if not suppress:
            self.requests.append(request)
        try:
            return self.routes[(request.method, request.url)]
        except KeyError as error:
            raise AssertionError(f"unexpected request {(request.method, request.url)}") from error

    async def send_stream(self, request: RuntimeRequest) -> AsyncRuntimeStreamResponse:
        response = await self.send(request)

        async def chunks() -> AsyncIterator[bytes]:
            yield response.body

        return AsyncRuntimeStreamResponse(
            response.status_code,
            response.headers,
            chunks(),
            lambda: None,
            response.retry_after,
        )

    async def aclose(self) -> None:
        self.close_count += 1


class _ControlledProgramResponse:
    """Stub urllib response handed back by the fake opener of the canned program."""

    def __init__(self, response: RuntimeResponse) -> None:
        self.status = response.status_code
        self.headers = dict(response.headers)
        self._body = response.body

    def read(self, _: int) -> bytes:
        return self._body

    def close(self) -> None:
        return None


class _ControlledProgramRequest:
    """Stub urllib request the canned program issues against the site endpoint."""

    def __init__(
        self,
        url: str,
        data: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        method: str | None = None,
    ) -> None:
        self.full_url = url
        self.data = data
        self.headers = dict(headers or {})
        self.method = method


class _ControlledProgramRedirectHandler:
    """Redirect handler that refuses every redirect the canned program attempts."""

    def redirect_request(self, *_: object, **__: object) -> None:
        return None


def _assert_controlled_patch_request(request: _ControlledProgramRequest, input_data: bytes) -> None:
    """Assert the canned program received the exact site PATCH envelope."""
    expected_headers = {
        "content-type": "application/json",
        "x-api-key": "site-key",
    }
    assert {key.lower(): value for key, value in request.headers.items()} == expected_headers
    assert request.data is not None
    assert json.loads(request.data) == json.loads(input_data)["body"]


class _ControlledProgramOpener:
    """Fake urllib opener that enforces the exact controlled site request contract."""

    def __init__(self, response: RuntimeResponse, input_data: bytes | None) -> None:
        self._response = response
        self._input_data = input_data
        self.opened = False

    def open(self, request: _ControlledProgramRequest, timeout: float) -> _ControlledProgramResponse:
        self.opened = True
        assert timeout == _CONTROLLED_PROGRAM_TIMEOUT_SECONDS
        assert request.full_url == _CONTROLLED_PROGRAM_SITE_URL
        assert (request.method or "GET") == ("PATCH" if self._input_data is not None else "GET")
        if self._input_data is not None:
            _assert_controlled_patch_request(request, self._input_data)
        return _ControlledProgramResponse(self._response)


def _controlled_urllib_modules(opener: _ControlledProgramOpener) -> dict[str, ModuleType]:
    """Build the fake ``urllib`` module trio the canned program imports."""
    fake_request = ModuleType("urllib.request")
    fake_request_module = cast("Any", fake_request)
    fake_request_module.Request = _ControlledProgramRequest
    fake_request_module.HTTPRedirectHandler = _ControlledProgramRedirectHandler
    fake_request_module.build_opener = lambda *_: opener
    fake_error = ModuleType("urllib.error")
    cast("Any", fake_error).HTTPError = type("FakeHTTPError", (Exception,), {})
    fake_urllib = ModuleType("urllib")
    fake_urllib_module = cast("Any", fake_urllib)
    fake_urllib_module.__path__ = []
    fake_urllib_module.request = fake_request
    fake_urllib_module.error = fake_error
    return {"urllib": fake_urllib, "urllib.request": fake_request, "urllib.error": fake_error}


def _execute_controlled_program(program: str, input_data: bytes | None, response: RuntimeResponse) -> str:
    """Execute the canned in-container program and return its captured stdout."""
    opener = _ControlledProgramOpener(response, input_data)
    output = io.StringIO()
    with (
        patch.dict(sys.modules, _controlled_urllib_modules(opener)),
        patch.object(sys, "stdin", io.StringIO("" if input_data is None else input_data.decode())),
        redirect_stdout(output),
    ):
        exec(program, {"__name__": "__main__"})
    assert opener.opened is True
    return output.getvalue().strip()


def _controlled_service_indexes() -> tuple[dict[str, str], dict[str, tuple[str, str, str | None]], dict[str, str]]:
    """Return the canned container ids, image specs, and image ids keyed by service name."""
    container_ids = {service: f"{index:064x}" for index, service in enumerate(_TEST_CONTROLLED_SERVICE_NAMES, 1)}
    image_specs: dict[str, tuple[str, str, str | None]] = {
        service: (config_image, image_id, repository_digest)
        for service, config_image, image_id, repository_digest in _TEST_CONTROLLED_IMAGE_SPECS
    }
    image_ids: dict[str, str] = {service: image_id for service, _, image_id, _ in _TEST_CONTROLLED_IMAGE_SPECS}
    return container_ids, image_specs, image_ids


def _controlled_stack_reply(args: tuple[str, ...]) -> str | None:
    """Return the canned reply for a stack-level docker command, or None when unmatched."""
    if args == ("context", "inspect", "--format", "{{json .Endpoints.docker.Host}}"):
        return f'"{_CONTROLLED_DOCKER_ENDPOINT}"'
    if args[-4:] == ("ps", "--status", "running", "--services"):
        return "\n".join(_TEST_CONTROLLED_SERVICE_NAMES)
    if args[-3:] == ("port", "udata", "7000"):
        return "127.0.0.1:5640"
    return None


def _controlled_service_for(index: Mapping[str, str], value: str) -> str:
    """Return the controlled service name owning the given container or image identity."""
    return next(service for service, candidate in index.items() if candidate == value)


def _controlled_container_reply(
    args: tuple[str, ...],
    container_ids: Mapping[str, str],
    image_specs: Mapping[str, tuple[str, str, str | None]],
    image_ids: Mapping[str, str],
    udata_version: str,
) -> str | None:
    """Return the canned reply for a container- or image-level docker command, or None when unmatched."""
    if len(args) == 3 and args[:2] == ("ps", "-q"):
        return container_ids[args[2]]
    if args[:2] == ("inspect", "--format"):
        container_id = args[-1]
        service = _controlled_service_for(container_ids, container_id)
        config_image, _image_id, _repository_digest = image_specs[service]
        return " ".join((json.dumps(container_id), json.dumps(image_ids[service]), json.dumps(config_image)))
    if args[:3] == ("image", "inspect", "--format"):
        image_id = args[-1]
        service = _controlled_service_for(image_ids, image_id)
        config_image, _image_id, repository_digest = image_specs[service]
        if service == "udata":
            return f"{json.dumps(image_id)} {json.dumps(_CONTROLLED_UDATA_TEST_LAYERS)}"
        return f"{json.dumps(image_id)} {json.dumps([repository_digest])}"
    if args[:3] == ("exec", container_ids["udata"], "git"):
        return "0546582058d84706812a1c37387576efc4e5ad1f"
    if args[:3] == ("exec", container_ids["udata"], "printenv"):
        return "unit-test-stack"
    if args[:4] == ("exec", container_ids["udata"], "python", "-c"):
        return udata_version
    return None


def _is_controlled_python_program(args: tuple[str, ...]) -> bool:
    """Report whether the command is the canned in-container Python invocation."""
    return len(args) >= 3 and args[-3] == "python"


def _record_controlled_patch_body(input_data: bytes, patch_bodies: list[dict[str, object]]) -> None:
    """Record the decoded PATCH body so tests can assert the exact wire envelope."""
    request_payload = json.loads(input_data)
    assert isinstance(request_payload, dict)
    assert set(request_payload) == {"token", "body"}
    assert request_payload["token"] == "site-key"
    body = request_payload["body"]
    assert isinstance(body, dict)
    patch_bodies.append(cast("dict[str, object]", body))


def _controlled_site_reply(
    input_data: bytes | None,
    transport: RouterTransport | AsyncRouterTransport,
    patch_bodies: list[dict[str, object]],
) -> RuntimeResponse:
    """Return the routed site response the canned program must observe."""
    if input_data is not None:
        _record_controlled_patch_body(input_data, patch_bodies)
    return transport.routes.get(
        ("PATCH", _SITE_URL) if input_data is not None else ("GET", _SITE_URL),
        _json_response(200, _site_body(), {"Content-Type": "application/json"}),
    )


def _run_controlled_python_program(
    args: tuple[str, ...],
    *,
    input_data: bytes | None,
    docker_endpoint: str | None,
    direct: bool,
    transport: RouterTransport | AsyncRouterTransport,
    container_ids: Mapping[str, str],
    patch_bodies: list[dict[str, object]],
) -> str:
    """Run the canned in-container Python program and return its captured stdout."""
    assert args[:3] == ("exec", "-i", container_ids["udata"])
    assert docker_endpoint == _CONTROLLED_DOCKER_ENDPOINT
    assert direct is True
    response = _controlled_site_reply(input_data, transport, patch_bodies)
    return _execute_controlled_program(args[-1], input_data, response)


def _controlled_command_reply(
    args: tuple[str, ...],
    *,
    container_ids: dict[str, str],
    image_specs: dict[str, tuple[str, str, str | None]],
    image_ids: dict[str, str],
    input_data: bytes | None,
    docker_endpoint: str | None,
    direct: bool,
    transport: RouterTransport | AsyncRouterTransport,
    patch_bodies: list[dict[str, object]],
    udata_version: str,
) -> str:
    """Return the canned reply for one controlled docker command."""
    stack_reply = _controlled_stack_reply(args)
    if stack_reply is not None:
        return stack_reply
    container_reply = _controlled_container_reply(args, container_ids, image_specs, image_ids, udata_version)
    if container_reply is not None:
        return container_reply
    if _is_controlled_python_program(args):
        return _run_controlled_python_program(
            args,
            input_data=input_data,
            docker_endpoint=docker_endpoint,
            direct=direct,
            transport=transport,
            container_ids=container_ids,
            patch_bodies=patch_bodies,
        )
    raise AssertionError(f"unexpected controlled command {args}")


def _replace_closure_cell(function: Callable[..., object], name: str, value: object, stack: ExitStack) -> None:
    """Swap one closure cell for the duration of the exit stack."""
    function_type = cast("FunctionType", function)
    cells = dict(zip(function_type.__code__.co_freevars, function_type.__closure__ or (), strict=True))
    cell = cells[name]
    previous = cell.cell_contents
    cell.cell_contents = value
    stack.callback(setattr, cell, "cell_contents", previous)


def _controlled_process_setup(
    stack: ExitStack, transport: RouterTransport | AsyncRouterTransport, udata_version: str = "17.6.0"
) -> None:
    """Bind the canned controlled-stack docker and program replies onto the real transport types."""
    container_ids, image_specs, image_ids = _controlled_service_indexes()
    stack.enter_context(
        patch.object(
            udata_evidence,
            "_CONTROLLED_UDATA_IMAGE_SPEC",
            ("udata-evidence-udata", image_specs["udata"][1], "udata-evidence-udata"),
        )
    )
    controlled_patch_bodies: list[dict[str, object]] = []
    cast("Any", transport)._controlled_patch_bodies = controlled_patch_bodies

    def sync_command(
        args: tuple[str, ...],
        *,
        input_data: bytes | None = None,
        docker_endpoint: str | None = None,
        direct: bool = False,
        **_: object,
    ) -> str:
        return _controlled_command_reply(
            args,
            container_ids=container_ids,
            image_specs=image_specs,
            image_ids=image_ids,
            input_data=input_data,
            docker_endpoint=docker_endpoint,
            direct=direct,
            transport=transport,
            patch_bodies=controlled_patch_bodies,
            udata_version=udata_version,
        )

    async def async_command(
        args: tuple[str, ...],
        *,
        input_data: bytes | None = None,
        docker_endpoint: str | None = None,
        direct: bool = False,
        **_: object,
    ) -> str:
        return sync_command(args, input_data=input_data, docker_endpoint=docker_endpoint, direct=direct)

    sync_type = udata_evidence._ControlledSyncTransport
    async_type = udata_evidence._ControlledAsyncTransport
    sync_operations = udata_evidence._make_controlled_sync_operations(sync_command)
    async_operations = udata_evidence._make_controlled_async_operations(async_command)

    _replace_closure_cell(
        cast("Callable[..., object]", sync_type.__init__), "trusted_sync_operations", sync_operations, stack
    )
    _replace_closure_cell(
        cast("Callable[..., object]", async_type.__init__), "trusted_async_operations", async_operations, stack
    )


def _controlled_stack_fixture(stack: ExitStack, transport: RouterTransport, udata_version: str = "17.6.0") -> None:
    """Bind the docker commands, stack nonce, and controlled probe behind one stack.

    The httpx client is replaced so the controlled transport's site probe and any request through it resolve against the
    router instead of a live deployment.
    """
    sync_transport = cast("RouterTransport", transport)
    stack.enter_context(patch.dict(os.environ, {"UDATA_EVIDENCE_STACK_NONCE": "unit-test-stack"}))
    _controlled_process_setup(stack, transport, udata_version=udata_version)
    original_client = httpx.Client

    def handler(request: httpx.Request) -> httpx.Response:
        headers = {
            {"accept": "Accept", "content-type": "Content-Type", "x-api-key": "X-API-KEY"}.get(key.lower(), key): value
            for key, value in request.headers.items()
        }
        response = sync_transport.send(
            RuntimeRequest(
                method=request.method,
                url=str(request.url),
                headers=headers,
                body=request.content or None,
            )
        )
        return httpx.Response(
            response.status_code,
            headers=dict(response.headers),
            content=response.body,
            request=request,
        )

    def client_factory(**_: object) -> httpx.Client:
        return original_client(transport=httpx.MockTransport(handler), follow_redirects=False)

    stack.enter_context(patch.object(httpx, "Client", client_factory))
    transport.routes[("GET", _SITE_URL)] = _json_response(200, _site_body(), {"Content-Type": "application/json"})


def _sync_client(
    routes: Mapping[tuple[str, str], RuntimeResponse],
    *,
    origin: str = _ORIGIN,
    credential: UDataCredential | None = None,
    revalidate: Callable[..., bool] | None = None,
    emitter: EventEmitter | None = None,
    root_export_max_bytes: int = 8 * 1024 * 1024,
    test_transport: RouterTransport | None = None,
) -> tuple[RouterTransport, SyncUDataClient]:
    transport = test_transport or RouterTransport(routes)
    stack = ExitStack()

    original_client = httpx.Client

    def handler(request: httpx.Request) -> httpx.Response:
        headers = {
            {
                "accept": "Accept",
                "content-type": "Content-Type",
                "x-api-key": "X-API-KEY",
            }.get(key.lower(), key): value
            for key, value in request.headers.items()
        }
        response = transport.send(
            RuntimeRequest(
                method=request.method,
                url=str(request.url),
                headers=headers,
                body=request.content or None,
            )
        )
        return httpx.Response(
            response.status_code,
            headers=dict(response.headers),
            content=response.body,
            request=request,
        )

    def client_factory(**_: object) -> httpx.Client:
        return original_client(transport=httpx.MockTransport(handler), follow_redirects=False)

    stack.enter_context(patch.object(httpx, "Client", client_factory))

    stack.enter_context(patch.dict(os.environ, {"UDATA_EVIDENCE_STACK_NONCE": "unit-test-stack"}))
    _controlled_process_setup(stack, transport)
    verification_response = _json_response(200, _site_body(), {"Content-Type": "application/json"})
    original_site_response = transport.routes.get(("GET", _SITE_URL))
    transport.routes[("GET", _SITE_URL)] = verification_response
    try:
        controlled_transport = udata_evidence._ControlledSyncTransport()
    except BaseException:
        stack.close()
        raise
    finally:
        if original_site_response is None:
            transport.routes.pop(("GET", _SITE_URL), None)
        else:
            transport.routes[("GET", _SITE_URL)] = original_site_response
        transport.requests.clear()
    if revalidate is not None and not revalidate(site_id="site"):
        changed_site = _site_body()
        changed_site["id"] = "changed"
        transport.routes[("GET", _SITE_URL)] = _json_response(200, changed_site, {"Content-Type": "application/json"})
    settings = UDataClientSettings(
        base_url=origin,
        credential=credential,
        sync_transport=lambda: controlled_transport,
        root_export_max_bytes=root_export_max_bytes,
    )
    client = create_sync_client(settings)
    udata_clients._controlled_dispatch_gate.bind_sync_client(client, controlled_transport)
    original_close = client.close
    closed = False

    def close() -> None:
        nonlocal closed
        try:
            original_close()
        finally:
            if not closed:
                stack.close()
                closed = True

    cast("Any", client).close = close
    if emitter is not None:
        client._emitter = emitter
    return transport, client


def _async_client(
    routes: Mapping[tuple[str, str], RuntimeResponse],
    *,
    origin: str = _ORIGIN,
    credential: UDataCredential | None = None,
    emitter: EventEmitter | None = None,
    root_export_max_bytes: int = 8 * 1024 * 1024,
) -> tuple[AsyncRouterTransport, AsyncUDataClient]:
    transport = AsyncRouterTransport(routes)
    stack = ExitStack()

    original_client = httpx.AsyncClient

    async def handler(request: httpx.Request) -> httpx.Response:
        response = await transport.send(
            RuntimeRequest(
                method=request.method,
                url=str(request.url),
                headers=dict(request.headers),
                body=request.content or None,
            )
        )
        return httpx.Response(
            response.status_code,
            headers=dict(response.headers),
            content=response.body,
            request=request,
        )

    def client_factory(**_: object) -> httpx.AsyncClient:
        return original_client(transport=httpx.MockTransport(handler), follow_redirects=False)

    stack.enter_context(patch.object(httpx, "AsyncClient", client_factory))

    stack.enter_context(patch.dict(os.environ, {"UDATA_EVIDENCE_STACK_NONCE": "unit-test-stack"}))
    _controlled_process_setup(stack, transport)
    verification_response = _json_response(200, _site_body(), {"Content-Type": "application/json"})
    original_site_response = transport.routes.get(("GET", _SITE_URL))
    transport.routes[("GET", _SITE_URL)] = verification_response
    try:
        controlled_transport = udata_evidence._ControlledAsyncTransport()
        asyncio.run(controlled_transport.verify())
    except BaseException:
        stack.close()
        raise
    finally:
        if original_site_response is None:
            transport.routes.pop(("GET", _SITE_URL), None)
        else:
            transport.routes[("GET", _SITE_URL)] = original_site_response
        transport.requests.clear()
    settings = UDataClientSettings(
        base_url=origin,
        credential=credential,
        async_transport=lambda: controlled_transport,
        root_export_max_bytes=root_export_max_bytes,
    )
    client = create_async_client(settings)
    udata_clients._controlled_dispatch_gate.bind_async_client(client, controlled_transport)
    original_aclose = client.aclose
    closed = False

    async def aclose() -> None:
        nonlocal closed
        try:
            await original_aclose()
        finally:
            if not closed:
                stack.close()
                closed = True

    cast("Any", client).aclose = aclose
    if emitter is not None:
        client._emitter = emitter
    return transport, client


def _routes(*responses: tuple[str, str, RuntimeResponse]) -> dict[tuple[str, str], RuntimeResponse]:
    result = {(method, url): response for method, url, response in responses}
    result.setdefault(("GET", _SITE_URL), _json_response(200, _site_body(), {"Content-Type": "application/json"}))
    return result


def _site_policy(*, target: str = "site") -> MutationPolicy:
    return MutationPolicy(
        confirmation=ConfirmationPolicy(
            confirmed=True,
            operation=wire.ROOT_OPERATIONS["set_site"],
            target=target,
        ),
        concurrency=ConcurrencyPolicy(overwrite=True),
    )


def _receipt_from(error: BaseException) -> MutationReceipt:
    receipt = vars(error).get("mutation_receipt")
    assert isinstance(receipt, MutationReceipt)
    return receipt


def test_row183_get_site_decodes_a_lossless_typed_profile() -> None:
    transport, client = _sync_client(
        _routes(("GET", _SITE_URL, _json_response(200, _site_body(), {"Content-Type": "application/json"})))
    )
    with client:
        profile = client.root_profile.get()

    assert isinstance(profile, SiteProfile)
    assert profile.id == "site"
    assert profile.title == "uData"
    assert profile.version == "17.6.0"
    assert profile.payload["portal_extension"] == {"enabled": True}
    profile_payload = cast("dict[str, object]", profile.to_dict()["payload"])
    assert profile_payload["metrics"] == {"datasets": 1}
    assert [request.url for request in transport.requests] == [_SITE_URL, _SITE_URL]


def test_row184_set_site_uses_patch_presence_and_exact_confirmation() -> None:
    patch_url = _SITE_URL
    transport, client = _sync_client(
        _routes(
            (
                "PATCH",
                patch_url,
                _json_response(200, _site_body(title="Changed"), {"Content-Type": "application/json"}),
            ),
        ),
        credential=_CREDENTIAL,
    )
    with client:
        result = client.root_profile.set_site(
            SitePatchInput(title="Changed", configs=None),
            permissions=_PERMISSIONS,
            mutation_policy=_site_policy(),
        )

    assert isinstance(result, SiteMutationResult)
    assert result.profile is not None
    assert result.profile.title == "Changed"
    assert cast("Any", transport)._controlled_patch_bodies == [{"title": "Changed", "configs": None}]
    assert result.receipt.outcome == "succeeded"
    assert result.receipt.target.value == "site"
    assert result.receipt.audit_metadata["controlled_evidence_digest"] == _controlled_evidence().digest
    assert [request.method for request in transport.requests] == ["GET", "GET"]


@pytest.mark.parametrize("asynchronous", [False, True])
def test_site_patch_interrupt_retains_cancelled_receipt(asynchronous: bool) -> None:
    interruption = KeyboardInterrupt()
    original_open = _ControlledProgramOpener.open

    def interrupt_patch(
        self: _ControlledProgramOpener, request: _ControlledProgramRequest, timeout: float
    ) -> _ControlledProgramResponse:
        if getattr(request, "method", None) == "PATCH":
            raise interruption
        return original_open(self, request, timeout)

    routes = _routes(("PATCH", _SITE_URL, _json_response(200, _site_body(), {"Content-Type": "application/json"})))
    with pytest.raises(KeyboardInterrupt) as raised:
        if asynchronous:
            _, async_client = _async_client(routes, credential=_CREDENTIAL)

            async def run() -> None:
                async with async_client:
                    with patch.object(_ControlledProgramOpener, "open", interrupt_patch):
                        await async_client.root_profile.set_site(
                            SitePatchInput(title="Changed"), permissions=_PERMISSIONS, mutation_policy=_site_policy()
                        )

            asyncio.run(run())
        else:
            _, client = _sync_client(routes, credential=_CREDENTIAL)
            with client, patch.object(_ControlledProgramOpener, "open", interrupt_patch):
                client.root_profile.set_site(
                    SitePatchInput(title="Changed"), permissions=_PERMISSIONS, mutation_policy=_site_policy()
                )
    assert raised.value is interruption
    receipt = _receipt_from(raised.value)
    assert receipt.operation == "udata/api-v1.set_site"
    assert receipt.target.value == "site"
    assert receipt.outcome == "cancelled"
    metadata_receipt = vars(raised.value)["metadata"]["receipt"]
    assert metadata_receipt["operation"] == receipt.operation
    assert metadata_receipt["target"] == receipt.target.to_dict()
    assert metadata_receipt["outcome"] == receipt.outcome


def test_controlled_sync_dispatch_keeps_factory_bound_operations_after_helper_override() -> None:
    transport, client = _sync_client(
        _routes(
            (
                "PATCH",
                _SITE_URL,
                _json_response(200, _site_body(title="Changed"), {"Content-Type": "application/json"}),
            )
        ),
        credential=_CREDENTIAL,
    )
    called = False

    def replacement(*_: object, **__: object) -> object:
        nonlocal called
        called = True
        raise AssertionError("mutable controlled helper was invoked")

    with (
        client,
        patch.object(udata_evidence, "_controlled_command", replacement),
        patch.object(udata_evidence, "_controlled_patch_response", replacement),
    ):
        result = client.root_profile.set_site(
            SitePatchInput(title="Changed"),
            permissions=_PERMISSIONS,
            mutation_policy=_site_policy(),
        )

    assert result.receipt.outcome == "succeeded"
    assert called is False


def test_controlled_sync_gate_override_cannot_replace_authority() -> None:
    _, client = _sync_client(
        _routes(
            (
                "PATCH",
                _SITE_URL,
                _json_response(200, _site_body(title="Changed"), {"Content-Type": "application/json"}),
            )
        ),
        credential=_CREDENTIAL,
    )

    with client:
        gate_type = type(udata_clients._controlled_dispatch_gate)
        original_dispatch = gate_type.__dict__["dispatch_sync"]

        def replacement(*_: object, **__: object) -> object:
            raise AssertionError("mutable dispatch gate was invoked")

        type.__setattr__(gate_type, "dispatch_sync", replacement)
        client_type = type(client)
        type.__setattr__(client_type, "_mutation_dispatch_gate", object())
        try:
            result = client.root_profile.set_site(
                SitePatchInput(title="Changed"),
                permissions=_PERMISSIONS,
                mutation_policy=_site_policy(),
            )
        finally:
            type.__setattr__(gate_type, "dispatch_sync", original_dispatch)
            type.__delattr__(client_type, "_mutation_dispatch_gate")

    assert result.receipt.outcome == "succeeded"


def test_controlled_async_dispatch_keeps_factory_bound_operations_after_helper_override() -> None:
    transport, client = _async_client(
        _routes(
            (
                "PATCH",
                _SITE_URL,
                _json_response(200, _site_body(title="Changed"), {"Content-Type": "application/json"}),
            )
        ),
        credential=_CREDENTIAL,
    )
    called = False

    async def replacement(*_: object, **__: object) -> object:
        nonlocal called
        called = True
        raise AssertionError("mutable controlled helper was invoked")

    async def run() -> SiteMutationResult:
        async with client:
            with (
                patch.object(udata_evidence, "_controlled_command_async", replacement),
                patch.object(udata_evidence, "_controlled_patch_response_async", replacement),
            ):
                return await client.root_profile.set_site(
                    SitePatchInput(title="Changed"),
                    permissions=_PERMISSIONS,
                    mutation_policy=_site_policy(),
                )

    result = asyncio.run(run())

    assert result.receipt.outcome == "succeeded"
    assert called is False


def test_controlled_async_gate_override_cannot_replace_authority() -> None:
    _, client = _async_client(
        _routes(
            (
                "PATCH",
                _SITE_URL,
                _json_response(200, _site_body(title="Changed"), {"Content-Type": "application/json"}),
            )
        ),
        credential=_CREDENTIAL,
    )

    async def run() -> SiteMutationResult:
        async with client:
            gate_type = type(udata_clients._controlled_dispatch_gate)
            original_dispatch = gate_type.__dict__["dispatch_async"]

            async def replacement(*_: object, **__: object) -> object:
                raise AssertionError("mutable dispatch gate was invoked")

            type.__setattr__(gate_type, "dispatch_async", replacement)
            client_type = type(client)
            type.__setattr__(client_type, "_mutation_dispatch_gate", object())
            try:
                return await client.root_profile.set_site(
                    SitePatchInput(title="Changed"),
                    permissions=_PERMISSIONS,
                    mutation_policy=_site_policy(),
                )
            finally:
                type.__setattr__(gate_type, "dispatch_async", original_dispatch)
                type.__delattr__(client_type, "_mutation_dispatch_gate")

    result = asyncio.run(run())

    assert result.receipt.outcome == "succeeded"


def test_controlled_sync_construction_ignores_preconstruction_helper_override() -> None:
    called = False

    def replacement(*_: object, **__: object) -> object:
        nonlocal called
        called = True
        raise AssertionError("mutable controlled helper was invoked")

    with patch.object(udata_evidence, "_controlled_command", replacement):
        _, client = _sync_client(
            _routes(("PATCH", _SITE_URL, _json_response(200, _site_body(), {"Content-Type": "application/json"}))),
            credential=_CREDENTIAL,
        )

    with client:
        result = client.root_profile.set_site(
            SitePatchInput(title="Changed"),
            permissions=_PERMISSIONS,
            mutation_policy=_site_policy(),
        )

    assert result.receipt.outcome == "succeeded"
    assert called is False


def test_controlled_async_construction_ignores_preconstruction_helper_override() -> None:
    called = False

    async def replacement(*_: object, **__: object) -> object:
        nonlocal called
        called = True
        raise AssertionError("mutable controlled helper was invoked")

    with patch.object(udata_evidence, "_controlled_command_async", replacement):
        _, client = _async_client(
            _routes(("PATCH", _SITE_URL, _json_response(200, _site_body(), {"Content-Type": "application/json"}))),
            credential=_CREDENTIAL,
        )

    async def run() -> SiteMutationResult:
        async with client:
            return await client.root_profile.set_site(
                SitePatchInput(title="Changed"),
                permissions=_PERMISSIONS,
                mutation_policy=_site_policy(),
            )

    result = asyncio.run(run())

    assert result.receipt.outcome == "succeeded"
    assert called is False


def test_row184_set_site_rejects_redirect_without_following() -> None:
    location = "https://other.example/api/1/site/"
    transport, client = _sync_client(
        _routes(("PATCH", _SITE_URL, _json_response(307, None, {"Location": location}))),
        credential=_CREDENTIAL,
    )
    patch = SitePatchInput(title="unchanged")
    mutation_policy = _site_policy()
    with client, pytest.raises(NativeCatalogError, match="redirect"):
        client.root_profile.set_site(patch, permissions=_PERMISSIONS, mutation_policy=mutation_policy)

    assert [request.method for request in transport.requests] == ["GET", "GET"]


def test_site_patch_omits_unset_fields_but_retains_explicit_null() -> None:
    body = SitePatchInput(configs=None, keywords=("one", "two")).payload()

    assert body == {"keywords": ["one", "two"], "configs": None}
    assert "title" not in body
    assert SitePatchInput().payload() == {}


@pytest.mark.parametrize("location", [f"{_ORIGIN}/api/1/site/catalog.json", "catalog.json"])
def test_site_data_portal_redirect_is_typed_and_same_origin(location: str) -> None:
    transport, client = _sync_client(
        _routes(
            (
                "GET",
                f"{_ORIGIN}/api/1/site/data.json",
                _json_response(302, None, {"Location": location}),
            )
        )
    )
    with client:
        redirect = client.root_profile.data_portal("json")

    assert isinstance(redirect, SiteDocument)
    assert redirect.location == "/api/1/site/catalog.json"
    assert redirect.status_code == 302
    assert redirect.payload["location"] == "/api/1/site/catalog.json"
    assert [request.url for request in transport.requests] == [_SITE_URL, f"{_ORIGIN}/api/1/site/data.json"]


def test_site_rdf_catalog_preserves_accept_and_catalog_pagination_query() -> None:
    catalog_url = f"{_ORIGIN}/api/1/site/catalog?page=2&page_size=5&q=air+quality"
    location = f"{_ORIGIN}/api/1/site/catalog.json?page=2&page_size=5&q=air+quality"
    transport, client = _sync_client(_routes(("GET", catalog_url, _json_response(302, None, {"Location": location}))))
    with client:
        redirect = client.root_profile.rdf_catalog(
            SiteCatalogQuery(page=2, page_size=5, q="air quality"), accept="application/ld+json"
        )

    request = transport.requests[-1]
    assert request.headers["Accept"] == "application/ld+json"
    assert request.url == catalog_url
    assert redirect.location == "/api/1/site/catalog.json?page=2&page_size=5&q=air+quality"


def test_site_rdf_catalog_accepts_upstream_default_query_order() -> None:
    catalog_url = f"{_ORIGIN}/api/1/site/catalog"
    location = f"{_ORIGIN}/api/1/site/catalog.json?page_size=100&page=1"
    transport, client = _sync_client(_routes(("GET", catalog_url, _json_response(302, None, {"Location": location}))))
    with client:
        redirect = client.root_profile.rdf_catalog()

    assert redirect.location == "/api/1/site/catalog.json?page_size=100&page=1"
    assert transport.requests[-1].url == catalog_url


def test_site_rdf_catalog_format_returns_bounded_document_metadata() -> None:
    url = f"{_ORIGIN}/api/1/site/catalog.json?page=1&page_size=100"
    body = b'{"@context": {}}'
    transport, client = _sync_client(
        _routes(("GET", url, _json_response(200, body, {"Content-Type": "application/ld+json"})))
    )
    with client:
        document = client.root_profile.rdf_catalog_format("json", SiteCatalogQuery())

    assert document.media_type == "application/ld+json"
    assert document.size_bytes == len(body)
    assert document.sha256
    assert "body" not in document.to_dict()


def test_root_export_forwards_chunks_to_the_caller_sink_and_enforces_the_limit() -> None:
    url = f"{_ORIGIN}/api/1/site/datasets.csv"
    body = b"id\n123\n"
    received: list[bytes] = []
    _, client = _sync_client(
        _routes(("GET", url, _json_response(200, body, {"Content-Type": "text/csv"}))),
        root_export_max_bytes=len(body),
    )
    with client:
        document = client.root_profile.datasets_csv(sink=received.append)

    assert b"".join(received) == body
    assert document.size_bytes == len(body)

    _, limited_client = _sync_client(
        _routes(("GET", url, _json_response(200, body, {"Content-Type": "text/csv"}))),
        root_export_max_bytes=len(body) - 1,
    )
    with limited_client, pytest.raises(NativeCatalogError, match="byte limit"):
        limited_client.root_profile.datasets_csv()


def _assert_csv_export(method_name: str, path: str) -> None:
    url = f"{_ORIGIN}{path}"
    body = b'"id";"title"\n"one";"A"\n'
    transport, client = _sync_client(
        _routes(("GET", url, _json_response(200, body, {"Content-Type": 'text/csv; charset="utf-8"'})))
    )
    with client:
        document = getattr(client.root_profile, method_name)()

    assert isinstance(document, SiteDocument)
    assert document.media_type == "text/csv"
    assert document.payload["size_bytes"] == len(body)
    assert transport.requests[-1].url == url


def test_root_export_emits_failure_only_after_stream_consumption_fails() -> None:
    class FailingStreamTransport(RouterTransport):
        def send_stream(self, request: RuntimeRequest) -> RuntimeStreamResponse:
            self.requests.append(request)

            def chunks() -> Generator[bytes]:
                yield b"id\n"
                raise TransportError("stream interrupted")

            return RuntimeStreamResponse(
                200,
                {"Content-Type": "text/csv"},
                chunks(),
                lambda: None,
            )

    events: list[Any] = []
    transport = FailingStreamTransport(
        _routes(("GET", _ORIGIN + "/api/1/site/datasets.csv", RuntimeResponse(200, {}, b"")))
    )
    client = SyncUDataClient(
        transport,
        declared_udata_profile(),
        origin=_ORIGIN,
        emitter=EventEmitter(sinks=(events.append,)),
        owns_transport=False,
    )
    with client, pytest.raises(TransportError):
        client.root_profile.datasets_csv()

    assert events[-1].outcome == "failed"
    assert not any(event.outcome == "succeeded" for event in events if event.operation_id == wire.ROOT_OPERATION)


def test_async_root_export_records_cancellation_during_redirect_cleanup() -> None:
    def cancel() -> None:
        raise asyncio.CancelledError

    class CancelledRedirectTransport(AsyncRouterTransport):
        async def send_stream(self, request: RuntimeRequest) -> AsyncRuntimeStreamResponse:
            response = await super().send_stream(request)
            response.close_callback = cancel
            return response

    path = "/api/1/site/datasets.csv"
    transport = CancelledRedirectTransport(
        _routes(("GET", _ORIGIN + path, _json_response(302, None, {"Location": path})))
    )
    events: list[EventEnvelope] = []
    client = AsyncUDataClient(
        transport,
        declared_udata_profile(),
        origin=_ORIGIN,
        emitter=EventEmitter(sinks=(events.append,)),
        owns_transport=False,
    )

    async def run() -> None:
        async with client:
            await client.root_profile.datasets_csv()

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(run())

    assert [event.outcome for event in events if event.operation_id == wire.ROOT_OPERATION] == ["cancelled"]


def test_async_site_patch_matches_sync_target_and_receipt_contract() -> None:
    transport, client = _async_client(
        _routes(
            (
                "PATCH",
                _SITE_URL,
                _json_response(200, _site_body(title="Changed"), {"Content-Type": "application/json"}),
            )
        ),
        credential=_CREDENTIAL,
    )

    async def run() -> SiteMutationResult:
        async with client:
            return await client.root_profile.set_site(
                SitePatchInput(title="Changed"),
                permissions=_PERMISSIONS,
                mutation_policy=_site_policy(),
            )

    result = asyncio.run(run())
    assert result.profile is not None
    assert result.profile.site_id == "site"
    assert result.receipt.target.value == "site"
    assert [request.method for request in transport.requests] == ["GET", "GET"]


def test_root_profile_rejects_oversized_buffered_json() -> None:
    payload = _site_body()
    transport = RouterTransport(
        _routes(("GET", _SITE_URL, _json_response(200, payload, {"Content-Type": "application/json"})))
    )
    client = SyncUDataClient(
        transport,
        declared_udata_profile(),
        origin=_ORIGIN,
        root_export_max_bytes=4,
        owns_transport=False,
    )
    with client, pytest.raises(NativeCatalogError, match="byte limit"):
        client.root_profile.get()

    assert [request.url for request in transport.requests] == [_SITE_URL, _SITE_URL]


@pytest.mark.parametrize(
    "headers",
    ({}, {"Content-Type": ""}, {"Content-Type": "application/json,text/plain"}, {"Content-Type": "text/plain"}),
)
def test_site_profile_requires_one_exact_response_media_type(headers: Mapping[str, str]) -> None:
    transport, client = _sync_client(_routes(("GET", _SITE_URL, _json_response(200, _site_body(), headers))))
    with client, pytest.raises(NativeCatalogError):
        client.root_profile.get()

    assert [request.url for request in transport.requests] == [_SITE_URL, _SITE_URL]


def test_row188_site_datasets_csv() -> None:
    _assert_csv_export("datasets_csv", "/api/1/site/datasets.csv")


def test_row189_site_resources_csv() -> None:
    _assert_csv_export("resources_csv", "/api/1/site/resources.csv")


def test_row190_site_organizations_csv() -> None:
    _assert_csv_export("organizations_csv", "/api/1/site/organizations.csv")


def test_row191_site_reuses_csv() -> None:
    _assert_csv_export("reuses_csv", "/api/1/site/reuses.csv")


def test_row192_site_dataservices_csv() -> None:
    _assert_csv_export("dataservices_csv", "/api/1/site/dataservices.csv")


def test_row193_site_harvests_csv() -> None:
    _assert_csv_export("harvests_csv", "/api/1/site/harvests.csv")


def test_row194_site_tags_csv() -> None:
    _assert_csv_export("tags_csv", "/api/1/site/tags.csv")


def test_row195_jsonld_context_decodes_json_without_retaining_raw_bytes() -> None:
    url = f"{_ORIGIN}/api/1/site/context.jsonld"
    payload = {"@vocab": "http://www.w3.org/ns/dcat#", "title": "dct:title", "api_key": "fixture-value"}
    body = json.dumps(payload).encode()
    transport, client = _sync_client(
        _routes(("GET", url, _json_response(200, body, {"Content-Type": "application/ld+json"})))
    )
    with client:
        document = client.root_profile.jsonld_context()

    assert document.payload["@vocab"] == payload["@vocab"]
    assert document.payload["api_key"] == "***"
    assert "fixture-value" not in repr(document)
    assert "fixture-value" not in json.dumps(document.to_dict())
    assert document.media_type == "application/ld+json"
    assert "body" not in document.to_dict()
    assert transport.requests[-1].url == url


@pytest.mark.parametrize("asynchronous", [False, True])
def test_jsonld_numeric_overflow_returns_bounded_native_error(asynchronous: bool) -> None:
    url = f"{_ORIGIN}/api/1/site/context.jsonld"
    routes = _routes(
        (
            "GET",
            url,
            _json_response(200, b'{"response-controlled-field":1e999}', {"Content-Type": "application/ld+json"}),
        )
    )
    with pytest.raises(NativeCatalogError) as raised:
        if asynchronous:
            _, async_client = _async_client(routes)

            async def run() -> None:
                async with async_client:
                    await async_client.root_profile.jsonld_context()

            asyncio.run(run())
        else:
            _, client = _sync_client(routes)
            with client:
                client.root_profile.jsonld_context()
    assert raised.value.operation == wire.ROOT_OPERATION
    assert raised.value.status_code == 200
    assert "response-controlled-field" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("method", ["get", "jsonld_context"])
@pytest.mark.parametrize("depth", [600, 2000, 12000])
def test_root_nested_json_returns_bounded_native_error(asynchronous: bool, method: str, depth: int) -> None:
    url = _SITE_URL if method == "get" else f"{_SITE_URL}context.jsonld"
    body = b'{"id":"site","title":"uData","version":"17.6.0","feed_size":0,"keywords":[],"metrics":{},'
    body += b'"response-controlled-field":' + b"[" * depth + b"0" + b"]" * depth + b"}"
    media_type = "application/json" if method == "get" else "application/ld+json"
    response = _json_response(206, body, {"Content-Type": media_type})
    with pytest.raises(NativeCatalogError) as raised:
        if asynchronous:
            async_transport, async_client = _async_client(_routes())

            async def run() -> None:
                async with async_client:
                    await async_client.site_version()
                    async_transport.routes[("GET", url)] = response
                    await getattr(async_client.root_profile, method)()

            asyncio.run(run())
        else:
            transport, client = _sync_client(_routes())
            with client:
                client.site_version()
                transport.routes[("GET", url)] = response
                getattr(client.root_profile, method)()
    assert raised.value.operation == wire.ROOT_OPERATION
    assert raised.value.status_code == 206
    assert "response-controlled-field" not in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


@pytest.mark.parametrize("fmt", ("rdf", "owl"))
def test_rdf_xml_aliases_are_supported(fmt: str) -> None:
    assert wire.media_type_for_format(fmt) == "application/rdf+xml"


def test_route_specific_csv_query_models_do_not_share_dataset_filters() -> None:
    typed_value = cast("Any", SiteOrganizationCsvQuery)
    with pytest.raises(TypeError):
        typed_value(name="org", page_size=2)
    with pytest.raises(ValueError):
        SiteDatasetCsvQuery(filters={"last_update_range": "not-a-range"})
    assert wire.reuses_csv_request(SiteReuseCsvQuery(filters={"tag": ("one", "two")}))[1].endswith("tag=one&tag=two")
    assert wire.dataservices_csv_request(SiteDataserviceCsvQuery(filters={"tag": ("one", "two")}))[1].endswith(
        "tag=one&tag=two"
    )


def test_root_invalid_format_is_rejected_before_site_probe() -> None:
    transport, client = _sync_client(_routes())
    with client, pytest.raises(CatalogValidationError):
        client.root_profile.data_portal("yaml")

    assert transport.requests == []


def test_root_malformed_profile_maps_to_typed_error() -> None:
    payload = _site_body()
    payload["title"] = 42
    transport, client = _sync_client(
        _routes(("GET", _SITE_URL, _json_response(200, payload, {"Content-Type": "application/json"})))
    )
    with client, pytest.raises(CatalogValidationError) as excinfo:
        client.root_profile.get()

    assert excinfo.value.operation == wire.ROOT_OPERATION
    assert [request.url for request in transport.requests] == [_SITE_URL, _SITE_URL]


def test_root_external_redirect_is_rejected_without_following() -> None:
    url = f"{_ORIGIN}/api/1/site/data.json"
    transport, client = _sync_client(
        _routes(("GET", url, _json_response(302, None, {"Location": "https://other.example/site/catalog.json"})))
    )
    with client, pytest.raises(NativeCatalogError):
        client.root_profile.data_portal("json")

    assert [request.url for request in transport.requests] == [_SITE_URL, url]


def test_set_site_rejects_public_origins_before_any_dispatch_and_keeps_receipt() -> None:
    transport = RouterTransport({("PATCH", "https://public.example/api/1/site/"): _json_response(200, _site_body())})
    client = SyncUDataClient(
        transport,
        declared_udata_profile(),
        origin="https://public.example",
        credentials=_CREDENTIAL,
        owns_transport=False,
    )
    patch = SitePatchInput(title="unsafe")
    mutation_policy = _site_policy()
    with client, pytest.raises(CatalogValidationError) as excinfo:
        client.root_profile.set_site(patch, permissions=_PERMISSIONS, mutation_policy=mutation_policy)

    receipt = _receipt_from(excinfo.value)
    assert receipt.outcome == "rejected"
    assert transport.requests == []


def test_set_site_rejects_wrong_confirmation_without_dispatch() -> None:
    transport, client = _sync_client(
        _routes(("PATCH", _SITE_URL, _json_response(200, _site_body()))),
        credential=_CREDENTIAL,
    )
    patch = SitePatchInput(title="unsafe")
    mutation_policy = _site_policy(target="other-site")
    with client, pytest.raises(ForbiddenError) as excinfo:
        client.root_profile.set_site(patch, permissions=_PERMISSIONS, mutation_policy=mutation_policy)

    assert _receipt_from(excinfo.value).outcome == "rejected"
    assert transport.requests == []


def test_set_site_maps_423_to_non_retryable_deployment_disabled_with_receipt() -> None:
    transport, client = _sync_client(
        _routes(("PATCH", _SITE_URL, _json_response(423, None))),
        credential=_CREDENTIAL,
    )
    patch = SitePatchInput(title="read-only")
    mutation_policy = _site_policy()
    with client, pytest.raises(CatalogUnavailableError) as excinfo:
        client.root_profile.set_site(patch, permissions=_PERMISSIONS, mutation_policy=mutation_policy)

    error = excinfo.value
    assert error.capability_state == "deployment-disabled"
    assert error.metadata["status_code"] == 423
    assert _receipt_from(error).outcome == "failed"
    assert [request.method for request in transport.requests] == ["GET", "GET"]


def test_site_patch_post_dispatch_media_failure_is_ambiguous() -> None:
    transport, client = _sync_client(
        _routes(("PATCH", _SITE_URL, _json_response(200, _site_body(), {"Content-Type": "text/plain"}))),
        credential=_CREDENTIAL,
    )
    patch = SitePatchInput(title="possibly-written")
    mutation_policy = _site_policy()
    with client, pytest.raises(NativeCatalogError) as excinfo:
        client.root_profile.set_site(patch, permissions=_PERMISSIONS, mutation_policy=mutation_policy)

    receipt = _receipt_from(excinfo.value)
    assert receipt.outcome == "ambiguous"
    assert receipt.audit_metadata["status_code"] == 200


def test_set_site_denial_does_not_poison_the_root_read_capability() -> None:
    transport, client = _sync_client(
        _routes(("PATCH", _SITE_URL, _json_response(423, None))),
        credential=_CREDENTIAL,
    )
    with client:
        patch = SitePatchInput(title="read-only")
        mutation_policy = _site_policy()
        with pytest.raises(CatalogUnavailableError):
            client.root_profile.set_site(patch, permissions=_PERMISSIONS, mutation_policy=mutation_policy)
        assert client.root_profile.get().id == "site"

    assert [request.method for request in transport.requests] == ["GET", "GET", "GET"]


def test_set_site_requires_controlled_factory_before_any_dispatch() -> None:
    transport = RouterTransport(_routes())
    client = SyncUDataClient(
        transport,
        declared_udata_profile(),
        origin=_ORIGIN,
        credentials=_CREDENTIAL,
        owns_transport=False,
    )
    patch = SitePatchInput(title="unattested")
    mutation_policy = _site_policy()
    with client, pytest.raises(CatalogValidationError) as excinfo:
        client.root_profile.set_site(patch, permissions=_PERMISSIONS, mutation_policy=mutation_policy)

    assert _receipt_from(excinfo.value).outcome == "rejected"
    assert transport.requests == []


def test_fabricated_controlled_evidence_cannot_authorize_an_injected_transport() -> None:
    transport = RouterTransport(_routes())
    typed_value = cast("Any", udata_evidence._ControlledSyncTransport)
    with pytest.raises(TypeError, match="unexpected keyword argument"):
        typed_value(transport=transport)
    typed_value_2 = cast("Any", UDataClientSettings)
    object_2 = object()
    with pytest.raises(TypeError, match="unexpected keyword argument"):
        typed_value_2(
            base_url=_ORIGIN,
            credential=_CREDENTIAL,
            sync_transport=transport,
            controlled_stack_attestation=object_2,
        )

    fabricated = object.__new__(udata_evidence._ControlledSyncTransport)
    with pytest.raises(AttributeError):
        object.__setattr__(fabricated, "_transport", transport)
    client = SyncUDataClient(
        fabricated,
        declared_udata_profile(),
        origin=_ORIGIN,
        credentials=_CREDENTIAL,
        owns_transport=False,
    )
    with client:
        patch = SitePatchInput(title="unattested")
        mutation_policy = _site_policy()
        with pytest.raises((CatalogValidationError, ForbiddenError)):
            client.root_profile.set_site(patch, permissions=_PERMISSIONS, mutation_policy=mutation_policy)
    assert transport.requests == []


def test_service_helper_override_cannot_bypass_transport_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    from datasluice.connectors.catalog.udata.services import root_profile as root_service

    transport = RouterTransport(_routes(("PATCH", _SITE_URL, _json_response(200, _site_body()))))
    client = create_sync_client(UDataClientSettings(base_url=_ORIGIN, credential=_CREDENTIAL, sync_transport=transport))
    monkeypatch.setattr(root_service, "_controlled_sync_site_id", lambda _: "site")
    monkeypatch.setattr(root_service, "_controlled_sync_revalidate", lambda *args, **kwargs: True)
    monkeypatch.setattr(root_service, "_controlled_sync_evidence_digest", lambda _: _controlled_evidence().digest)

    client_type = cast("Any", type(client))
    with pytest.raises(AttributeError, match="factory-owned"):
        client_type._mutation_dispatch_gate = object()

    patch = SitePatchInput(title="unattested")
    mutation_policy = _site_policy()
    with client, pytest.raises(CatalogValidationError):
        client.root_profile.set_site(patch, permissions=_PERMISSIONS, mutation_policy=mutation_policy)

    assert [request.method for request in transport.requests] == ["GET", "GET"]


def test_registered_transport_cannot_be_rebound_to_another_origin(monkeypatch: pytest.MonkeyPatch) -> None:
    from datasluice.connectors.catalog.udata.services import root_profile as root_service

    origin = "https://other.example"
    site_url = f"{origin}/api/1/site/"
    transport, client = _sync_client(
        _routes(
            ("GET", site_url, _json_response(200, _site_body(), {"Content-Type": "application/json"})),
            ("PATCH", site_url, _json_response(200, _site_body(), {"Content-Type": "application/json"})),
        ),
        origin=origin,
        credential=_CREDENTIAL,
    )
    monkeypatch.setattr(root_service, "_controlled_sync_site_id", lambda _: "site")
    monkeypatch.setattr(root_service, "_controlled_sync_revalidate", lambda *args, **kwargs: True)
    monkeypatch.setattr(root_service, "_controlled_sync_evidence_digest", lambda _: _controlled_evidence().digest)

    patch = SitePatchInput(title="unattested")
    mutation_policy = _site_policy()
    with client, pytest.raises(CatalogValidationError):
        client.root_profile.set_site(patch, permissions=_PERMISSIONS, mutation_policy=mutation_policy)

    assert transport.requests == []


def test_injected_transport_remains_available_for_read_only_behavior() -> None:
    transport = RouterTransport(_routes())
    client = create_sync_client(UDataClientSettings(base_url=_ORIGIN, sync_transport=transport))

    with client:
        assert client.root_profile.get().id == "site"

    assert [request.method for request in transport.requests] == ["GET", "GET"]


def test_controlled_factory_rejects_injected_transport_before_any_dispatch() -> None:
    transport = RouterTransport(_routes())
    settings = UDataClientSettings(base_url=_ORIGIN, credential=_CREDENTIAL, sync_transport=transport)
    with pytest.raises(CatalogValidationError):
        _create_controlled_sync_client(settings)

    assert transport.requests == []


def test_root_mutation_does_not_dispatch_through_injected_transport() -> None:
    class FailingTransport(RouterTransport):
        def send(self, request: RuntimeRequest) -> RuntimeResponse:
            if response := swagger_response(request, self.routes):
                return response
            suppress = self._suppress_next
            self._suppress_next = False
            if not suppress:
                self.requests.append(request)
            return _json_response(200, _site_body(), {"Content-Type": "application/json"})

    transport, client = _sync_client(
        {},
        credential=_CREDENTIAL,
        test_transport=FailingTransport(
            _routes(("PATCH", _SITE_URL, _json_response(200, _site_body(), {"Content-Type": "application/json"})))
        ),
    )
    with client:
        result = client.root_profile.set_site(
            SitePatchInput(title="once"),
            permissions=_PERMISSIONS,
            mutation_policy=_site_policy(),
        )

    assert result.receipt.outcome == "succeeded"
    assert [request.method for request in transport.requests] == ["GET", "GET"]


def test_unrelated_local_listener_loses_authority_before_patch_dispatch() -> None:
    transport, client = _sync_client(
        _routes(),
        credential=_CREDENTIAL,
        revalidate=lambda *, site_id: False,
    )

    patch = SitePatchInput(title="unchanged")
    mutation_policy = _site_policy()
    with client, pytest.raises(CatalogValidationError):
        client.root_profile.set_site(patch, permissions=_PERMISSIONS, mutation_policy=mutation_policy)

    assert [request.method for request in transport.requests] == ["GET", "GET"]


def test_async_root_service_matches_sync_wire_and_result_shapes() -> None:
    url = f"{_ORIGIN}/api/1/site/datasets.csv"
    body = b'"id";"title"\n'
    routes = _routes(("GET", url, _json_response(200, body, {"Content-Type": "text/csv"})))
    sync_transport, sync_client = _sync_client(routes)
    with sync_client:
        sync_document = sync_client.root_profile.datasets_csv()

    transport, client = _async_client(_routes(("GET", url, _json_response(200, body, {"Content-Type": "text/csv"}))))

    async def run() -> SiteDocument:
        async with client:
            return await client.root_profile.datasets_csv()

    document = asyncio.run(run())
    assert isinstance(document, SiteDocument)
    assert document.sha256
    assert [request.url for request in transport.requests] == [_SITE_URL, url]
    assert document == sync_document
    assert [request.url for request in sync_transport.requests] == [_SITE_URL, url]


def test_root_profile_wire_operations_use_the_existing_broad_capability_identity() -> None:
    assert wire.ROOT_OPERATIONS["set_site"] == "udata/api-v1.set_site"
    assert all(
        operation == wire.ROOT_OPERATION for name, operation in wire.ROOT_OPERATIONS.items() if name != "set_site"
    )
    assert next(
        operation
        for operation in declared_udata_profile().operations
        if operation.method == "root-and-effective-profile-probe"
    )


def test_root_profile_models_are_typed_and_immutable() -> None:
    profile = SiteProfile.from_payload(_site_body())
    typed_value = cast("dict[str, object]", profile.payload)
    with pytest.raises(TypeError):
        dict.__setitem__(typed_value, "title", "changed")

    assert isinstance(profile.catalog_id.value, str)
    assert isinstance(profile.to_dict(), dict)
    assert isinstance(SitePatchInput(title="x"), SitePatchInput)
    assert not issubclass(SiteProfile, NativeRecord)
    assert not issubclass(NativeRecord, SiteProfile)


def test_root_profile_model_reprs_hide_configuration_values() -> None:
    marker = "sensitive-site-configuration"
    profile = SiteProfile.from_payload(
        {
            **_site_body(),
            "configs": {"privateKey": marker},
            "portal_extension": {"clientKey": marker},
            "themes": {"header": {"title": "Public heading", "accessKey": marker}},
        }
    )
    patch = SitePatchInput(configs={"marker": marker}, settings={"marker": marker})
    result = SiteMutationResult(
        MutationReceipt(
            operation=wire.SET_SITE_OPERATION,
            outcome="succeeded",
            target=profile.catalog_id,
        ),
        profile,
    )

    assert marker not in repr(profile)
    assert marker not in repr(patch)
    assert marker not in repr(result)
    assert marker not in json.dumps(profile.to_dict())
    assert marker not in json.dumps(result.to_dict())
    assert profile.payload["themes"] == {"header": {"title": "Public heading", "accessKey": "***"}}


def test_jsonld_context_preserves_public_terms_and_redacts_credentials() -> None:
    data = {"@context": {"body": "schema:text", "header": "schema:headline", "tokenization": "schema:name"}}
    document = SiteDocument(
        endpoint="jsonld",
        media_type="application/ld+json",
        status_code=200,
        size_bytes=1,
        sha256="0" * 64,
        data={**data, "consumerKey": "fixture-value"},
    )
    assert document.to_dict()["payload"] == {**data, "consumerKey": "***"}


def test_normalize_origin_rejects_a_mount_path() -> None:
    with pytest.raises(ValueError, match="mount path"):
        UDataClientSettings(base_url=f"{_ORIGIN}/udata")


@pytest.mark.parametrize(
    "query_type",
    (SiteDatasetCatalogQuery, SiteDatasetCsvQuery, SiteReuseCsvQuery, SiteDataserviceCsvQuery),
)
def test_site_catalog_queries_require_string_sorts(query_type: type[SiteCatalogQuery]) -> None:
    with pytest.raises(ValueError, match="non-empty string"):
        query_type(sort=123)  # type: ignore[arg-type]


def _site_document() -> SiteDocument:
    return SiteDocument(
        endpoint=f"{_ORIGIN}/api/1/site/catalog",
        media_type="text/csv",
        status_code=200,
        size_bytes=4,
        sha256="0" * 64,
    )


def test_site_document_rejects_non_string_digests_and_formats() -> None:
    document = _site_document()
    with pytest.raises(ValueError, match="SHA-256"):
        replace(document, sha256=123)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="formats"):
        replace(document, format="")
    with pytest.raises(ValueError, match="formats"):
        replace(document, format=7)  # type: ignore[arg-type]


def test_site_patch_validation_paths_name_the_patch_input() -> None:
    """Patch-input errors point at udata.site_patch.*, never the site-profile path."""
    with pytest.raises(DataSluiceError, match="udata.site_patch.configs"):
        SitePatchInput(configs={"key": {1, 2}})
    with pytest.raises(DataSluiceError, match="udata.site_patch.datasets_blocs"):
        SitePatchInput(datasets_blocs=({"key": {1, 2}},))
