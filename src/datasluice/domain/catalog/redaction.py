from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from urllib.parse import unquote

REDACTED = "***"
TRUNCATED = "[TRUNCATED]"
MAX_METADATA_ENTRIES = 32
MAX_METADATA_DEPTH = 8
MAX_TEXT_LENGTH = 256
SENSITIVE_PARTS = frozenset(
    {
        "authorization",
        "authorizations",
        "credential",
        "credentials",
        "token",
        "tokens",
        "secret",
        "secrets",
        "password",
        "passwords",
        "passwd",
        "pwd",
        "cookie",
        "cookies",
        "api_key",
        "apikey",
        "private_key",
        "privatekey",
        "access_key",
        "accesskey",
        "consumer_key",
        "consumerkey",
        "client_key",
        "clientkey",
        "signature",
        "signatures",
        "body",
        "rawbody",
        "requestbody",
        "responsebody",
        "header",
        "headers",
    }
)

_WORD_BOUNDARY = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
_FIELD_SEPARATOR = re.compile(r"[^a-zA-Z0-9]+")


def normalize_record_key(key: str) -> str:
    return _FIELD_SEPARATOR.sub("_", _WORD_BOUNDARY.sub("_", unquote(key))).strip("_").lower()


def record_key_matches(normalized: str, parts: frozenset[str]) -> bool:
    name = f"_{normalized}_"
    return any(f"_{part}_" in name for part in parts)


def is_sensitive_record_key(key: str) -> bool:
    """Return whether one record key names a credential-bearing or raw-body field."""
    return record_key_matches(normalize_record_key(key), SENSITIVE_PARTS)


SENSITIVE_QUERY_KEYS = frozenset(
    {
        "access-key",
        "access_key",
        "api-key",
        "api_key",
        "apikey",
        "authorization",
        "client-key",
        "client_key",
        "consumer-key",
        "consumer_key",
        "cookie",
        "credential",
        "passwd",
        "password",
        "private-key",
        "private_key",
        "pwd",
        "secret",
        "signature",
        "token",
    }
)


def _encoded_keyword(key: str) -> str:
    return "".join(rf"(?:{re.escape(char)}|%{ord(char):02x}|%{ord(char.upper()):02x})" for char in key)


_QUERY_KEYWORDS = "|".join(_encoded_keyword(part) for part in sorted(SENSITIVE_QUERY_KEYS, key=len, reverse=True))
_SIGNATURE_KEY = _encoded_keyword("sig")
CREDENTIAL_QUERY_RE = re.compile(
    rf"(?i)(?<![^?=&;#\s])(?=[^?=&;#\s]++=[^&;#\s])"
    rf"({_SIGNATURE_KEY}|[^?=&;#\s]*?(?:{_QUERY_KEYWORDS})[^?=&;#\s]*+)=[^&;#\s]++"
)
AUTH_SCHEME_RE = re.compile(r"(?i)\b(bearer|basic)\s+[a-z0-9._~+/=-]{8,}")
USERINFO_RE = re.compile(r"(?i)(?<![\w+./-])((?:[a-z][a-z0-9+.-]*+:)?//)[^/\s?#]*@")
_SCAN_MARGIN = 64


def _output_window(value: str) -> str:
    return value[: MAX_TEXT_LENGTH + _SCAN_MARGIN]


def contains_credential_content(value: object) -> bool:
    """Return whether a string contains a credential-shaped value."""
    if not isinstance(value, str):
        return False
    if USERINFO_RE.search(value):
        return True
    window_size = MAX_TEXT_LENGTH + _SCAN_MARGIN
    step = MAX_TEXT_LENGTH
    for offset in range(0, len(value) or 1, step):
        window = value[offset : offset + window_size]
        if CREDENTIAL_QUERY_RE.search(window) or AUTH_SCHEME_RE.search(window):
            return True
    return False


def redact_string(value: str, *, bounded: bool = True) -> str:
    """Replace credential-shaped content.

    By default, limit the output to 256 characters.
    """
    scrubbed = USERINFO_RE.sub(r"\1***@", value)
    if bounded:
        scrubbed = _output_window(scrubbed)
    scrubbed = CREDENTIAL_QUERY_RE.sub(r"\1=***", scrubbed)
    scrubbed = AUTH_SCHEME_RE.sub(r"\1 ***", scrubbed)
    return scrubbed[:MAX_TEXT_LENGTH] if bounded else scrubbed


def _render_unsupported(value: object) -> str:
    try:
        rendered = repr(value)
    except Exception:
        return TRUNCATED
    return redact_string(rendered)


def _bounded_entry(value: object, *, _depth: int) -> object:
    redacted = redact_value(value, _depth=_depth)
    if redacted is None or isinstance(redacted, str | bool | int | float | Mapping | tuple | list):
        return redacted
    return _render_unsupported(redacted)


def redact_mapping(value: Mapping[str, object], *, _depth: int = 0) -> dict[str, object]:
    """Return a recursively bounded redacted copy of a metadata mapping."""
    if _depth >= MAX_METADATA_DEPTH:
        return {TRUNCATED: TRUNCATED}
    redacted: dict[str, object] = {}
    for key, nested in tuple(value.items())[:MAX_METADATA_ENTRIES]:
        if not isinstance(key, str) or not key:
            continue
        if is_sensitive_record_key(key):
            redacted[key] = REDACTED
        else:
            redacted[key] = _bounded_entry(nested, _depth=_depth + 1)
    if len(value) > MAX_METADATA_ENTRIES:
        if redacted:
            redacted.popitem()
        redacted[TRUNCATED] = TRUNCATED
    return redacted


def redact_value(value: object, *, _depth: int = 0) -> object:
    """Return a total bounded redacted representation of one value."""
    if isinstance(value, str):
        return redact_string(value)
    if isinstance(value, bytes | bytearray):
        return redact_string(bytes(value).decode("utf-8", errors="replace"))
    if value is None or isinstance(value, bool | int | float):
        return value
    if _depth >= MAX_METADATA_DEPTH:
        return TRUNCATED
    if isinstance(value, Mapping):
        return redact_mapping(value, _depth=_depth)
    if isinstance(value, Sequence):
        items = tuple(redact_value(item, _depth=_depth + 1) for item in value[:MAX_METADATA_ENTRIES])
        return (*items[:-1], TRUNCATED) if len(value) > MAX_METADATA_ENTRIES else items
    return value
