"""Canonical Paymos HMAC-SHA256 request signing, RFC 3986 query canonicalization,
raw unstripped path ID validation, dual-v1 webhook verification, RFC 9457
ProblemDetails parsing, secret redaction, and strict HTTPS/anti-SSRF guards.

Protocol specification:
- ``Authorization: HMAC-SHA256 {api_key}:{base64_signature}``
- ``X-Request-Timestamp: {unix_seconds}``
- Canonical string-to-sign:
  ``"{timestamp}\\n{UPPERCASE_METHOD}\\n{path}\\n{canonical_query}\\n{body_sha256_hex}"``
- ``body_sha256_hex`` is the lowercase hex SHA-256 of the exact body bytes, or
  the empty string ``""`` when the request has no body (never ``sha256("")``).
- Webhook header: ``X-Webhook-Signature: t={unix},v1={hex}[,v1={hex}]``
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import ipaddress
import json
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, NoReturn
from urllib.parse import quote, unquote, urlsplit

from .constants import (
    DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
    MAX_WEBHOOK_TOLERANCE_SECONDS,
    MIN_WEBHOOK_TOLERANCE_SECONDS,
    PAYMENT_KEY_PREFIXES,
    PAYOUT_KEY_PREFIXES,
    SECRET_KEY_PREFIXES,
    WEBHOOK_SECRET_PREFIX,
)

PAYMOS_TIMESTAMP_HEADER = "X-Request-Timestamp"
PAYMOS_AUTHORIZATION_SCHEME = "HMAC-SHA256"
PAYMOS_WEBHOOK_SIGNATURE_HEADER = "X-Webhook-Signature"
MAX_UNIX_TIMESTAMP = 999_999_999_999
_HTTPS_SCHEME_LEN = len("https://")
_DISALLOWED_API_KEY_PREFIXES: tuple[str, ...] = SECRET_KEY_PREFIXES + (
    WEBHOOK_SECRET_PREFIX,
)
_DISALLOWED_API_SECRET_PREFIXES: tuple[str, ...] = (
    PAYMENT_KEY_PREFIXES
    + ("pk_",)
    + PAYOUT_KEY_PREFIXES
    + ("rk_", WEBHOOK_SECRET_PREFIX)
)

# Printable ASCII (0x21..0x7E) excluding space (0x20) and colon (0x3A).
_VALID_API_KEY_RE = re.compile(r"^[!-9;-~]+$", re.ASCII)
_CONTROL_OR_C1_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")
_INVALID_PATH_RE = re.compile(r'[\x00-\x1f\x7f\s?#\\"<>{}|^`]')
_INVALID_QUERY_RE = re.compile(r"[\x00-\x1f\x7f\s#]")
_BAD_PERCENT_ESCAPE_RE = re.compile(r"%(?![0-9A-Fa-f]{2})", re.ASCII)
_ASCII_METHOD_RE = re.compile(r"^[A-Za-z]+$", re.ASCII)
# Strictly positive Unix timestamp (1..12 ASCII digits, no leading zeros).
_POSITIVE_UNIX_TS_RE = re.compile(r"^[1-9][0-9]{0,11}$", re.ASCII)
_HEX_64_RE = re.compile(r"^[0-9a-fA-F]{64}$", re.ASCII)
_FORBIDDEN_PATH_ID_CHARS = frozenset("%/\\?#;")

# Secret redaction patterns (single-pass; preserves existing [REDACTED] placeholders).
_PLACEHOLDER_PAT = r"(?P<placeholder>\[REDACTED\])"
_AUTH_HEADER_PAT = r"(?P<auth>HMAC-SHA256\s+(?!\[REDACTED\](?:[\s,;\"'\\\}\]\)]|$))[^\s,;\"'\\\}\]\)]+)"
_PREFIX_REDACT_PATTERN = r"(?<![A-Za-z0-9])(?:(?:(?:sk|rk)_(?:live|test)_|whsec_)|(?-i:sk_))[^\s,;\"'\\\}\]\)]+"
_BASE_REDACT_RE = re.compile(
    f"{_PLACEHOLDER_PAT}|{_AUTH_HEADER_PAT}|{_PREFIX_REDACT_PATTERN}",
    re.IGNORECASE,
)

# Strict HTTPS / anti-SSRF URL validation regexes and networks.
_URL_FORBIDDEN_RAW_RE = re.compile(r"[\x00-\x1f\x7f-\x9f\s\\?#]")
_PAYMENT_URL_FORBIDDEN_RAW_RE = re.compile(r"[\x00-\x1f\x7f-\x9f\s\\]")
_HTTPS_PREFIX_RE = re.compile(r"^https://", re.IGNORECASE | re.ASCII)
_BRACKETED_AUTHORITY_RE = re.compile(r"^\[([^\[\]]+)\](?::(\d{1,5}))?$", re.ASCII)
_UNBRACKETED_AUTHORITY_RE = re.compile(r"^([^:\[\]]+)(?::(\d{1,5}))?$", re.ASCII)
_CANONICAL_PORT_RE = re.compile(r"^[1-9]\d{0,4}$", re.ASCII)
_CANONICAL_OCTET_RE = re.compile(r"^(?:0|[1-9]\d{0,2})$", re.ASCII)
_DNS_LABEL_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$", re.ASCII)
_ALPHA_TLD_RE = re.compile(r"^[a-z]{2,63}$", re.ASCII)
_PUNYCODE_TLD_RE = re.compile(r"^xn--[a-z0-9](?:[a-z0-9-]{0,57}[a-z0-9])?$", re.ASCII)
_HEX_IPV4_LABEL_RE = re.compile(r"^0x[0-9a-f]+$", re.ASCII)
_OCTAL_OR_INT_LABEL_RE = re.compile(r"^[0-9]+$", re.ASCII)

_BLOCKED_HOSTNAMES = frozenset(
    {"localhost", "ip6-localhost", "ip6-loopback", "metadata.google.internal"}
)
_BLOCKED_HOSTNAME_SUFFIXES = (
    ".localhost",
    ".local",
    ".internal",
    ".home.arpa",
    ".localdomain",
    ".lan",
    ".arpa",
)

_RESTRICTED_IPV4_NETWORKS: tuple[ipaddress.IPv4Network, ...] = (
    ipaddress.IPv4Network("0.0.0.0/8"),  # RFC 1122 "this network"
    ipaddress.IPv4Network("10.0.0.0/8"),  # RFC 1918 private
    ipaddress.IPv4Network("100.64.0.0/10"),  # RFC 6598 CGNAT
    ipaddress.IPv4Network("127.0.0.0/8"),  # RFC 1122 loopback
    ipaddress.IPv4Network("169.254.0.0/16"),  # RFC 3927 link-local / cloud metadata
    ipaddress.IPv4Network("172.16.0.0/12"),  # RFC 1918 private
    ipaddress.IPv4Network("192.0.0.0/24"),  # RFC 6890 IETF protocol assignments
    ipaddress.IPv4Network("192.0.2.0/24"),  # RFC 5737 TEST-NET-1
    ipaddress.IPv4Network("192.88.99.0/24"),  # RFC 7526 6to4 relay anycast
    ipaddress.IPv4Network("192.168.0.0/16"),  # RFC 1918 private
    ipaddress.IPv4Network("198.18.0.0/15"),  # RFC 2544 benchmarking
    ipaddress.IPv4Network("198.51.100.0/24"),  # RFC 5737 TEST-NET-2
    ipaddress.IPv4Network("203.0.113.0/24"),  # RFC 5737 TEST-NET-3
    ipaddress.IPv4Network("224.0.0.0/4"),  # Multicast
    ipaddress.IPv4Network("240.0.0.0/4"),  # Reserved + broadcast
)

_IPV6_GLOBAL_UNICAST = ipaddress.IPv6Network("2000::/3")
_RESTRICTED_GLOBAL_IPV6_NETWORKS: tuple[ipaddress.IPv6Network, ...] = (
    ipaddress.IPv6Network("2001::/23"),  # IETF protocol assignments
    ipaddress.IPv6Network("2001:db8::/32"),  # RFC 3849 documentation
    ipaddress.IPv6Network("2002::/16"),  # 6to4
    ipaddress.IPv6Network("3fff::/20"),  # RFC 9637 documentation
)


class WebhookVerificationError(ValueError):
    """Raised when a Paymos webhook signature or replay window fails verification."""

    def __init__(
        self,
        message: str,
        *,
        reason: str = "invalid_signature",
        timestamp: int | None = None,
        skew_seconds: int | None = None,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.timestamp = timestamp
        self.skew_seconds = skew_seconds


class WebhookPayloadError(ValueError):
    """Raised when a verified webhook body is not a valid UTF-8 JSON object."""

    def __init__(self, message: str, *, reason: str = "invalid_payload") -> None:
        super().__init__(message)
        self.reason = reason


@dataclass(frozen=True)
class SignedRequest:
    """Result of canonical Paymos HMAC-SHA256 request signing."""

    timestamp: str
    body_hash: str
    string_to_sign: str
    signature: str
    authorization: str
    headers: Mapping[str, str]

    def __post_init__(self) -> None:
        if not isinstance(self.headers, MappingProxyType):
            object.__setattr__(self, "headers", MappingProxyType(dict(self.headers)))

    def __repr__(self) -> str:
        safe_headers = {
            redact_secrets(k): (
                "HMAC-SHA256 [REDACTED]"
                if k.lower() == "authorization"
                else redact_secrets(v)
            )
            for k, v in self.headers.items()
        }
        return (
            f"SignedRequest(timestamp={self.timestamp!r}, body_hash={self.body_hash!r}, "
            f"string_to_sign={redact_secrets(self.string_to_sign)!r}, "
            f"signature='[REDACTED]', authorization='HMAC-SHA256 [REDACTED]', "
            f"headers={safe_headers!r})"
        )


@dataclass(frozen=True)
class ParsedWebhookHeader:
    """Parsed Paymos ``X-Webhook-Signature`` header."""

    timestamp: int
    signatures: tuple[str, ...]


@dataclass(frozen=True)
class WebhookVerificationResult:
    """Structured fail-closed webhook verification result."""

    valid: bool
    reason: str | None = None
    message: str = ""
    timestamp: int | None = None
    matched_index: int | None = None
    signature_count: int = 0
    skew_seconds: int | None = None


@dataclass(frozen=True)
class ProblemDetails:
    """Parsed RFC 9457 / RFC 7807 Paymos Problem Details error payload."""

    type: str | None = None  # noqa: A003
    title: str | None = None
    status: int | None = None
    detail: str | None = None
    code: str | None = None
    field: str | None = None
    trace_id: str | None = None
    errors: tuple[dict[str, Any], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize problem details into a plain dictionary."""
        data: dict[str, Any] = {
            "type": self.type,
            "title": self.title,
            "status": self.status,
            "detail": self.detail,
            "code": self.code,
            "field": self.field,
            "errors": [dict(item) for item in self.errors],
        }
        if self.trace_id is not None:
            data["trace_id"] = self.trace_id
        return data


def reject_json_constant(token: str) -> NoReturn:
    """Reject non-standard JSON constants (``NaN``, ``Infinity``, ``-Infinity``)."""
    raise ValueError(f"Non-standard JSON constant not allowed: {token}")


def utf16_len(value: str) -> int:
    """Return the exact UTF-16 code unit length of ``value``."""
    if not isinstance(value, str):
        raise TypeError("Expected a string for UTF-16 code unit measurement.")
    return sum(2 if ord(ch) > 0xFFFF else 1 for ch in value)


def _redact_match(match: re.Match[str]) -> str:
    if match.group("placeholder") is not None:
        return "[REDACTED]"
    if match.group("auth") is not None:
        return "HMAC-SHA256 [REDACTED]"
    return "[REDACTED]"


def redact_secrets(text: str, secrets: Sequence[str] = ()) -> str:
    """Redact HMAC Authorization headers, secret tokens, and explicit secrets in a single pass."""
    if not isinstance(text, str):
        return ""
    candidates: list[str] = []
    seen_lower: set[str] = set()
    for secret in secrets:
        if not isinstance(secret, str):
            continue
        stripped = secret.strip()
        if not stripped:
            continue
        for variant in (secret, stripped):
            key = variant.lower()
            if key not in seen_lower:
                seen_lower.add(key)
                candidates.append(variant)
    if not candidates:
        return _BASE_REDACT_RE.sub(_redact_match, text)
    candidates.sort(key=len, reverse=True)
    explicit_pat = "|".join(re.escape(secret) for secret in candidates)
    combined_re = re.compile(
        f"{_PLACEHOLDER_PAT}|{_AUTH_HEADER_PAT}|{_PREFIX_REDACT_PATTERN}|(?:{explicit_pat})",
        re.IGNORECASE,
    )
    return combined_re.sub(_redact_match, text)


def redact_json_value(value: Any, secrets: Sequence[str] = ()) -> Any:
    """Recursively redact secrets from parsed JSON structures (keys and values)."""
    if isinstance(value, str):
        return redact_secrets(value, secrets)
    if isinstance(value, Mapping):
        return {
            redact_secrets(str(k), secrets): redact_json_value(v, secrets)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [redact_json_value(item, secrets) for item in value]
    if isinstance(value, tuple):
        return tuple(redact_json_value(item, secrets) for item in value)
    return value


def parse_problem_details(
    raw_body: str,
    status: int | None = None,
    *,
    secrets_to_redact: Sequence[str] = (),
) -> ProblemDetails | None:
    """Parse RFC 9457 / RFC 7807 Paymos Problem Details with strict JSON and secret redaction."""
    if not isinstance(raw_body, str) or not raw_body.strip():
        return None
    try:
        parsed = json.loads(raw_body, parse_constant=reject_json_constant)
    except (json.JSONDecodeError, ValueError, RecursionError):
        return None
    if not isinstance(parsed, dict):
        return None

    parsed = redact_json_value(parsed, secrets_to_redact)
    if not isinstance(parsed, dict):
        return None

    parsed_status = parsed.get("status")
    if status is not None and parsed_status is not None:
        if (
            isinstance(parsed_status, bool)
            or not isinstance(parsed_status, int)
            or parsed_status != status
        ):
            return None

    has_marker = any(
        isinstance(parsed.get(k), str) for k in ("type", "title", "detail", "code")
    ) or isinstance(parsed.get("errors"), list)
    if not has_marker:
        return None

    raw_errors = parsed.get("errors")
    errors: tuple[dict[str, Any], ...] = (
        tuple(dict(item) for item in raw_errors if isinstance(item, dict))
        if isinstance(raw_errors, list)
        else ()
    )
    resolved_status = (
        parsed_status
        if isinstance(parsed_status, int) and not isinstance(parsed_status, bool)
        else status
    )
    return ProblemDetails(
        type=str(parsed["type"]) if isinstance(parsed.get("type"), str) else None,
        title=str(parsed["title"]) if isinstance(parsed.get("title"), str) else None,
        status=resolved_status,
        detail=str(parsed["detail"]) if isinstance(parsed.get("detail"), str) else None,
        code=str(parsed["code"]) if isinstance(parsed.get("code"), str) else None,
        field=str(parsed["field"]) if isinstance(parsed.get("field"), str) else None,
        trace_id=(
            str(parsed["trace_id"]) if isinstance(parsed.get("trace_id"), str) else None
        ),
        errors=errors,
    )


def _encode_utf8_or_none(value: str) -> bytes | None:
    try:
        return value.encode("utf-8")
    except UnicodeEncodeError:
        return None


def _is_valid_utf8(value: str) -> bool:
    return _encode_utf8_or_none(value) is not None


def _unquote_strict_or_none(value: str) -> str | None:
    try:
        return unquote(value, errors="strict")
    except UnicodeDecodeError:
        return None


def _to_optional_request_bytes(
    body: bytes | bytearray | memoryview | str | None,
) -> bytes:
    if body is None:
        return b""
    if isinstance(body, (bytes, bytearray, memoryview)):
        return bytes(body)
    if isinstance(body, str):
        encoded = _encode_utf8_or_none(body)
        if encoded is None:
            raise ValueError("Request body string must be valid UTF-8.")
        return encoded
    raise TypeError("Request body must be bytes, bytearray, memoryview, str, or None.")


def _to_required_webhook_bytes(
    body: bytes | bytearray | memoryview | str,
) -> bytes | None:
    if isinstance(body, (bytes, bytearray, memoryview)):
        return bytes(body)
    if isinstance(body, str):
        return _encode_utf8_or_none(body)
    return None


def sha256_hex(body: bytes | bytearray | memoryview | str | None = None) -> str:
    """Return lowercase hex SHA-256 of exact body bytes, or ``""`` when empty.

    Paymos canonical request signing defines ``body_hash`` as the empty string
    for empty request bodies (never ``sha256("")``).
    """
    raw = _to_optional_request_bytes(body)
    if len(raw) == 0:
        return ""
    return hashlib.sha256(raw).hexdigest()


def encode_path_segment(value: str) -> str:
    """RFC 3986 percent-encode a single URI path segment."""
    if not isinstance(value, str):
        raise TypeError("Path segment must be a string.")
    if not _is_valid_utf8(value):
        raise ValueError("Path segment must be valid UTF-8.")
    return quote(value, safe="-._~")


def validate_path_id(value: Any, field_name: str = "id") -> str:
    """Validate a raw, unstripped Paymos resource ID before path interpolation.

    Rejects non-strings, empty strings, leading/trailing/embedded whitespace,
    non-ASCII characters, control/C1 characters, dot traversal (``.`` / ``..``),
    and reserved path/query/matrix delimiters (``%``, ``/``, ``\\``, ``?``, ``#``, ``;``).
    """
    if (
        not isinstance(value, str)
        or not value
        or not value.isascii()
        or _CONTROL_OR_C1_RE.search(value)
        or value == "."
        or ".." in value
        or any(ch.isspace() or ch in _FORBIDDEN_PATH_ID_CHARS for ch in value)
    ):
        raise ValueError(f"Parameter '{field_name}' is invalid.")
    return value


def canonicalize_query(params: Mapping[str, Any] | str | None) -> str:
    """Build a canonical Paymos query string with RFC 3986 encode-before-sort semantics.

    Percent-encodes keys and values per RFC 3986 (unreserved ``-._~`` only; literal ``+``
    becomes ``%2B``) BEFORE lexicographically sorting parameter pairs, and prepends ``?``
    whenever at least one parameter is present.
    """
    if params is None or params == "" or params == "?":
        return ""

    if isinstance(params, str):
        if not params.isascii() or _INVALID_QUERY_RE.search(params):
            raise ValueError(
                "Query string must be ASCII and must not contain '#', whitespace, "
                "or control characters."
            )
        raw_query = params[1:] if params.startswith("?") else params
        if not raw_query:
            return ""
        if "?" in raw_query:
            raise ValueError("Query string must not contain multiple '?' characters.")
        encoded_pairs: list[tuple[str, str]] = []
        for pair in raw_query.split("&"):
            if not pair:
                raise ValueError(
                    "Query string must not contain empty parameter segments."
                )
            if "=" not in pair:
                raise ValueError("Each query parameter must be formatted as key=value.")
            raw_key, raw_value = pair.split("=", 1)
            if not raw_key or not raw_value:
                raise ValueError(
                    "Query parameters must have non-empty keys and values."
                )
            if _BAD_PERCENT_ESCAPE_RE.search(raw_key) or _BAD_PERCENT_ESCAPE_RE.search(
                raw_value
            ):
                raise ValueError("Query string contains malformed percent-encoding.")
            decoded_key = _unquote_strict_or_none(raw_key)
            decoded_value = _unquote_strict_or_none(raw_value)
            if decoded_key is None or decoded_value is None:
                raise ValueError(
                    "Query string contains invalid UTF-8 percent-encoding."
                )
            if (
                not decoded_key
                or not decoded_value
                or _CONTROL_OR_C1_RE.search(decoded_key)
                or _CONTROL_OR_C1_RE.search(decoded_value)
            ):
                raise ValueError(
                    "Query parameters must not contain empty values or control characters."
                )
            encoded_pairs.append(
                (quote(decoded_key, safe="-._~"), quote(decoded_value, safe="-._~"))
            )
        encoded_pairs.sort()
        parts = [f"{ek}={ev}" for ek, ev in encoded_pairs]
        return "?" + "&".join(parts) if parts else ""

    if not isinstance(params, Mapping):
        raise TypeError("Query parameters must be a mapping, string, or None.")

    encoded_pairs = []
    for key in params:
        if not isinstance(key, str) or not key or _CONTROL_OR_C1_RE.search(key):
            raise ValueError(
                "Query parameter keys must be non-empty strings without control characters."
            )
        if not _is_valid_utf8(key):
            raise ValueError("Query parameter keys must be valid UTF-8.")
        raw = params[key]
        if raw is None:
            continue
        encoded_key = quote(key, safe="-._~")
        if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes, bytearray)):
            if len(raw) == 0:
                raise ValueError(f"Paymos query filter cannot be empty: {key}")
            for item in raw:
                if (
                    isinstance(item, bool)
                    or not isinstance(item, (str, int))
                    or str(item) == ""
                ):
                    raise ValueError(f"Invalid Paymos query filter value for: {key}")
                item_str = str(item)
                if _CONTROL_OR_C1_RE.search(item_str):
                    raise ValueError(
                        f"Query filter value contains control characters: {key}"
                    )
                if not _is_valid_utf8(item_str):
                    raise ValueError(f"Query filter value must be valid UTF-8: {key}")
                encoded_pairs.append((encoded_key, quote(item_str, safe="-._~")))
        else:
            if (
                isinstance(raw, bool)
                or not isinstance(raw, (str, int))
                or str(raw) == ""
            ):
                raise ValueError(f"Invalid Paymos query filter value for: {key}")
            raw_str = str(raw)
            if _CONTROL_OR_C1_RE.search(raw_str):
                raise ValueError(
                    f"Query filter value contains control characters: {key}"
                )
            if not _is_valid_utf8(raw_str):
                raise ValueError(f"Query filter value must be valid UTF-8: {key}")
            encoded_pairs.append((encoded_key, quote(raw_str, safe="-._~")))

    encoded_pairs.sort()
    parts = [f"{ek}={ev}" for ek, ev in encoded_pairs]
    return "?" + "&".join(parts) if parts else ""


build_query = canonicalize_query


def normalize_signing_timestamp(timestamp: int | str) -> str:
    """Validate and normalize a positive Unix timestamp for request signing."""
    if isinstance(timestamp, bool):
        raise ValueError("Request timestamp must be a positive integer Unix timestamp.")
    if isinstance(timestamp, int):
        if timestamp < 1 or timestamp > MAX_UNIX_TIMESTAMP:
            raise ValueError(
                f"Request timestamp must be a positive Unix timestamp between 1 and "
                f"{MAX_UNIX_TIMESTAMP}."
            )
        return str(timestamp)
    if isinstance(timestamp, str):
        if not _POSITIVE_UNIX_TS_RE.fullmatch(timestamp):
            raise ValueError(
                "Request timestamp must be a canonical positive integer string "
                "(1 to 12 ASCII digits, no leading zeros)."
            )
        return timestamp
    raise TypeError("Request timestamp must be an int or str.")


def validate_api_key(api_key: str) -> str:
    """Validate Paymos API key format (printable ASCII without spaces, colons, or control chars).

    Also rejects secret prefixes (``sk_live_*``, ``sk_test_*``, ``sk_*``, ``whsec_*``) so
    swapped key/secret credentials never emit a raw secret in ``Authorization: HMAC-SHA256 ...``.
    """
    if not isinstance(api_key, str) or not _VALID_API_KEY_RE.fullmatch(api_key):
        raise ValueError(
            "api_key must be a non-empty printable ASCII string without whitespace, "
            "colons, or control characters."
        )
    if api_key.lower().startswith(_DISALLOWED_API_KEY_PREFIXES):
        raise ValueError(
            "api_key must not use a secret prefix ('sk_live_', 'sk_test_', 'sk_', or 'whsec_')."
        )
    return api_key


def validate_api_secret(api_secret: str) -> str:
    """Validate Paymos API signing secret.

    Requires a non-empty valid UTF-8 string without whitespace or control characters,
    rejects API key and webhook secret prefixes (``pk_live_*``, ``pk_test_*``, ``pk_*``,
    ``rk_live_*``, ``rk_test_*``, ``rk_*``, ``whsec_*``), and rejects bare secret prefixes.
    """
    if (
        not isinstance(api_secret, str)
        or not api_secret
        or any(ch.isspace() for ch in api_secret)
        or _CONTROL_OR_C1_RE.search(api_secret)
    ):
        raise ValueError(
            "api_secret must be a non-empty string without whitespace or control characters."
        )
    lowered = api_secret.lower()
    if lowered.startswith(_DISALLOWED_API_SECRET_PREFIXES):
        raise ValueError(
            "api_secret must not use an API key or webhook secret prefix "
            "('pk_live_', 'pk_test_', 'pk_', 'rk_live_', 'rk_test_', 'rk_', or 'whsec_')."
        )
    if lowered in SECRET_KEY_PREFIXES:
        raise ValueError("api_secret must include secret material after its prefix.")
    if not _is_valid_utf8(api_secret):
        raise ValueError("api_secret must be valid UTF-8.")
    return api_secret


def validate_request_path(path: str) -> str:
    """Validate a Paymos API request path against traversal and CRLF/encoding tricks."""
    if (
        not isinstance(path, str)
        or not path.isascii()
        or not path.startswith("/")
        or path.startswith("//")
        or _INVALID_PATH_RE.search(path)
    ):
        raise ValueError(
            "Request path must be ASCII, start with a single '/', and must not contain "
            "'?', '#', '\\', whitespace, or control characters."
        )
    if _BAD_PERCENT_ESCAPE_RE.search(path):
        raise ValueError("Request path contains malformed percent-encoding.")
    for segment in path.split("/"):
        if segment in (".", ".."):
            raise ValueError(
                "Request path must not contain dot traversal segments ('.' or '..')."
            )
        decoded = _unquote_strict_or_none(segment)
        if decoded is None:
            raise ValueError("Request path contains invalid UTF-8 percent-encoding.")
        if (
            decoded in (".", "..")
            or "/" in decoded
            or "\\" in decoded
            or "\x00" in decoded
            or _CONTROL_OR_C1_RE.search(decoded)
        ):
            raise ValueError(
                "Request path contains disallowed percent-encoded traversal, separator, "
                "or control characters."
            )
    return path


def _is_restricted_ipv4(addr: ipaddress.IPv4Address) -> bool:
    return any(addr in network for network in _RESTRICTED_IPV4_NETWORKS)


def _is_restricted_ipv6(addr: ipaddress.IPv6Address) -> bool:
    if addr not in _IPV6_GLOBAL_UNICAST:
        return True
    return any(addr in network for network in _RESTRICTED_GLOBAL_IPV6_NETWORKS)


def _is_valid_icann_tld(tld: str) -> bool:
    if _ALPHA_TLD_RE.fullmatch(tld):
        return True
    if _PUNYCODE_TLD_RE.fullmatch(tld):
        try:
            decoded = tld.encode("ascii").decode("idna")
            round_tripped = decoded.encode("idna").decode("ascii").lower()
        except UnicodeError:
            return False
        if not decoded or decoded == tld or round_tripped != tld:
            return False
        return all(ch.isalpha() for ch in decoded)
    return False


def _validate_public_https_authority(
    raw_authority: str,
    parsed_host: str,
    parsed_port: int | None,
) -> bool:
    if not raw_authority or "@" in raw_authority:
        return False

    is_bracketed = False
    raw_port: str | None = None

    if raw_authority.startswith("["):
        match = _BRACKETED_AUTHORITY_RE.fullmatch(raw_authority)
        if match is None:
            return False
        raw_host = match.group(1)
        raw_port = match.group(2)
        is_bracketed = True
        if "%" in raw_host:
            return False
    else:
        if "[" in raw_authority or "]" in raw_authority:
            return False
        match = _UNBRACKETED_AUTHORITY_RE.fullmatch(raw_authority)
        if match is None:
            return False
        raw_host = match.group(1)
        raw_port = match.group(2)
        if raw_host.startswith(".") or raw_host.endswith(".") or ".." in raw_host:
            return False

    expected_port: int | None = None
    if raw_port is not None:
        if not _CANONICAL_PORT_RE.fullmatch(raw_port):
            return False
        expected_port = int(raw_port)
        if expected_port < 1 or expected_port > 65535:
            return False

    if parsed_port != expected_port:
        return False
    if not parsed_host or "%" in parsed_host:
        return False

    if is_bracketed:
        try:
            ipv6_addr = ipaddress.IPv6Address(raw_host)
        except ValueError:
            return False
        if parsed_host != raw_host.lower():
            return False
        return not _is_restricted_ipv6(ipv6_addr)

    parts = raw_host.split(".")
    if len(parts) == 4 and all(_CANONICAL_OCTET_RE.fullmatch(p) for p in parts):
        nums = [int(p) for p in parts]
        if all(0 <= n <= 255 for n in nums):
            try:
                ipv4_addr = ipaddress.IPv4Address(raw_host)
            except ValueError:
                return False
            if str(ipv4_addr) != raw_host or parsed_host != raw_host:
                return False
            return not _is_restricted_ipv4(ipv4_addr)
        return False

    dns_host = raw_host.lower()
    if dns_host != parsed_host:
        return False
    if (
        len(dns_host) > 253
        or dns_host.startswith(".")
        or dns_host.endswith(".")
        or ".." in dns_host
    ):
        return False

    labels = dns_host.split(".")
    if len(labels) < 2:
        return False
    if any(not _DNS_LABEL_RE.fullmatch(label) for label in labels):
        return False
    if (
        labels[-1].isdigit()
        or _HEX_IPV4_LABEL_RE.fullmatch(labels[-1]) is not None
        or all(
            _OCTAL_OR_INT_LABEL_RE.fullmatch(label) is not None
            or _HEX_IPV4_LABEL_RE.fullmatch(label) is not None
            for label in labels
        )
    ):
        return False
    if dns_host in _BLOCKED_HOSTNAMES or dns_host.endswith(_BLOCKED_HOSTNAME_SUFFIXES):
        return False
    return _is_valid_icann_tld(labels[-1])


def is_valid_base_url(raw_url: str) -> bool:
    """Strict anti-SSRF validator for Paymos API ``base_url``.

    Accepts only public root ``https://`` origins (default ``https://api.paymos.io``).
    Blocks cleartext HTTP, embedded userinfo/credentials, query strings, fragments,
    non-root path prefixes, CRLF/control characters, whitespace, private/loopback/
    link-local/metadata IP ranges, non-global IPv6, and localhost/internal hostnames.
    """
    if not isinstance(raw_url, str) or not raw_url:
        return False
    if not raw_url.isascii() or raw_url != raw_url.strip():
        return False
    if _URL_FORBIDDEN_RAW_RE.search(raw_url):
        return False
    if not _HTTPS_PREFIX_RE.match(raw_url):
        return False

    after_scheme = raw_url[_HTTPS_SCHEME_LEN:]
    slash_index = after_scheme.find("/")
    raw_authority = after_scheme if slash_index == -1 else after_scheme[:slash_index]
    raw_path = "" if slash_index == -1 else after_scheme[slash_index:]

    if raw_path not in ("", "/"):
        return False

    try:
        parsed = urlsplit(raw_url)
        parsed_port = parsed.port
    except ValueError:
        return False

    if parsed.scheme != "https":
        return False
    if parsed.username is not None or parsed.password is not None:
        return False
    if parsed.query != "" or parsed.fragment != "":
        return False
    if parsed.path not in ("", "/"):
        return False

    return _validate_public_https_authority(
        raw_authority,
        (parsed.hostname or "").lower(),
        parsed_port,
    )


def normalize_base_url(raw_url: str) -> str:
    """Validate and normalize a public HTTPS root origin without trailing slash.

    Raises ``ValueError`` if ``raw_url`` violates HTTPS, anti-SSRF, no-userinfo,
    no-CRLF, or root-origin rules.
    """
    if not is_valid_base_url(raw_url):
        raise ValueError(
            "Invalid base_url: must be a public root https:// URL without credentials, "
            "query, fragment, CRLF/control characters, or non-root path "
            "(defaults to https://api.paymos.io)."
        )
    parsed = urlsplit(raw_url)
    host = (parsed.hostname or "").lower()
    host_repr = f"[{host}]" if ":" in host else host
    if parsed.port is not None and parsed.port != 443:
        return f"https://{host_repr}:{parsed.port}"
    return f"https://{host_repr}"


def is_valid_payment_url(raw_url: str) -> bool:
    """Strictly validate a hosted Paymos ``payment_url`` returned by ``create_invoice``."""
    if not isinstance(raw_url, str) or not raw_url:
        return False
    if not raw_url.isascii() or raw_url != raw_url.strip():
        return False
    if _PAYMENT_URL_FORBIDDEN_RAW_RE.search(raw_url):
        return False
    if not _HTTPS_PREFIX_RE.match(raw_url):
        return False

    after_scheme = raw_url[_HTTPS_SCHEME_LEN:]
    delims = [
        idx
        for idx in (
            after_scheme.find("/"),
            after_scheme.find("?"),
            after_scheme.find("#"),
        )
        if idx != -1
    ]
    raw_authority = after_scheme if not delims else after_scheme[: min(delims)]

    try:
        parsed = urlsplit(raw_url)
        parsed_port = parsed.port
    except ValueError:
        return False

    if parsed.scheme != "https":
        return False
    if parsed.username is not None or parsed.password is not None:
        return False

    return _validate_public_https_authority(
        raw_authority,
        (parsed.hostname or "").lower(),
        parsed_port,
    )


def _normalize_query(query: str | Mapping[str, Any] | None) -> str:
    if query is None or query == "" or query == "?":
        return ""
    if isinstance(query, Mapping):
        return canonicalize_query(query)
    if isinstance(query, str):
        if not query.isascii() or _INVALID_QUERY_RE.search(query):
            raise ValueError(
                "Request query must be ASCII and must not contain '#', whitespace, "
                "or control characters."
            )
        raw_q = query[1:] if query.startswith("?") else query
        if "?" in raw_q:
            raise ValueError("Request query must not contain multiple '?' characters.")
        if _BAD_PERCENT_ESCAPE_RE.search(raw_q):
            raise ValueError("Request query contains malformed percent-encoding.")
        return f"?{raw_q}" if raw_q else ""
    raise TypeError("Request query must be a string, mapping, or None.")


def string_to_sign(
    timestamp: int | str,
    method: str,
    path: str,
    query: str | Mapping[str, Any] | None = "",
    body: bytes | bytearray | memoryview | str | None = "",
) -> str:
    """Build the canonical Paymos string-to-sign."""
    ts_str = normalize_signing_timestamp(timestamp)
    if not isinstance(method, str) or not _ASCII_METHOD_RE.fullmatch(method):
        raise ValueError("HTTP method must be a non-empty ASCII alphabetic token.")
    upper_method = method.upper()
    clean_path = validate_request_path(path)
    query_str = _normalize_query(query)
    body_hash = sha256_hex(body)
    return f"{ts_str}\n{upper_method}\n{clean_path}\n{query_str}\n{body_hash}"


def sign(secret: str, value: str) -> str:
    """Compute base64-encoded HMAC-SHA256 digest of ``value`` using ``secret``."""
    clean_secret = validate_api_secret(secret)
    if not isinstance(value, str):
        raise TypeError("Signing input value must be a string.")
    value_bytes = _encode_utf8_or_none(value)
    if value_bytes is None:
        raise ValueError("Signing input value must be valid UTF-8.")
    digest = hmac.new(
        clean_secret.encode("utf-8"), value_bytes, hashlib.sha256
    ).digest()
    return base64.b64encode(digest).decode("ascii")


def sign_request(
    api_key: str,
    api_secret: str,
    timestamp: int | str,
    method: str,
    path: str,
    query: str | Mapping[str, Any] | None = "",
    body: bytes | bytearray | memoryview | str | None = "",
) -> SignedRequest:
    """Compute canonical Paymos HMAC-SHA256 request signing headers.

    Canonical string-to-sign:
        ``"{timestamp}\\n{METHOD}\\n{path}\\n{canonical_query}\\n{body_sha256_hex}"``
    Authorization header:
        ``"HMAC-SHA256 {api_key}:{base64_signature}"``
    """
    clean_key = validate_api_key(api_key)
    clean_secret = validate_api_secret(api_secret)
    ts_str = normalize_signing_timestamp(timestamp)

    if not isinstance(method, str) or not _ASCII_METHOD_RE.fullmatch(method):
        raise ValueError("HTTP method must be a non-empty ASCII alphabetic token.")
    upper_method = method.upper()
    clean_path = validate_request_path(path)
    query_str = _normalize_query(query)
    body_hash = sha256_hex(body)
    canonical = f"{ts_str}\n{upper_method}\n{clean_path}\n{query_str}\n{body_hash}"
    digest = hmac.new(
        clean_secret.encode("utf-8"),
        canonical.encode("utf-8"),
        hashlib.sha256,
    ).digest()
    signature = base64.b64encode(digest).decode("ascii")
    authorization = f"{PAYMOS_AUTHORIZATION_SCHEME} {clean_key}:{signature}"
    headers = MappingProxyType(
        {
            "Authorization": authorization,
            PAYMOS_TIMESTAMP_HEADER: ts_str,
        }
    )
    return SignedRequest(
        timestamp=ts_str,
        body_hash=body_hash,
        string_to_sign=canonical,
        signature=signature,
        authorization=authorization,
        headers=headers,
    )


def authorization_header(
    api_key: str,
    api_secret: str,
    timestamp: int | str,
    method: str,
    path: str,
    query: str | Mapping[str, Any] | None = "",
    body: bytes | bytearray | memoryview | str | None = "",
) -> str:
    """Compute the canonical ``Authorization: HMAC-SHA256 {api_key}:{signature}`` value."""
    return sign_request(
        api_key=api_key,
        api_secret=api_secret,
        timestamp=timestamp,
        method=method,
        path=path,
        query=query,
        body=body,
    ).authorization


def parse_webhook_signature_header(header: str | None) -> ParsedWebhookHeader | None:
    """Strictly parse a Paymos ``X-Webhook-Signature`` header (``t={unix},v1={hex}[,v1={hex}]``).

    Supports dual-``v1=`` secret rotation and fails closed (returning ``None``) on:
    - missing, empty, or control-character/CRLF-containing headers
    - empty comma segments or segments missing ``=``
    - duplicate, zero, negative, non-ASCII, >12-digit, or leading-zero ``t=`` values
    - any ``v1=`` entry that is not exactly 64 hexadecimal characters
    - missing ``t=`` or missing ``v1=``
    """
    if (
        not isinstance(header, str)
        or not header
        or not header.isascii()
        or _CONTROL_OR_C1_RE.search(header)
    ):
        return None

    timestamp: int | None = None
    timestamp_count = 0
    signatures: list[str] = []

    for raw_part in header.split(","):
        if not raw_part:
            return None
        key, sep, value = raw_part.partition("=")
        if not sep or not key or not value:
            return None
        if any(ch.isspace() for ch in key) or any(ch.isspace() for ch in value):
            return None

        if key == "t":
            timestamp_count += 1
            if timestamp_count > 1:
                return None
            if not _POSITIVE_UNIX_TS_RE.fullmatch(value):
                return None
            try:
                parsed_ts = int(value)
            except ValueError:
                return None
            if parsed_ts < 1 or parsed_ts > MAX_UNIX_TIMESTAMP:
                return None
            timestamp = parsed_ts
        elif key == "v1":
            if not _HEX_64_RE.fullmatch(value):
                return None
            signatures.append(value)

    if timestamp is None or timestamp_count != 1 or not signatures:
        return None

    return ParsedWebhookHeader(timestamp=timestamp, signatures=tuple(signatures))


def sign_webhook_payload(
    secret: str,
    timestamp: int,
    raw_body: bytes | bytearray | memoryview | str,
) -> str:
    """Compute lowercase hex HMAC-SHA256 webhook signature over ``{timestamp}.{raw_body}``."""
    if not isinstance(secret, str) or not secret.strip():
        raise ValueError("Webhook secret must be a non-empty string.")
    secret_bytes = _encode_utf8_or_none(secret)
    if secret_bytes is None:
        raise ValueError("Webhook secret must be valid UTF-8.")
    if (
        isinstance(timestamp, bool)
        or not isinstance(timestamp, int)
        or timestamp < 1
        or timestamp > MAX_UNIX_TIMESTAMP
    ):
        raise ValueError(
            f"Webhook timestamp must be a positive Unix timestamp between 1 and "
            f"{MAX_UNIX_TIMESTAMP}."
        )
    if not isinstance(raw_body, (bytes, bytearray, memoryview, str)):
        raise TypeError("raw_body must be bytes, bytearray, memoryview, or str.")
    raw_bytes = _to_required_webhook_bytes(raw_body)
    if raw_bytes is None:
        raise ValueError("raw_body string must be valid UTF-8.")

    payload = f"{timestamp}.".encode("ascii") + raw_bytes
    return hmac.new(secret_bytes, payload, hashlib.sha256).hexdigest()


def build_webhook_signature_header(
    secret: str,
    timestamp: int,
    raw_body: bytes | bytearray | memoryview | str,
    *,
    secondary_secret: str | None = None,
) -> str:
    """Build a Paymos ``X-Webhook-Signature`` header (with optional dual-``v1=`` rotation)."""
    primary = sign_webhook_payload(secret, timestamp, raw_body)
    parts = [f"t={timestamp}", f"v1={primary}"]
    if secondary_secret is not None and secondary_secret.strip():
        secondary = sign_webhook_payload(secondary_secret, timestamp, raw_body)
        parts.append(f"v1={secondary}")
    return ",".join(parts)


def verify_webhook_signature_detailed(
    raw_body: bytes | bytearray | memoryview | str,
    signature_header: str | None,
    secret: str | None,
    *,
    tolerance_seconds: int = DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
    now_seconds: int | None = None,
) -> WebhookVerificationResult:
    """Verify a Paymos ``X-Webhook-Signature`` header fail-closed over exact raw body bytes."""
    if not isinstance(secret, str) or not secret.strip():
        return WebhookVerificationResult(
            valid=False,
            reason="empty_secret",
            message="Webhook signing secret is not configured.",
        )
    try:
        secret_bytes = secret.encode("utf-8")
    except UnicodeEncodeError:
        return WebhookVerificationResult(
            valid=False,
            reason="invalid_secret",
            message="Webhook signing secret is invalid.",
        )

    if (
        isinstance(tolerance_seconds, bool)
        or not isinstance(tolerance_seconds, int)
        or tolerance_seconds < MIN_WEBHOOK_TOLERANCE_SECONDS
        or tolerance_seconds > MAX_WEBHOOK_TOLERANCE_SECONDS
    ):
        return WebhookVerificationResult(
            valid=False,
            reason="invalid_tolerance",
            message=(
                f"Webhook tolerance must be an integer between "
                f"{MIN_WEBHOOK_TOLERANCE_SECONDS} and {MAX_WEBHOOK_TOLERANCE_SECONDS} seconds."
            ),
        )

    if now_seconds is None:
        current = int(time.time())
    else:
        if (
            isinstance(now_seconds, bool)
            or not isinstance(now_seconds, int)
            or now_seconds < 1
            or now_seconds > MAX_UNIX_TIMESTAMP
        ):
            return WebhookVerificationResult(
                valid=False,
                reason="invalid_timestamp",
                message="Reference Unix timestamp must be a positive integer.",
            )
        current = now_seconds

    raw_bytes = _to_required_webhook_bytes(raw_body)
    if raw_bytes is None:
        return WebhookVerificationResult(
            valid=False,
            reason="invalid_body",
            message="Webhook body must be bytes or valid UTF-8 string.",
        )

    if signature_header is None or (
        isinstance(signature_header, str) and not signature_header.strip()
    ):
        return WebhookVerificationResult(
            valid=False,
            reason="missing_signature",
            message=f"Missing {PAYMOS_WEBHOOK_SIGNATURE_HEADER} header.",
        )

    parsed = parse_webhook_signature_header(signature_header)
    if parsed is None:
        return WebhookVerificationResult(
            valid=False,
            reason="malformed_header",
            message=f"Malformed {PAYMOS_WEBHOOK_SIGNATURE_HEADER} header.",
        )

    skew = abs(current - parsed.timestamp)
    if skew > tolerance_seconds:
        return WebhookVerificationResult(
            valid=False,
            reason="timestamp_skew",
            message="Webhook timestamp is outside the allowed replay window.",
            timestamp=parsed.timestamp,
            signature_count=len(parsed.signatures),
            skew_seconds=skew,
        )

    payload = f"{parsed.timestamp}.".encode("ascii") + raw_bytes
    expected_digest = hmac.new(secret_bytes, payload, hashlib.sha256).digest()

    matched_index: int | None = None
    for idx, candidate_hex in enumerate(parsed.signatures):
        candidate_bytes = bytes.fromhex(candidate_hex)
        if len(candidate_bytes) == len(expected_digest) and hmac.compare_digest(
            candidate_bytes, expected_digest
        ):
            if matched_index is None:
                matched_index = idx

    if matched_index is not None:
        return WebhookVerificationResult(
            valid=True,
            timestamp=parsed.timestamp,
            matched_index=matched_index,
            signature_count=len(parsed.signatures),
            skew_seconds=skew,
        )

    return WebhookVerificationResult(
        valid=False,
        reason="signature_mismatch",
        message="Webhook signature does not match payload.",
        timestamp=parsed.timestamp,
        signature_count=len(parsed.signatures),
        skew_seconds=skew,
    )


def verify_webhook_signature(
    raw_body: bytes | bytearray | memoryview | str,
    signature_header: str | None,
    secret: str | None,
    *,
    tolerance_seconds: int = DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
    now_seconds: int | None = None,
) -> bool:
    """Return ``True`` iff the Paymos ``X-Webhook-Signature`` header is valid."""
    return verify_webhook_signature_detailed(
        raw_body,
        signature_header,
        secret,
        tolerance_seconds=tolerance_seconds,
        now_seconds=now_seconds,
    ).valid


class WebhookVerifier:
    """Fail-closed verifier and JSON event parser for Paymos webhooks."""

    DEFAULT_TOLERANCE_SECONDS = DEFAULT_WEBHOOK_TOLERANCE_SECONDS

    @classmethod
    def verify(
        cls,
        raw_body: bytes | bytearray | memoryview | str,
        signature_header: str | None,
        secret: str | None,
        *,
        tolerance_seconds: int = DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
        now_seconds: int | None = None,
    ) -> bool:
        """Verify ``X-Webhook-Signature`` with dual-``v1`` support and replay tolerance."""
        return verify_webhook_signature(
            raw_body,
            signature_header,
            secret,
            tolerance_seconds=tolerance_seconds,
            now_seconds=now_seconds,
        )

    @classmethod
    def verify_detailed(
        cls,
        raw_body: bytes | bytearray | memoryview | str,
        signature_header: str | None,
        secret: str | None,
        *,
        tolerance_seconds: int = DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
        now_seconds: int | None = None,
    ) -> WebhookVerificationResult:
        """Return a structured fail-closed :class:`WebhookVerificationResult`."""
        return verify_webhook_signature_detailed(
            raw_body,
            signature_header,
            secret,
            tolerance_seconds=tolerance_seconds,
            now_seconds=now_seconds,
        )

    @classmethod
    def construct_event(
        cls,
        raw_body: bytes | bytearray | memoryview | str,
        signature_header: str | None,
        secret: str | None,
        *,
        tolerance_seconds: int = DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
        now_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Verify ``X-Webhook-Signature`` over raw bytes and parse the JSON event object.

        Raises :class:`WebhookVerificationError` on invalid/missing/stale signature
        or secret, and :class:`WebhookPayloadError` on invalid UTF-8 or non-object JSON.
        """
        result = verify_webhook_signature_detailed(
            raw_body,
            signature_header,
            secret,
            tolerance_seconds=tolerance_seconds,
            now_seconds=now_seconds,
        )
        if not result.valid:
            raise WebhookVerificationError(
                result.message or "Invalid Paymos webhook signature.",
                reason=result.reason or "invalid_signature",
                timestamp=result.timestamp,
                skew_seconds=result.skew_seconds,
            )

        raw_bytes = _to_required_webhook_bytes(raw_body)
        if raw_bytes is None:
            raise WebhookPayloadError(
                "Webhook body must be bytes or valid UTF-8.",
                reason="invalid_body",
            )

        body_text: str | None = None
        try:
            body_text = raw_bytes.decode("utf-8", errors="strict")
        except UnicodeDecodeError:
            body_text = None
        if body_text is None:
            raise WebhookPayloadError(
                "Webhook body must be valid UTF-8.",
                reason="invalid_utf8",
            )

        json_text = body_text[1:] if body_text.startswith("\ufeff") else body_text
        json_ok = True
        event: Any = None
        try:
            event = json.loads(json_text, parse_constant=reject_json_constant)
        except (json.JSONDecodeError, ValueError, RecursionError):
            json_ok = False
        if not json_ok:
            raise WebhookPayloadError(
                "Webhook body must be valid JSON.",
                reason="invalid_json",
            )

        if not isinstance(event, dict):
            raise WebhookPayloadError(
                "Webhook payload must be a JSON object.",
                reason="invalid_payload",
            )

        return event
