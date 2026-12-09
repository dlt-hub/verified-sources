"""Synchronous requests.Session client for the Paymos Merchant API (/v1/*).

Provides:
- Canonical HMAC-SHA256 request signing via :func:`~dlt_paymos.signing.sign_request`
- Strict HTTPS-only public origin validation (no cleartext HTTP, no SSRF, no redirects)
- Strict Payment (``pk_*``) vs Payout (``rk_*``) key-scope guards failing closed with
  :class:`PaymosScopeError` before any HTTP request is issued
- Safe idempotent-only 5xx/transport retries and Retry-After-capped 429 retries
- Strict JSON decoding rejecting ``NaN``/``Infinity`` constants
- RFC 9457 Problem Details error hierarchy with automatic secret redaction
"""

from __future__ import annotations

import json
import math
import re
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import timezone
from email.utils import parsedate_to_datetime
from typing import Any, Literal
from urllib.parse import urlsplit

from dlt.sources.helpers import requests

from .constants import (
    DEFAULT_BASE_DELAY_SECONDS,
    DEFAULT_MAX_PAGES,
    DEFAULT_MAX_RETRIES,
    DEFAULT_PAGE_LIMIT,
    DEFAULT_TIMEOUT_SECONDS,
    INVOICE_STATUSES,
    MAX_PAGE_LIMIT,
    MAX_PARSED_RETRY_AFTER_SECONDS,
    MAX_RESPONSE_BYTES,
    MAX_RETRY_DELAY_SECONDS,
    MAX_TIMEOUT_SECONDS,
    MIN_PAGE_LIMIT,
    MIN_TIMEOUT_SECONDS,
    PAYMENT_CHANNEL_STATUSES,
    PAYMENT_KEY_PREFIXES,
    PAYMOS_BASE_URL,
    PAYOUT_KEY_PREFIXES,
    USER_AGENT,
)
from .signing import (
    PAYMOS_TIMESTAMP_HEADER,
    ProblemDetails,
    _is_valid_utf8,
    canonicalize_query,
    encode_path_segment,
    normalize_base_url,
    parse_problem_details,
    redact_json_value,
    redact_secrets,
    reject_json_constant,
    sign_request,
    validate_api_key,
    validate_api_secret,
    validate_path_id,
    validate_request_path,
)

KeyScope = Literal["payment", "payout", "none"]

_INVOICE_STATUS_SET = frozenset(INVOICE_STATUSES)
_CHANNEL_STATUS_SET = frozenset(PAYMENT_CHANNEL_STATUSES)
_ASCII_METHOD_RE = re.compile(r"^[A-Za-z]+$", re.ASCII)
_CONTROL_OR_C1_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")
_RESPONSE_CHUNK_SIZE = 65_536


class PaymosError(Exception):
    """Base exception for all dlt-paymos errors."""


class PaymosConfigurationError(PaymosError):
    """Raised when credentials, base URL, settings, or API call parameters are invalid."""


class PaymosScopeError(PaymosConfigurationError):
    """Raised when a Payment key (``pk_*``) or Payout key (``rk_*``) violates scope boundaries."""


def parse_retry_after_seconds(
    headers: Mapping[str, str],
    *,
    now: float | None = None,
) -> float | None:
    """Parse HTTP ``Retry-After`` (delta-seconds or HTTP-date) into non-negative seconds."""
    value: str | None = None
    for key, raw in headers.items():
        if key.lower() == "retry-after":
            value = str(raw).strip()
            break
    if not value:
        return None
    if value.isascii() and value.isdigit():
        significant = value.lstrip("0") or "0"
        if len(significant) > 10:
            return MAX_PARSED_RETRY_AFTER_SECONDS
        try:
            return min(float(int(significant)), MAX_PARSED_RETRY_AFTER_SECONDS)
        except (ValueError, OverflowError):
            return None
    try:
        dt = parsedate_to_datetime(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        now_ts = time.time() if now is None else float(now)
        delta = max(0.0, dt.timestamp() - now_ts)
        return min(delta, MAX_PARSED_RETRY_AFTER_SECONDS)
    except (TypeError, ValueError, OverflowError):
        return None


class PaymosApiError(PaymosError):
    """Represents a non-2xx HTTP response returned by the Paymos Merchant API.

    Automatically parses RFC 9457 :class:`~dlt_paymos.signing.ProblemDetails`
    (``type``, ``title``, ``status``, ``detail``, ``code``, ``field``, ``errors``)
    and redacts all secret values.
    """

    def __init__(
        self,
        status: int,
        raw_body: str,
        headers: Mapping[str, str] | None = None,
        *,
        secrets_to_redact: Sequence[str] = (),
    ) -> None:
        self.status = status
        raw_text = raw_body if isinstance(raw_body, str) else ""
        self.headers: dict[str, str] = {
            redact_secrets(str(k).lower(), secrets_to_redact): redact_secrets(
                str(v), secrets_to_redact
            )
            for k, v in (headers or {}).items()
            if str(k).lower() != "authorization"
        }

        # Decode JSON BEFORE redaction so JSON unicode escapes (e.g. \u0073k_live_...)
        # are decoded and recursively redacted across both parsed fields and raw_body.
        parsed_raw_json: Any = None
        if raw_text.strip():
            try:
                parsed_raw_json = json.loads(
                    raw_text, parse_constant=reject_json_constant
                )
            except (json.JSONDecodeError, ValueError, RecursionError):
                parsed_raw_json = None

        if parsed_raw_json is not None:
            redacted_json = redact_json_value(parsed_raw_json, secrets_to_redact)
            safe_body = redact_secrets(
                json.dumps(redacted_json, separators=(",", ":"), ensure_ascii=False),
                secrets_to_redact,
            )
        else:
            safe_body = redact_secrets(raw_text, secrets_to_redact)

        self.raw_body = safe_body
        self.problem: ProblemDetails | None = parse_problem_details(
            safe_body,
            status=status,
            secrets_to_redact=secrets_to_redact,
        )

        self.problem_type: str | None = self.problem.type if self.problem else None
        self.title: str | None = self.problem.title if self.problem else None
        self.detail: str | None = self.problem.detail if self.problem else None
        self.code: str | None = self.problem.code if self.problem else None
        self.field: str | None = self.problem.field if self.problem else None
        self.trace_id: str | None = self.problem.trace_id if self.problem else None
        self.errors: tuple[dict[str, Any], ...] = (
            self.problem.errors if self.problem else ()
        )

        summary = self.detail or self.title or self.code or f"HTTP {status}"
        message = f"Paymos API {status}"
        if self.code:
            message += f" ({self.code})"
        message += f": {summary}"
        super().__init__(redact_secrets(message, secrets_to_redact))

    @property
    def retry_after_seconds(self) -> int | None:
        """Parsed ``Retry-After`` header rounded up to whole seconds, if present."""
        seconds = parse_retry_after_seconds(self.headers)
        return None if seconds is None else math.ceil(seconds)


class PaymosValidationError(PaymosApiError):
    """HTTP 400 Bad Request returned by the Paymos API."""


class PaymosAuthenticationError(PaymosApiError):
    """HTTP 401 Unauthorized returned by the Paymos API."""


class PaymosPermissionError(PaymosAuthenticationError):
    """HTTP 403 Forbidden returned by the Paymos API."""


class PaymosNotFoundError(PaymosApiError):
    """HTTP 404 Not Found returned by the Paymos API."""


class PaymosConflictError(PaymosApiError):
    """HTTP 409 Conflict returned by the Paymos API."""


class PaymosGoneError(PaymosApiError):
    """HTTP 410 Gone returned by the Paymos API."""


class PaymosRateLimitError(PaymosApiError):
    """HTTP 429 Too Many Requests returned by the Paymos API."""


class PaymosServerError(PaymosApiError):
    """HTTP 5xx server error returned by the Paymos API."""


class PaymosUnavailableError(PaymosServerError):
    """HTTP 503 Service Unavailable returned by the Paymos API."""


_STATUS_ERROR_MAP: dict[int, type[PaymosApiError]] = {
    400: PaymosValidationError,
    401: PaymosAuthenticationError,
    403: PaymosPermissionError,
    404: PaymosNotFoundError,
    409: PaymosConflictError,
    410: PaymosGoneError,
    429: PaymosRateLimitError,
    503: PaymosUnavailableError,
}


def build_api_error(
    status: int,
    raw_body: str,
    headers: Mapping[str, str] | None = None,
    *,
    secrets_to_redact: Sequence[str] = (),
) -> PaymosApiError:
    """Instantiate the most specific :class:`PaymosApiError` subclass for an HTTP status."""
    error_cls = _STATUS_ERROR_MAP.get(
        status,
        PaymosServerError if status >= 500 else PaymosApiError,
    )
    return error_cls(status, raw_body, headers, secrets_to_redact=secrets_to_redact)


def _require_path_id(value: Any, field_name: str) -> str:
    error_msg: str | None = None
    try:
        return validate_path_id(value, field_name)
    except ValueError as exc:
        error_msg = str(exc)
    raise PaymosConfigurationError(error_msg)


def _optional_str_filter(value: Any, field_name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise PaymosConfigurationError(f"Parameter '{field_name}' must be a string.")
    if "\x00" in value or _CONTROL_OR_C1_RE.search(value):
        raise PaymosConfigurationError(
            f"Parameter '{field_name}' must not contain control characters."
        )
    stripped = value.strip()
    if not stripped:
        raise PaymosConfigurationError(f"Parameter '{field_name}' cannot be empty.")
    return stripped


def _validate_limit(limit: int | None) -> int | None:
    if limit is None:
        return None
    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or limit < MIN_PAGE_LIMIT
        or limit > MAX_PAGE_LIMIT
    ):
        raise PaymosConfigurationError(
            f"Parameter 'limit' must be an integer between {MIN_PAGE_LIMIT} and {MAX_PAGE_LIMIT}."
        )
    return limit


def _parse_status_filter(
    status: Any, allowed: frozenset[str] | None
) -> str | list[str]:
    statuses: list[str]
    if isinstance(status, str):
        if "\x00" in status or _CONTROL_OR_C1_RE.search(status) or not status.strip():
            raise PaymosConfigurationError(
                "Parameter 'status' must be a non-empty string."
            )
        statuses = [status.strip()]
    elif isinstance(status, Sequence) and not isinstance(status, (bytes, bytearray)):
        if len(status) == 0:
            raise PaymosConfigurationError("Parameter 'status' cannot be empty.")
        statuses = []
        seen: set[str] = set()
        for item in status:
            if (
                not isinstance(item, str)
                or "\x00" in item
                or _CONTROL_OR_C1_RE.search(item)
                or not item.strip()
            ):
                raise PaymosConfigurationError(
                    "Each item in 'status' must be a non-empty string."
                )
            clean_item = item.strip()
            if clean_item in seen:
                raise PaymosConfigurationError(
                    f"Duplicate status filter: '{clean_item}'."
                )
            seen.add(clean_item)
            statuses.append(clean_item)
    else:
        raise PaymosConfigurationError(
            "Parameter 'status' must be a string or sequence of strings."
        )

    if allowed is not None:
        invalid = [s for s in statuses if s not in allowed]
        if invalid:
            raise PaymosConfigurationError(
                f"Invalid status filter(s): {', '.join(invalid)}."
            )
    return statuses[0] if len(statuses) == 1 else statuses


def _is_idempotent_http_method(method: str) -> bool:
    return method in {"GET", "HEAD", "OPTIONS"}


def _is_content_decoding_error(exc: BaseException) -> bool:
    return any(cls.__name__ == "ContentDecodingError" for cls in type(exc).__mro__)


def _is_payment_key(api_key: str) -> bool:
    return any(
        api_key.startswith(prefix) and len(api_key) > len(prefix)
        for prefix in PAYMENT_KEY_PREFIXES
    )


def _is_payout_key(api_key: str) -> bool:
    return any(
        api_key.startswith(prefix) and len(api_key) > len(prefix)
        for prefix in PAYOUT_KEY_PREFIXES
    )


def _key_environment(api_key: str | None) -> Literal["live", "test"] | None:
    if not api_key:
        return None
    lowered = api_key.lower()
    if lowered.startswith(("pk_live_", "rk_live_")) and len(lowered) > len("pk_live_"):
        return "live"
    if lowered.startswith(("pk_test_", "rk_test_")) and len(lowered) > len("pk_test_"):
        return "test"
    return None


def _secret_environment(api_secret: str | None) -> Literal["live", "test"] | None:
    if not api_secret:
        return None
    lowered = api_secret.lower()
    if lowered.startswith("sk_live_") and len(lowered) > len("sk_live_"):
        return "live"
    if lowered.startswith("sk_test_") and len(lowered) > len("sk_test_"):
        return "test"
    return None


def _validate_pair_environment(
    api_key: str | None,
    api_secret: str | None,
    *,
    pair_label: str,
) -> Literal["live", "test"] | None:
    key_env = _key_environment(api_key)
    secret_env = _secret_environment(api_secret)
    if key_env is not None and secret_env is not None and key_env != secret_env:
        raise PaymosScopeError(
            f"{pair_label} key ({key_env}) and secret ({secret_env}) belong to different "
            f"Paymos environments; do not mix live and test credentials."
        )
    return key_env or secret_env


def _validate_page_items(
    page: Mapping[str, Any], entity_label: str
) -> list[dict[str, Any]]:
    items = page.get("items")
    if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
        raise PaymosError(f"Paymos API returned malformed {entity_label} items.")
    return items


def _validate_response_next_cursor(raw_next: Any) -> str | None:
    if raw_next is None or raw_next == "":
        return None
    if (
        not isinstance(raw_next, str)
        or "\x00" in raw_next
        or _CONTROL_OR_C1_RE.search(raw_next)
        or any(ch.isspace() for ch in raw_next)
        or not _is_valid_utf8(raw_next)
    ):
        raise PaymosError("Paymos API returned an invalid pagination cursor.")
    return raw_next


class PaymosClient:
    """Canonical HMAC-SHA256 client for the Paymos Merchant API (``/v1/*``).

    Enforces Paymos's strict key-scope boundaries locally before any HTTP call:
    - Payment endpoints (invoices, payment channels, channel deposits) require a
      Payment API key (``pk_live_*`` or ``pk_test_*``).
    - Payout endpoints (balances, withdrawals) require a Payout API key
      (``rk_live_*`` or ``rk_test_*``).

    Uses ``https://api.paymos.io`` for both Sandbox (``pk_test_*`` / ``rk_test_*``)
    and Production (``pk_live_*`` / ``rk_live_*``), with ``verify=True`` and
    ``allow_redirects=False`` over :class:`requests.Session`.
    """

    def __init__(
        self,
        api_key: str | None = None,
        api_secret: str | None = None,
        *,
        project_id: str | None = None,
        payout_api_key: str | None = None,
        payout_api_secret: str | None = None,
        base_url: str = PAYMOS_BASE_URL,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_MAX_RETRIES,
        base_delay_seconds: float = DEFAULT_BASE_DELAY_SECONDS,
        session: requests.Session | None = None,
        clock: Callable[[], float] | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        self._api_key = self._validate_optional_key(api_key, "api_key")
        self._api_secret = self._validate_optional_secret(api_secret, "api_secret")
        self._payout_api_key = self._validate_optional_key(
            payout_api_key, "payout_api_key"
        )
        self._payout_api_secret = self._validate_optional_secret(
            payout_api_secret,
            "payout_api_secret",
        )
        self._validate_credential_environments()

        base_url_error: str | None = None
        try:
            self.base_url = normalize_base_url(base_url)
        except ValueError as exc:
            base_url_error = redact_secrets(str(exc), self._collect_secrets())
        if base_url_error is not None:
            raise PaymosConfigurationError(base_url_error)
        self._base_origin = urlsplit(self.base_url)

        if project_id is None:
            self.project_id: str | None = None
        else:
            if not isinstance(project_id, str):
                raise PaymosConfigurationError("project_id must be a string or None.")
            if "\x00" in project_id or _CONTROL_OR_C1_RE.search(project_id):
                raise PaymosConfigurationError(
                    "project_id must not contain control characters."
                )
            stripped_project = project_id.strip()
            if not stripped_project:
                raise PaymosConfigurationError(
                    "project_id cannot be empty when provided."
                )
            self.project_id = stripped_project

        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds)
            or timeout_seconds < MIN_TIMEOUT_SECONDS
            or timeout_seconds > MAX_TIMEOUT_SECONDS
        ):
            raise PaymosConfigurationError(
                f"timeout_seconds must be a finite number between "
                f"{MIN_TIMEOUT_SECONDS} and {MAX_TIMEOUT_SECONDS}."
            )
        if (
            isinstance(max_retries, bool)
            or not isinstance(max_retries, int)
            or max_retries < 0
        ):
            raise PaymosConfigurationError(
                "max_retries must be a non-negative integer."
            )
        if (
            isinstance(base_delay_seconds, bool)
            or not isinstance(base_delay_seconds, (int, float))
            or not math.isfinite(base_delay_seconds)
            or base_delay_seconds < 0
        ):
            raise PaymosConfigurationError(
                "base_delay_seconds must be a non-negative finite number."
            )

        self.timeout_seconds = float(timeout_seconds)
        self.max_retries = max_retries
        self.base_delay_seconds = float(base_delay_seconds)
        self._clock: Callable[[], float] = clock if clock is not None else time.time
        self._sleep: Callable[[float], None] = (
            sleep if sleep is not None else time.sleep
        )
        if session is None:
            self._session = requests.Session(
                timeout=self.timeout_seconds,
                raise_for_status=False,
            )
            self._session.trust_env = False
            self._owns_session = True
        else:
            self._session = session
            self._owns_session = False

    @staticmethod
    def _validate_optional_key(value: str | None, field_name: str) -> str | None:
        if value is None:
            return None
        error_msg: str | None = None
        try:
            return validate_api_key(value)
        except ValueError as exc:
            error_msg = redact_secrets(
                str(exc), (value,) if isinstance(value, str) else ()
            )
        raise PaymosConfigurationError(f"Invalid {field_name}: {error_msg}")

    @staticmethod
    def _validate_optional_secret(value: str | None, field_name: str) -> str | None:
        if value is None:
            return None
        error_msg: str | None = None
        try:
            return validate_api_secret(value)
        except ValueError as exc:
            error_msg = redact_secrets(
                str(exc), (value,) if isinstance(value, str) else ()
            )
        raise PaymosConfigurationError(f"Invalid {field_name}: {error_msg}")

    def _validate_credential_environments(self) -> None:
        primary_env = _validate_pair_environment(
            self._api_key,
            self._api_secret,
            pair_label="API",
        )
        payout_env = _validate_pair_environment(
            self._payout_api_key,
            self._payout_api_secret,
            pair_label="Payout API",
        )
        if (
            primary_env is not None
            and payout_env is not None
            and primary_env != payout_env
        ):
            raise PaymosScopeError(
                f"Payment ({primary_env}) and Payout ({payout_env}) credentials belong to "
                f"different Paymos environments; configure both keys for live or both for test."
            )

    @property
    def api_key(self) -> str | None:
        """Configured Payment API key identifier (never the secret)."""
        return self._api_key

    @property
    def payout_api_key(self) -> str | None:
        """Configured Payout API key identifier (never the secret)."""
        return self._payout_api_key

    def _collect_secrets(self) -> tuple[str, ...]:
        secrets: list[str] = []
        if self._api_secret:
            secrets.append(self._api_secret)
        if self._payout_api_secret:
            secrets.append(self._payout_api_secret)
        return tuple(secrets)

    def __repr__(self) -> str:
        key_hint = (
            f"{self._api_key[:8]}***"
            if self._api_key and len(self._api_key) > 8
            else ("***" if self._api_key else None)
        )
        payout_hint = (
            f"{self._payout_api_key[:8]}***"
            if self._payout_api_key and len(self._payout_api_key) > 8
            else ("***" if self._payout_api_key else None)
        )
        return (
            f"PaymosClient(api_key={key_hint!r}, api_secret='[REDACTED]', "
            f"payout_api_key={payout_hint!r}, payout_api_secret='[REDACTED]', "
            f"project_id={self.project_id!r}, base_url={self.base_url!r})"
        )

    def __str__(self) -> str:
        return repr(self)

    def __enter__(self) -> PaymosClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying requests.Session if owned by this client."""
        if self._owns_session:
            self._session.close()

    def assert_scope_ready(self, scope: KeyScope) -> None:
        """Fail closed with :class:`PaymosScopeError` if credentials do not satisfy ``scope``."""
        self._resolve_credentials(scope)

    def _resolve_credentials(self, scope: KeyScope) -> tuple[str, str] | None:
        if scope == "none":
            return None

        self._validate_credential_environments()

        if scope == "payment":
            key, secret = self._api_key, self._api_secret
            if not key or not secret:
                raise PaymosScopeError(
                    "Payment API credentials (pk_live_* / pk_test_* key and secret) "
                    "are required for this operation."
                )
            if _is_payout_key(key):
                raise PaymosScopeError(
                    "Payout key (rk_*) cannot be used on Payment endpoints; "
                    "configure a Payment key (pk_live_* or pk_test_*)."
                )
            if not _is_payment_key(key):
                raise PaymosScopeError(
                    "Payment endpoints require a Payment API key starting with "
                    "'pk_live_' or 'pk_test_'."
                )
            return key, secret

        if scope == "payout":
            if self._payout_api_key is not None or self._payout_api_secret is not None:
                key, secret = self._payout_api_key, self._payout_api_secret
            else:
                key, secret = self._api_key, self._api_secret
            if not key or not secret:
                raise PaymosScopeError(
                    "Payout API credentials (rk_live_* / rk_test_* key and secret) "
                    "are required for this operation."
                )
            if _is_payment_key(key):
                raise PaymosScopeError(
                    "Payment key (pk_*) cannot be used on Payout endpoints (balances/withdrawals); "
                    "configure a Payout key (rk_live_* or rk_test_*)."
                )
            if not _is_payout_key(key):
                raise PaymosScopeError(
                    "Payout endpoints require a Payout API key starting with "
                    "'rk_live_' or 'rk_test_'."
                )
            return key, secret

        raise PaymosConfigurationError(f"Unsupported key scope: {scope!r}")

    def request(
        self,
        method: str,
        path: str,
        *,
        scope: KeyScope = "payment",
        query: Mapping[str, Any] | str | None = None,
        payload: Mapping[str, Any] | None = None,
        idempotent: bool = False,
        max_retries: int | None = None,
    ) -> Any:
        """Execute a signed (or unauthenticated) Paymos Merchant API request.

        Retry policy:
        - Idempotent read methods (``GET``, ``HEAD``, ``OPTIONS``): retry on
          ``requests.exceptions.RequestException``, HTTP ``5xx``, and HTTP ``429``
          (honoring ``Retry-After``, capped at :data:`MAX_RETRY_DELAY_SECONDS`).
        - ``POST`` requests: NEVER retried on transport errors or ``5xx``;
          retried on HTTP ``429`` ONLY when ``idempotent=True``.
        - HTTP ``3xx`` redirects are never followed.
        """
        if not isinstance(method, str) or not _ASCII_METHOD_RE.fullmatch(method):
            raise PaymosConfigurationError(
                "HTTP method must be a non-empty ASCII alphabetic token."
            )
        upper_method = method.upper()

        credentials = self._resolve_credentials(scope)
        secrets_tuple = self._collect_secrets()

        path_error: str | None = None
        clean_path = ""
        try:
            clean_path = validate_request_path(path)
        except ValueError as exc:
            path_error = redact_secrets(str(exc), secrets_tuple)
        if path_error is not None:
            raise PaymosConfigurationError(path_error)

        query_error: str | None = None
        query_str = ""
        try:
            query_str = canonicalize_query(query)
        except (TypeError, ValueError) as exc:
            query_error = redact_secrets(str(exc), secrets_tuple)
        if query_error is not None:
            raise PaymosConfigurationError(query_error)

        body_bytes: bytes | None = None
        if payload is not None:
            if not isinstance(payload, Mapping):
                raise PaymosConfigurationError(
                    "Request payload must be a JSON object mapping or None."
                )
            payload_error: str | None = None
            try:
                body_text = json.dumps(
                    payload,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                )
                body_bytes = body_text.encode("utf-8")
            except (TypeError, ValueError) as exc:
                payload_error = redact_secrets(str(exc), secrets_tuple)
            if payload_error is not None:
                raise PaymosConfigurationError(
                    f"Request payload could not be serialized to strict JSON: {payload_error}"
                )

        url = f"{self.base_url}{clean_path}{query_str}"
        parsed_target = urlsplit(url)
        if (
            parsed_target.scheme != self._base_origin.scheme
            or parsed_target.netloc != self._base_origin.netloc
        ):
            raise PaymosConfigurationError(
                "Constructed request URL does not match configured base_url origin."
            )

        retries = self.max_retries if max_retries is None else max_retries
        if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
            raise PaymosConfigurationError(
                "max_retries must be a non-negative integer."
            )

        can_retry_transport_and_5xx = _is_idempotent_http_method(upper_method)
        can_retry_429 = _is_idempotent_http_method(upper_method) or (
            upper_method == "POST" and idempotent
        )

        expected_path_url = f"{clean_path}{query_str}"

        for attempt in range(retries + 1):
            headers: dict[str, str] = {
                "Accept": "application/json",
                "User-Agent": USER_AGENT,
            }
            if credentials is not None:
                api_key, api_secret = credentials
                timestamp = int(self._clock())
                sign_error: str | None = None
                signed = None
                try:
                    signed = sign_request(
                        api_key=api_key,
                        api_secret=api_secret,
                        timestamp=timestamp,
                        method=upper_method,
                        path=clean_path,
                        query=query_str,
                        body=body_bytes if body_bytes is not None else b"",
                    )
                except (TypeError, ValueError) as exc:
                    sign_error = redact_secrets(str(exc), secrets_tuple)
                if sign_error is not None or signed is None:
                    raise PaymosConfigurationError(
                        sign_error or "Request signing failed."
                    )
                headers["Authorization"] = signed.authorization
                headers[PAYMOS_TIMESTAMP_HEADER] = signed.timestamp

            if body_bytes is not None:
                headers["Content-Type"] = "application/json"

            prepared = self._session.prepare_request(
                requests.Request(
                    method=upper_method,
                    url=url,
                    headers=headers,
                    data=body_bytes,
                )
            )
            parsed_prepared = urlsplit(prepared.url or "")
            if (
                parsed_prepared.scheme != self._base_origin.scheme
                or parsed_prepared.netloc != self._base_origin.netloc
                or prepared.path_url != expected_path_url
            ):
                raise PaymosConfigurationError(
                    "Prepared HTTP request URL diverged from signed canonical path or origin."
                )

            send_error: str | None = None
            should_retry_send = False
            response: requests.Response | None = None
            send_fn: Callable[..., requests.Response] = self._session.send
            try:
                response = send_fn(
                    prepared,
                    timeout=self.timeout_seconds,
                    allow_redirects=False,
                    verify=True,
                    stream=True,
                )
            except requests.RequestException as exc:
                if _is_content_decoding_error(exc):
                    safe_msg = redact_secrets(str(exc), secrets_tuple)
                    send_error = f"Paymos API response could not be decoded: {safe_msg}"
                elif attempt < retries and can_retry_transport_and_5xx:
                    should_retry_send = True
                else:
                    safe_msg = redact_secrets(str(exc), secrets_tuple)
                    send_error = f"Paymos request failed: {safe_msg}"

            if should_retry_send:
                delay = min(
                    self.base_delay_seconds * (2 ** min(attempt, 30)),
                    MAX_RETRY_DELAY_SECONDS,
                )
                if delay > 0:
                    self._sleep(delay)
                continue
            if send_error is not None or response is None:
                raise PaymosError(send_error or "Paymos request failed.")

            retry_delay: float | None = None
            stream_error: str | None = None
            raw_bytes = b""
            try:
                status_code = response.status_code
                resp_headers = {str(k): str(v) for k, v in response.headers.items()}
                should_retry = (status_code == 429 and can_retry_429) or (
                    500 <= status_code <= 599 and can_retry_transport_and_5xx
                )
                if attempt < retries and should_retry:
                    retry_after = parse_retry_after_seconds(
                        resp_headers, now=self._clock()
                    )
                    backoff = self.base_delay_seconds * (2 ** min(attempt, 30))
                    retry_delay = min(
                        max(backoff, retry_after or 0.0), MAX_RETRY_DELAY_SECONDS
                    )
                else:
                    content_length_raw = response.headers.get("content-length")
                    if content_length_raw is not None:
                        cl_clean = str(content_length_raw).strip()
                        if cl_clean.isascii() and cl_clean.isdigit():
                            if len(cl_clean) > 20 or int(cl_clean) > MAX_RESPONSE_BYTES:
                                raise PaymosError(
                                    f"Paymos API response exceeded maximum allowed size of "
                                    f"{MAX_RESPONSE_BYTES} bytes."
                                )

                    buf = bytearray()
                    try:
                        for chunk in response.iter_content(
                            chunk_size=_RESPONSE_CHUNK_SIZE
                        ):
                            if not chunk:
                                continue
                            if len(buf) + len(chunk) > MAX_RESPONSE_BYTES:
                                raise PaymosError(
                                    f"Paymos API response exceeded maximum allowed size of "
                                    f"{MAX_RESPONSE_BYTES} bytes."
                                )
                            buf.extend(chunk)
                    except requests.RequestException as exc:
                        if _is_content_decoding_error(exc):
                            safe_msg = redact_secrets(str(exc), secrets_tuple)
                            stream_error = (
                                f"Paymos API response could not be decoded: {safe_msg}"
                            )
                        elif attempt < retries and can_retry_transport_and_5xx:
                            retry_delay = min(
                                self.base_delay_seconds * (2 ** min(attempt, 30)),
                                MAX_RETRY_DELAY_SECONDS,
                            )
                        else:
                            safe_msg = redact_secrets(str(exc), secrets_tuple)
                            stream_error = f"Paymos request failed: {safe_msg}"
                    else:
                        raw_bytes = bytes(buf)
            finally:
                response.close()

            if stream_error is not None:
                raise PaymosError(stream_error)

            if retry_delay is not None:
                if retry_delay > 0:
                    self._sleep(retry_delay)
                continue

            if not (200 <= status_code < 300):
                raw_text = raw_bytes.decode("utf-8", errors="replace")
                raise build_api_error(
                    status_code,
                    raw_text,
                    resp_headers,
                    secrets_to_redact=secrets_tuple,
                )

            decoded_text: str | None = None
            try:
                decoded_text = raw_bytes.decode("utf-8")
            except UnicodeDecodeError:
                decoded_text = None
            if decoded_text is None:
                raise PaymosError("Paymos API returned non-UTF-8 response body.")

            if not decoded_text.strip():
                return {}

            json_ok = True
            parsed_body: Any = None
            try:
                parsed_body = json.loads(
                    decoded_text, parse_constant=reject_json_constant
                )
            except (json.JSONDecodeError, ValueError, RecursionError):
                json_ok = False
            if not json_ok:
                raise PaymosError("Paymos API returned invalid JSON.")
            return parsed_body

        raise AssertionError("unreachable")  # pragma: no cover

    # ── System ────────────────────────────────────────────────────────────────

    def get_time(self) -> dict[str, Any]:
        """Fetch Paymos API server Unix time via unauthenticated ``GET /v1/time``."""
        result = self.request("GET", "/v1/time", scope="none")
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object time response.")
        return result

    # ── Invoices (Payment API key: pk_*) ──────────────────────────────────────

    def get_invoice(self, invoice_id: str) -> dict[str, Any]:
        """Fetch an invoice via ``GET /v1/invoices/{id}`` (requires Payment key ``pk_*``)."""
        clean_id = _require_path_id(invoice_id, "invoice_id")
        result = self.request(
            "GET",
            f"/v1/invoices/{encode_path_segment(clean_id)}",
            scope="payment",
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object invoice response.")
        return result

    def list_invoices(
        self,
        *,
        project_id: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        status: str | Sequence[str] | None = None,
        external_order_id: str | None = None,
        created_from: int | None = None,
        created_to: int | None = None,
    ) -> dict[str, Any]:
        """List invoices via ``GET /v1/invoices`` (requires Payment key ``pk_*``)."""
        filters: dict[str, Any] = {}
        effective_project_id = self.project_id if project_id is None else project_id
        clean_project = _optional_str_filter(effective_project_id, "project_id")
        if clean_project is not None:
            filters["project_id"] = clean_project
        clean_limit = _validate_limit(limit)
        if clean_limit is not None:
            filters["limit"] = clean_limit
        clean_cursor = _optional_str_filter(cursor, "cursor")
        if clean_cursor is not None:
            filters["cursor"] = clean_cursor
        if status is not None:
            filters["status"] = _parse_status_filter(status, _INVOICE_STATUS_SET)
        clean_order = _optional_str_filter(external_order_id, "external_order_id")
        if clean_order is not None:
            filters["external_order_id"] = clean_order
        if created_from is not None:
            if (
                isinstance(created_from, bool)
                or not isinstance(created_from, int)
                or created_from < 0
            ):
                raise PaymosConfigurationError(
                    "Parameter 'created_from' must be a non-negative integer."
                )
            filters["created_from"] = created_from
        if created_to is not None:
            if (
                isinstance(created_to, bool)
                or not isinstance(created_to, int)
                or created_to < 0
            ):
                raise PaymosConfigurationError(
                    "Parameter 'created_to' must be a non-negative integer."
                )
            filters["created_to"] = created_to

        result = self.request("GET", "/v1/invoices", scope="payment", query=filters)
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object invoice list response.")
        return result

    def iter_invoices(
        self,
        *,
        project_id: str | None = None,
        limit: int = DEFAULT_PAGE_LIMIT,
        status: str | Sequence[str] | None = None,
        external_order_id: str | None = None,
        created_from: int | None = None,
        created_to: int | None = None,
        max_pages: int = DEFAULT_MAX_PAGES,
    ) -> Iterator[dict[str, Any]]:
        """Iterate across invoice pages with repeated-cursor protection."""
        if (
            isinstance(max_pages, bool)
            or not isinstance(max_pages, int)
            or max_pages < 1
        ):
            raise PaymosConfigurationError("max_pages must be a positive integer.")

        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _ in range(max_pages):
            page = self.list_invoices(
                project_id=project_id,
                limit=limit,
                cursor=cursor,
                status=status,
                external_order_id=external_order_id,
                created_from=created_from,
                created_to=created_to,
            )
            items = _validate_page_items(page, "invoice page")
            next_cursor = _validate_response_next_cursor(page.get("next_cursor"))
            if next_cursor is not None and next_cursor in seen_cursors:
                raise PaymosError("Paymos API returned a repeated pagination cursor.")

            yield from items

            if next_cursor is None:
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor

    # ── Payment Channels & Deposits (Payment API key: pk_*) ───────────────────

    def get_payment_channel(self, payment_channel_id: str) -> dict[str, Any]:
        """Fetch a Payment Channel via ``GET /v1/payment-channels/{id}`` (Payment key)."""
        clean_id = _require_path_id(payment_channel_id, "payment_channel_id")
        result = self.request(
            "GET",
            f"/v1/payment-channels/{encode_path_segment(clean_id)}",
            scope="payment",
        )
        if not isinstance(result, dict):
            raise PaymosError(
                "Paymos API returned a non-object payment channel response."
            )
        return result

    def list_payment_channels(
        self,
        *,
        project_id: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        status: str | Sequence[str] | None = None,
        external_id: str | None = None,
    ) -> dict[str, Any]:
        """List Payment Channels via ``GET /v1/payment-channels`` (Payment key ``pk_*``)."""
        filters: dict[str, Any] = {}
        effective_project_id = self.project_id if project_id is None else project_id
        clean_project = _optional_str_filter(effective_project_id, "project_id")
        if clean_project is not None:
            filters["project_id"] = clean_project
        clean_limit = _validate_limit(limit)
        if clean_limit is not None:
            filters["limit"] = clean_limit
        clean_cursor = _optional_str_filter(cursor, "cursor")
        if clean_cursor is not None:
            filters["cursor"] = clean_cursor
        if status is not None:
            filters["status"] = _parse_status_filter(status, _CHANNEL_STATUS_SET)
        clean_ext = _optional_str_filter(external_id, "external_id")
        if clean_ext is not None:
            filters["external_id"] = clean_ext

        result = self.request(
            "GET", "/v1/payment-channels", scope="payment", query=filters
        )
        if not isinstance(result, dict):
            raise PaymosError(
                "Paymos API returned a non-object payment channel list response."
            )
        return result

    def iter_payment_channels(
        self,
        *,
        project_id: str | None = None,
        limit: int = DEFAULT_PAGE_LIMIT,
        status: str | Sequence[str] | None = None,
        external_id: str | None = None,
        max_pages: int = DEFAULT_MAX_PAGES,
    ) -> Iterator[dict[str, Any]]:
        """Iterate across Payment Channel pages with repeated-cursor protection."""
        if (
            isinstance(max_pages, bool)
            or not isinstance(max_pages, int)
            or max_pages < 1
        ):
            raise PaymosConfigurationError("max_pages must be a positive integer.")

        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _ in range(max_pages):
            page = self.list_payment_channels(
                project_id=project_id,
                limit=limit,
                cursor=cursor,
                status=status,
                external_id=external_id,
            )
            items = _validate_page_items(page, "payment channel page")
            next_cursor = _validate_response_next_cursor(page.get("next_cursor"))
            if next_cursor is not None and next_cursor in seen_cursors:
                raise PaymosError("Paymos API returned a repeated pagination cursor.")

            yield from items

            if next_cursor is None:
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor

    def get_payment_channel_deposit(self, deposit_id: str) -> dict[str, Any]:
        """Fetch a single Payment Channel deposit via ``GET /v1/payment-channel-deposits/{id}``."""
        clean_id = _require_path_id(deposit_id, "deposit_id")
        result = self.request(
            "GET",
            f"/v1/payment-channel-deposits/{encode_path_segment(clean_id)}",
            scope="payment",
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object deposit response.")
        return result

    def list_payment_channel_deposits(
        self,
        *,
        project_id: str | None = None,
        payment_channel_id: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        confirmed_from: int | None = None,
    ) -> dict[str, Any]:
        """Read one page of the confirmed Payment Channel deposit cursor feed."""
        filters: dict[str, Any] = {}
        effective_project_id = self.project_id if project_id is None else project_id
        clean_project = _optional_str_filter(effective_project_id, "project_id")
        if clean_project is not None:
            filters["project_id"] = clean_project
        clean_ch = _optional_str_filter(payment_channel_id, "payment_channel_id")
        if clean_ch is not None:
            filters["payment_channel_id"] = clean_ch
        clean_limit = _validate_limit(limit)
        if clean_limit is not None:
            filters["limit"] = clean_limit
        clean_cursor = _optional_str_filter(cursor, "cursor")
        if clean_cursor is not None:
            filters["cursor"] = clean_cursor
        if confirmed_from is not None:
            if (
                isinstance(confirmed_from, bool)
                or not isinstance(confirmed_from, int)
                or confirmed_from < 0
            ):
                raise PaymosConfigurationError(
                    "Parameter 'confirmed_from' must be a non-negative integer."
                )
            filters["confirmed_from"] = confirmed_from

        result = self.request(
            "GET",
            "/v1/payment-channel-deposits",
            scope="payment",
            query=filters,
        )
        if not isinstance(result, dict):
            raise PaymosError("Paymos API returned a non-object deposit feed response.")
        return result

    # ── Balances (Payout API key: rk_*) ───────────────────────────────────────

    def get_balances(self) -> list[dict[str, Any]]:
        """Fetch unified merchant asset balances via ``GET /v1/balances`` (Payout key ``rk_*``)."""
        result = self.request("GET", "/v1/balances", scope="payout")
        if isinstance(result, list):
            if not all(isinstance(item, dict) for item in result):
                raise PaymosError("Paymos API returned malformed balance entries.")
            return result
        if isinstance(result, dict):
            nested = (
                result.get("items") if "items" in result else result.get("balances")
            )
            if isinstance(nested, list) and all(
                isinstance(item, dict) for item in nested
            ):
                return nested
        raise PaymosError("Paymos API returned an unexpected balances response type.")
