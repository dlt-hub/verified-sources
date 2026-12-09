"""Official Paymos source for dlt (data load tool).

Maintained by Paymos Labs and compatible with ``dlt`` / ``dlt-hub/verified-sources``
conventions (independent of dltHub).

Paymos is a custodial crypto payment processor supporting 4 stablecoins
(``USDT``, ``USDC``, ``USD1``, ``DAI``) and 1 gold-backed asset (``XAUT``)
across 13 mainnet deposit networks and 11 withdrawal networks (``NEAR`` and
``SUI`` are deposit-only), plus 45 fiat invoicing currencies.

Public entrypoint:
- :func:`paymos_source` (and upstream ``dlt-hub/verified-sources`` alias :data:`source`)
- :class:`PaymosClient` (over :class:`requests.Session`, zero extra HTTP dependencies)
- :class:`WebhookVerifier` (dual-``v1`` fail-closed ``X-Webhook-Signature`` verification)
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Mapping, Sequence
from typing import Any

import dlt
from dlt.sources import DltResource
from dlt.sources.helpers import requests

from ._version import __version__
from .client import (
    PaymosApiError,
    PaymosAuthenticationError,
    PaymosClient,
    PaymosConfigurationError,
    PaymosConflictError,
    PaymosError,
    PaymosGoneError,
    PaymosNotFoundError,
    PaymosPermissionError,
    PaymosRateLimitError,
    PaymosScopeError,
    PaymosServerError,
    PaymosUnavailableError,
    PaymosValidationError,
    _optional_str_filter,
    _validate_page_items,
    _validate_response_next_cursor,
    build_api_error,
    parse_retry_after_seconds,
)
from .constants import (
    CRYPTO_CURRENCIES,
    DEFAULT_BASE_DELAY_SECONDS,
    DEFAULT_MAX_PAGES,
    DEFAULT_MAX_RETRIES,
    DEFAULT_PAGE_LIMIT,
    DEFAULT_TIMEOUT_SECONDS,
    DEFAULT_WEBHOOK_TOLERANCE_SECONDS,
    DEPOSIT_NETWORKS,
    DEPOSIT_ONLY_NETWORKS,
    FIAT_CURRENCIES,
    GOLD_BACKED_ASSETS,
    INVOICE_STATUSES,
    MAX_PAGE_LIMIT,
    MAX_RESPONSE_BYTES,
    MAX_RETRY_DELAY_SECONDS,
    MIN_PAGE_LIMIT,
    NETWORK_TO_WIRE_CODE,
    PACKAGE_VERSION,
    PAYMENT_CHANNEL_DEPOSIT_STATUSES,
    PAYMENT_CHANNEL_STATUSES,
    PAYMENT_KEY_PREFIXES,
    PAYMOS_BASE_URL,
    PAYOUT_KEY_PREFIXES,
    REFUND_MODES,
    STABLECOINS,
    SUPPORTED_CURRENCIES,
    USER_AGENT,
    WIRE_DEPOSIT_NETWORKS,
    WIRE_WITHDRAWAL_NETWORKS,
    WITHDRAWAL_NETWORKS,
    WITHDRAWAL_STATUSES,
    is_crypto_currency,
    is_deposit_network,
    is_deposit_only_network,
    is_fiat_currency,
    is_supported_currency,
    is_withdrawal_network,
    to_wire_network,
)
from .signing import (
    PAYMOS_AUTHORIZATION_SCHEME,
    PAYMOS_TIMESTAMP_HEADER,
    PAYMOS_WEBHOOK_SIGNATURE_HEADER,
    ParsedWebhookHeader,
    ProblemDetails,
    SignedRequest,
    WebhookPayloadError,
    WebhookVerificationError,
    WebhookVerificationResult,
    WebhookVerifier,
    authorization_header,
    build_query,
    build_webhook_signature_header,
    canonicalize_query,
    encode_path_segment,
    is_valid_base_url,
    is_valid_payment_url,
    normalize_base_url,
    normalize_signing_timestamp,
    parse_problem_details,
    parse_webhook_signature_header,
    redact_json_value,
    redact_secrets,
    reject_json_constant,
    sha256_hex,
    sign,
    sign_request,
    sign_webhook_payload,
    string_to_sign,
    validate_api_key,
    validate_api_secret,
    validate_path_id,
    validate_request_path,
    verify_webhook_signature,
    verify_webhook_signature_detailed,
)

logger = logging.getLogger(__name__)


def _freeze_status_default(
    status: str | Sequence[str] | None,
) -> str | tuple[str, ...] | None:
    """Convert mutable sequence status filters into immutable tuples for dlt resource specs."""
    if status is None or isinstance(status, str):
        return status
    if isinstance(status, Sequence) and not isinstance(status, (bytes, bytearray)):
        return tuple(status)
    raise PaymosConfigurationError(
        "Parameter 'status' must be a string or sequence of strings."
    )


def _normalize_invoice_record(item: Mapping[str, Any]) -> dict[str, Any]:
    """Preserve wire fields while ensuring ``id`` exists for ``primary_key='id'`` merges."""
    record = dict(item)
    if not record.get("id"):
        invoice_id = record.get("invoice_id")
        if isinstance(invoice_id, str) and invoice_id:
            record["id"] = invoice_id
    return record


@dlt.source(name="paymos")
def paymos_source(
    api_key: str = dlt.secrets.value,
    api_secret: str = dlt.secrets.value,
    project_id: str | None = dlt.config.value,
    base_url: str = PAYMOS_BASE_URL,
    payout_api_key: str | None = dlt.secrets.value,
    payout_api_secret: str | None = dlt.secrets.value,
    invoice_status: str | Sequence[str] | None = None,
    payment_channel_status: str | Sequence[str] | None = None,
    payment_channel_id: str | None = None,
    confirmed_from: int | None = None,
    deposit_cursor: str | None = None,
    limit: int = DEFAULT_PAGE_LIMIT,
    max_pages: int = DEFAULT_MAX_PAGES,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
    max_retries: int = DEFAULT_MAX_RETRIES,
    session: requests.Session | None = None,
) -> Sequence[DltResource]:
    """Build a ``dlt`` source for the Paymos Merchant API (``/v1/*``).

    Exposes:
    - ``invoices`` (``write_disposition="merge"``, ``primary_key="id"``)
    - ``payment_channels`` (``write_disposition="merge"``, ``primary_key="id"``)
    - ``payment_channel_deposits`` (``write_disposition="merge"``, ``primary_key="id"``),
      persisting ``next_cursor`` in ``dlt.current.resource_state()["next_cursor"]``
      even on empty pages (24-hour deposit cursor semantics), with optional
      ``deposit_cursor`` override for seeding or recovering from an expired cursor
    - ``balances`` (``write_disposition="replace"``, ``primary_key="currency"``),
      included **only** when ``payout_api_key`` (``rk_*``) and ``payout_api_secret``
      are supplied

    Credentials may be passed explicitly or injected from ``.dlt/secrets.toml``,
    ``.dlt/config.toml``, or ``SOURCES__PAYMOS__*`` environment variables.
    """
    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or limit < MIN_PAGE_LIMIT
        or limit > MAX_PAGE_LIMIT
    ):
        raise PaymosConfigurationError(
            f"Parameter 'limit' must be an integer between {MIN_PAGE_LIMIT} and {MAX_PAGE_LIMIT}."
        )
    if isinstance(max_pages, bool) or not isinstance(max_pages, int) or max_pages < 1:
        raise PaymosConfigurationError(
            "Parameter 'max_pages' must be a positive integer."
        )

    clean_deposit_cursor = _optional_str_filter(deposit_cursor, "deposit_cursor")

    has_payout_key = payout_api_key is not None and (
        not isinstance(payout_api_key, str) or len(payout_api_key) > 0
    )
    has_payout_secret = payout_api_secret is not None and (
        not isinstance(payout_api_secret, str) or len(payout_api_secret) > 0
    )
    if has_payout_key != has_payout_secret:
        raise PaymosScopeError(
            "Both payout_api_key (rk_live_* / rk_test_*) and payout_api_secret must be "
            "provided together to enable the balances resource."
        )
    include_balances = has_payout_key and has_payout_secret

    def _make_client() -> PaymosClient:
        return PaymosClient(
            api_key=api_key,
            api_secret=api_secret,
            project_id=project_id,
            payout_api_key=payout_api_key if include_balances else None,
            payout_api_secret=payout_api_secret if include_balances else None,
            base_url=base_url,
            timeout_seconds=timeout_seconds,
            max_retries=max_retries,
            session=session,
        )

    # Eagerly validate base_url, credentials, live/test env parity, and key scopes.
    with _make_client() as validation_client:
        validation_client.assert_scope_ready("payment")
        if include_balances:
            validation_client.assert_scope_ready("payout")

    frozen_invoice_status = _freeze_status_default(invoice_status)
    frozen_channel_status = _freeze_status_default(payment_channel_status)

    @dlt.resource(
        name="invoices",
        write_disposition="merge",
        primary_key="id",
    )
    def invoices(
        status: str | Sequence[str] | None = frozen_invoice_status,
        project_id: str | None = project_id,
        limit: int = limit,
        max_pages: int = max_pages,
    ) -> Iterator[dict[str, Any]]:
        """Cursor-paginate ``GET /v1/invoices`` with repeated-cursor loop protection."""
        with _make_client() as client:
            for item in client.iter_invoices(
                project_id=project_id,
                status=status,
                limit=limit,
                max_pages=max_pages,
            ):
                yield _normalize_invoice_record(item)

    @dlt.resource(
        name="payment_channels",
        write_disposition="merge",
        primary_key="id",
    )
    def payment_channels(
        status: str | Sequence[str] | None = frozen_channel_status,
        project_id: str | None = project_id,
        limit: int = limit,
        max_pages: int = max_pages,
    ) -> Iterator[dict[str, Any]]:
        """Cursor-paginate ``GET /v1/payment-channels`` with repeated-cursor loop protection."""
        with _make_client() as client:
            for item in client.iter_payment_channels(
                project_id=project_id,
                status=status,
                limit=limit,
                max_pages=max_pages,
            ):
                yield dict(item)

    @dlt.resource(
        name="payment_channel_deposits",
        write_disposition="merge",
        primary_key="id",
    )
    def payment_channel_deposits(
        project_id: str | None = project_id,
        payment_channel_id: str | None = payment_channel_id,
        confirmed_from: int | None = confirmed_from,
        cursor: str | None = clean_deposit_cursor,
        limit: int = limit,
        max_pages: int = max_pages,
    ) -> Iterator[dict[str, Any]]:
        """Cursor-paginate ``GET /v1/payment-channel-deposits`` with stateful cursor resume.

        Persists ``next_cursor`` into ``dlt.current.resource_state()["next_cursor"]``
        on every page — including empty pages — matching Paymos's 24-hour deposit feed
        cursor semantics. Pass ``cursor`` (or ``deposit_cursor`` on :func:`paymos_source`)
        to seed or override the saved cursor without editing dlt state manually.
        """
        if (
            isinstance(limit, bool)
            or not isinstance(limit, int)
            or limit < MIN_PAGE_LIMIT
            or limit > MAX_PAGE_LIMIT
        ):
            raise PaymosConfigurationError(
                f"Parameter 'limit' must be an integer between {MIN_PAGE_LIMIT} "
                f"and {MAX_PAGE_LIMIT}."
            )
        if (
            isinstance(max_pages, bool)
            or not isinstance(max_pages, int)
            or max_pages < 1
        ):
            raise PaymosConfigurationError(
                "Parameter 'max_pages' must be a positive integer."
            )

        state = dlt.current.resource_state()
        if cursor is not None:
            active_cursor: str | None = _optional_str_filter(cursor, "cursor")
        else:
            raw_saved = state.get("next_cursor")
            active_cursor = (
                raw_saved.strip()
                if isinstance(raw_saved, str) and raw_saved.strip()
                else None
            )
        seen_cursors: set[str] = {active_cursor} if active_cursor is not None else set()

        with _make_client() as client:
            for _ in range(max_pages):
                page = client.list_payment_channel_deposits(
                    project_id=project_id,
                    payment_channel_id=payment_channel_id,
                    limit=limit,
                    cursor=active_cursor,
                    confirmed_from=confirmed_from,
                )

                items = _validate_page_items(page, "deposit feed")
                next_cursor = _validate_response_next_cursor(page.get("next_cursor"))
                if (
                    len(items) > 0
                    and next_cursor is not None
                    and next_cursor in seen_cursors
                ):
                    raise PaymosError(
                        "Paymos API returned a repeated pagination cursor."
                    )

                blocked = page.get("blocked")
                if isinstance(blocked, Mapping):
                    logger.warning(
                        "Paymos payment_channel_deposits feed reported a blocked position "
                        "(deposit_id=%r, reason=%r). Stopping pagination for this run.",
                        blocked.get("deposit_id"),
                        blocked.get("reason"),
                    )

                if len(items) == 0:
                    if next_cursor is not None:
                        state["next_cursor"] = next_cursor
                    break

                for item in items:
                    yield dict(item)

                if next_cursor is None:
                    break

                state["next_cursor"] = next_cursor
                if isinstance(blocked, Mapping) or len(items) < limit:
                    break

                seen_cursors.add(next_cursor)
                active_cursor = next_cursor

    resources: list[DltResource] = [
        invoices,
        payment_channels,
        payment_channel_deposits,
    ]

    if include_balances:

        @dlt.resource(
            name="balances",
            write_disposition="replace",
            primary_key="currency",
        )
        def balances() -> Iterator[dict[str, Any]]:
            """Load unified per-asset merchant balances from ``GET /v1/balances`` (``rk_*``)."""
            with _make_client() as client:
                for balance in client.get_balances():
                    yield dict(balance)

        resources.append(balances)

    return resources


# Upstream dlt-hub/verified-sources entrypoint convention.
source = paymos_source

__all__ = [
    "CRYPTO_CURRENCIES",
    "DEFAULT_BASE_DELAY_SECONDS",
    "DEFAULT_MAX_PAGES",
    "DEFAULT_MAX_RETRIES",
    "DEFAULT_PAGE_LIMIT",
    "DEFAULT_TIMEOUT_SECONDS",
    "DEFAULT_WEBHOOK_TOLERANCE_SECONDS",
    "DEPOSIT_NETWORKS",
    "DEPOSIT_ONLY_NETWORKS",
    "FIAT_CURRENCIES",
    "GOLD_BACKED_ASSETS",
    "INVOICE_STATUSES",
    "MAX_PAGE_LIMIT",
    "MAX_RESPONSE_BYTES",
    "MAX_RETRY_DELAY_SECONDS",
    "MIN_PAGE_LIMIT",
    "NETWORK_TO_WIRE_CODE",
    "PACKAGE_VERSION",
    "PAYMENT_CHANNEL_DEPOSIT_STATUSES",
    "PAYMENT_CHANNEL_STATUSES",
    "PAYMENT_KEY_PREFIXES",
    "PAYMOS_AUTHORIZATION_SCHEME",
    "PAYMOS_BASE_URL",
    "PAYMOS_TIMESTAMP_HEADER",
    "PAYMOS_WEBHOOK_SIGNATURE_HEADER",
    "PAYOUT_KEY_PREFIXES",
    "REFUND_MODES",
    "STABLECOINS",
    "SUPPORTED_CURRENCIES",
    "USER_AGENT",
    "WIRE_DEPOSIT_NETWORKS",
    "WIRE_WITHDRAWAL_NETWORKS",
    "WITHDRAWAL_NETWORKS",
    "WITHDRAWAL_STATUSES",
    "ParsedWebhookHeader",
    "PaymosApiError",
    "PaymosAuthenticationError",
    "PaymosClient",
    "PaymosConfigurationError",
    "PaymosConflictError",
    "PaymosError",
    "PaymosGoneError",
    "PaymosNotFoundError",
    "PaymosPermissionError",
    "PaymosRateLimitError",
    "PaymosScopeError",
    "PaymosServerError",
    "PaymosUnavailableError",
    "PaymosValidationError",
    "ProblemDetails",
    "SignedRequest",
    "WebhookPayloadError",
    "WebhookVerificationError",
    "WebhookVerificationResult",
    "WebhookVerifier",
    "__version__",
    "authorization_header",
    "build_api_error",
    "build_query",
    "build_webhook_signature_header",
    "canonicalize_query",
    "encode_path_segment",
    "is_crypto_currency",
    "is_deposit_network",
    "is_deposit_only_network",
    "is_fiat_currency",
    "is_supported_currency",
    "is_valid_base_url",
    "is_valid_payment_url",
    "is_withdrawal_network",
    "normalize_base_url",
    "normalize_signing_timestamp",
    "parse_problem_details",
    "parse_retry_after_seconds",
    "parse_webhook_signature_header",
    "paymos_source",
    "redact_json_value",
    "redact_secrets",
    "reject_json_constant",
    "sha256_hex",
    "sign",
    "sign_request",
    "sign_webhook_payload",
    "source",
    "string_to_sign",
    "to_wire_network",
    "validate_api_key",
    "validate_api_secret",
    "validate_path_id",
    "validate_request_path",
    "verify_webhook_signature",
    "verify_webhook_signature_detailed",
]
