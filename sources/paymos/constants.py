"""Canonical Paymos Merchant API constants for dlt-paymos.

Paymos is a custodial crypto payment processor supporting 4 stablecoins
(USDT, USDC, USD1, DAI) and 1 gold-backed asset (XAUT) across 13 mainnet
deposit networks and 11 withdrawal networks (NEAR and SUI are deposit-only),
plus 45 fiat invoicing currencies.
"""

from __future__ import annotations

from ._version import __version__

PACKAGE_VERSION = __version__

# Single canonical API base URL shared by Sandbox (pk_test_*/rk_test_*)
# and Production (pk_live_*/rk_live_*).
PAYMOS_BASE_URL = "https://api.paymos.io"

USER_AGENT = f"paymos-dlt/{PACKAGE_VERSION}"

DEFAULT_TIMEOUT_SECONDS = 30.0
MIN_TIMEOUT_SECONDS = 1.0
MAX_TIMEOUT_SECONDS = 120.0

DEFAULT_MAX_RETRIES = 2
DEFAULT_BASE_DELAY_SECONDS = 0.150
MAX_RETRY_DELAY_SECONDS = 30.0
MAX_PARSED_RETRY_AFTER_SECONDS = (
    86_400.0 * 365
)  # 1 year upper bound against int-length DoS

DEFAULT_WEBHOOK_TOLERANCE_SECONDS = 300
MIN_WEBHOOK_TOLERANCE_SECONDS = 0
MAX_WEBHOOK_TOLERANCE_SECONDS = 86_400

DEFAULT_PAGE_LIMIT = 100
MIN_PAGE_LIMIT = 1
MAX_PAGE_LIMIT = 100
DEFAULT_MAX_PAGES = 100
MAX_RESPONSE_BYTES = 10 * 1024 * 1024  # 10 MiB

# Key prefix boundaries.
PAYMENT_KEY_PREFIXES: tuple[str, ...] = ("pk_live_", "pk_test_")
PAYOUT_KEY_PREFIXES: tuple[str, ...] = ("rk_live_", "rk_test_")
SECRET_KEY_PREFIXES: tuple[str, ...] = ("sk_live_", "sk_test_", "sk_")
WEBHOOK_SECRET_PREFIX = "whsec_"  # nosec B105  # noqa: S105

# 4 supported stablecoins.
STABLECOINS: tuple[str, ...] = ("USDT", "USDC", "USD1", "DAI")

# 1 supported gold-backed asset (not a stablecoin).
GOLD_BACKED_ASSETS: tuple[str, ...] = ("XAUT",)

# All 5 supported crypto settlement assets (4 stablecoins + 1 gold-backed asset).
CRYPTO_CURRENCIES: tuple[str, ...] = STABLECOINS + GOLD_BACKED_ASSETS

# All 13 mainnet deposit networks (canonical display/alias names).
DEPOSIT_NETWORKS: tuple[str, ...] = (
    "TRON",
    "ETH",
    "BSC",
    "POLYGON",
    "ARBITRUM",
    "OPTIMISM",
    "BASE",
    "AVALANCHE",
    "SOLANA",
    "TON",
    "NEAR",
    "SUI",
    "PLASMA",
)

# All 11 mainnet withdrawal networks (NEAR and SUI are deposit-only).
WITHDRAWAL_NETWORKS: tuple[str, ...] = (
    "TRON",
    "ETH",
    "BSC",
    "POLYGON",
    "ARBITRUM",
    "OPTIMISM",
    "BASE",
    "AVALANCHE",
    "SOLANA",
    "TON",
    "PLASMA",
)

# Deposit-only networks that cannot be used as withdrawal destinations.
DEPOSIT_ONLY_NETWORKS: tuple[str, ...] = ("NEAR", "SUI")

# Canonical Paymos Merchant API wire network codes (all 13 deposit rails).
WIRE_DEPOSIT_NETWORKS: tuple[str, ...] = (
    "TRC20",
    "ERC20",
    "BEP20",
    "POLYGON",
    "ARBITRUM",
    "OPTIMISM",
    "BASE",
    "AVAX",
    "SOL",
    "TON",
    "NEAR",
    "SUI",
    "PLASMA",
)

# Canonical Paymos Merchant API wire network codes (11 withdrawal rails).
WIRE_WITHDRAWAL_NETWORKS: tuple[str, ...] = (
    "TRC20",
    "ERC20",
    "BEP20",
    "POLYGON",
    "ARBITRUM",
    "OPTIMISM",
    "BASE",
    "AVAX",
    "SOL",
    "TON",
    "PLASMA",
)

# Bidirectional lookup from either canonical name or Paymos API wire code to wire code.
NETWORK_TO_WIRE_CODE: dict[str, str] = {
    "TRON": "TRC20",
    "TRC20": "TRC20",
    "ETH": "ERC20",
    "ERC20": "ERC20",
    "BSC": "BEP20",
    "BEP20": "BEP20",
    "POLYGON": "POLYGON",
    "ARBITRUM": "ARBITRUM",
    "OPTIMISM": "OPTIMISM",
    "BASE": "BASE",
    "AVALANCHE": "AVAX",
    "AVAX": "AVAX",
    "SOLANA": "SOL",
    "SOL": "SOL",
    "TON": "TON",
    "NEAR": "NEAR",
    "SUI": "SUI",
    "PLASMA": "PLASMA",
}

# Exact 45 Paymos fiat invoicing currencies (ISO-4217).
FIAT_CURRENCIES: tuple[str, ...] = (
    "USD",
    "EUR",
    "GBP",
    "CHF",
    "CAD",
    "AUD",
    "NZD",
    "JPY",
    "PLN",
    "CZK",
    "DKK",
    "SEK",
    "NOK",
    "HUF",
    "RUB",
    "UAH",
    "GEL",
    "CNY",
    "HKD",
    "KRW",
    "INR",
    "IDR",
    "MYR",
    "PHP",
    "THB",
    "VND",
    "PKR",
    "SGD",
    "BRL",
    "MXN",
    "ARS",
    "CLP",
    "TRY",
    "AED",
    "ILS",
    "NGN",
    "ZAR",
    "BDT",
    "BHD",
    "BMD",
    "KWD",
    "LKR",
    "MMK",
    "SAR",
    "TWD",
)

# All 50 supported invoice currencies (5 crypto + 45 fiat).
SUPPORTED_CURRENCIES: tuple[str, ...] = CRYPTO_CURRENCIES + FIAT_CURRENCIES

INVOICE_STATUSES: tuple[str, ...] = (
    "awaiting_client",
    "awaiting_payment",
    "confirming",
    "underpaid_waiting",
    "paid",
    "paid_over",
    "underpaid",
    "expired",
    "cancelled",
)

WITHDRAWAL_STATUSES: tuple[str, ...] = (
    "created",
    "pending_review",
    "signed",
    "cancelling",
    "completed",
    "failed",
    "cancelled",
)

PAYMENT_CHANNEL_STATUSES: tuple[str, ...] = ("active", "blocked", "provisioning")
PAYMENT_CHANNEL_DEPOSIT_STATUSES: tuple[str, ...] = (
    "confirming",
    "reorged",
    "confirmed",
)
REFUND_MODES: tuple[str, ...] = ("full", "overpayment")

_CRYPTO_CURRENCY_SET = frozenset(CRYPTO_CURRENCIES)
_FIAT_CURRENCY_SET = frozenset(FIAT_CURRENCIES)
_SUPPORTED_CURRENCY_SET = frozenset(SUPPORTED_CURRENCIES)
_DEPOSIT_ONLY_SET = frozenset(DEPOSIT_ONLY_NETWORKS)
_WIRE_WITHDRAWAL_SET = frozenset(WIRE_WITHDRAWAL_NETWORKS)


def is_crypto_currency(currency: str) -> bool:
    """Return ``True`` if ``currency`` is one of the 5 Paymos crypto assets."""
    if not isinstance(currency, str):
        return False
    return currency.strip().upper() in _CRYPTO_CURRENCY_SET


def is_fiat_currency(currency: str) -> bool:
    """Return ``True`` if ``currency`` is one of the 45 Paymos fiat currencies."""
    if not isinstance(currency, str):
        return False
    return currency.strip().upper() in _FIAT_CURRENCY_SET


def is_supported_currency(currency: str) -> bool:
    """Return ``True`` if ``currency`` is in the Paymos invoice currency allowlist."""
    if not isinstance(currency, str):
        return False
    return currency.strip().upper() in _SUPPORTED_CURRENCY_SET


def is_deposit_network(network: str) -> bool:
    """Return ``True`` if ``network`` is one of the 13 Paymos deposit networks."""
    if not isinstance(network, str):
        return False
    return network.strip().upper() in NETWORK_TO_WIRE_CODE


def is_deposit_only_network(network: str) -> bool:
    """Return ``True`` if ``network`` is deposit-only (``NEAR`` or ``SUI``)."""
    if not isinstance(network, str):
        return False
    return network.strip().upper() in _DEPOSIT_ONLY_SET


def is_withdrawal_network(network: str) -> bool:
    """Return ``True`` if ``network`` is one of the 11 Paymos withdrawal networks."""
    if not isinstance(network, str):
        return False
    wire = NETWORK_TO_WIRE_CODE.get(network.strip().upper())
    return wire is not None and wire in _WIRE_WITHDRAWAL_SET


def to_wire_network(network: str) -> str:
    """Resolve a Paymos network name or wire code to its canonical API wire code.

    Raises ``ValueError`` if ``network`` is not one of the 13 Paymos networks.
    """
    if not isinstance(network, str):
        raise ValueError("Network must be a string.")
    wire = NETWORK_TO_WIRE_CODE.get(network.strip().upper())
    if wire is None:
        raise ValueError(f"Unsupported Paymos network: {network!r}.")
    return wire
