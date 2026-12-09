# Paymos

Verified `dlt` source for [Paymos](https://paymos.io) — a custodial crypto payment processor supporting stablecoins (`USDT`, `USDC`, `USD1`, `DAI`) and tokenized gold (`XAUT`) across 13 deposit networks and 11 withdrawal networks.

See the [Paymos Server SDKs documentation](https://paymos.io/docs/server-sdks) and [Paymos Webhooks documentation](https://paymos.io/docs/webhooks) for API details.

## Resources

- `invoices` (`merge`, `primary_key="id"`) — paginated `GET /v1/invoices` (`pk_*`)
- `payment_channels` (`merge`, `primary_key="id"`) — paginated `GET /v1/payment-channels` (`pk_*`)
- `payment_channel_deposits` (`merge`, `primary_key="id"`) — stateful 24h cursor feed `GET /v1/payment-channel-deposits` (`pk_*`)
- `balances` (`replace`, `primary_key="currency"`, opt-in) — `GET /v1/balances` when `payout_api_key` (`rk_*`) and `payout_api_secret` are provided

## Changelog

### 1.0.0
- initial release of the Paymos verified source (`invoices`, `payment_channels`, stateful `payment_channel_deposits`, and opt-in `balances`)
- canonical HMAC-SHA256 request signing, RFC 3986 query canonicalization, key-scope & live/test environment isolation, and RFC 9457 ProblemDetails error parsing
