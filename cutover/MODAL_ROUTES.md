# /v1 routes called by the Android app (exact list)

Source of truth: `android/.../net/RupaiyyaApi.kt` (every call goes through `RupaiyyaApi.request`), with response parsers
in `net/ApiModels.kt`. `data/Backend.kt` has a generic `read(path…)` helper but **no callers**, and `TradingRepository.kt`
makes **no `/v1` calls** (it reads Firestore directly; see the last section). So the surface below is complete.

**Auth, every route:** `Authorization: Bearer <Firebase ID token>`; on 401 the client force-refreshes the token and retries once.
**Errors:** FastAPI style, `{"detail": "CODE"}` or `{"detail": {"code": "CODE", "message": "..."}}` (`RupaiyyaApi.errorFor`).
Codes the UI acts on (`ErrorCodes.kt`, HTTP 409 unless noted): `MAX_CONCURRENT_TRADES_REACHED`, `SIGNAL_EXPIRED`,
`SIGNAL_CLOSED_OR_DISCONTINUED`, `SIGNAL_ALREADY_DECIDED[:<STATUS>]`. Also handled: 401/403 (re-login), 404, 422, 429, 5xx.
**Timestamps:** the client accepts ISO-8601 (UTC if no zone), epoch seconds, or epoch millis.
**Bodies:** POST/PATCH with no body send `{}`. The client never retries writes.

| # | Method + path | Request | Response keys the client reads (`ApiModels.kt`) |
|---|---|---|---|
| 1 | `GET /v1/time` | – | `server_time` (ISO or epoch), `server_epoch_ms` |
| 2 | `GET /v1/signals/live` | – | `server_epoch_ms`\|`server_time`; `signals[]`: `signal_id`\|`signalId`\|`id`, `symbol`, `side`\|`direction`, `market_type`, `entry_price`\|`entry`, `stop_loss`\|`sl`, `tp1_price`\|`tp1`, `tp2_price`\|`tp2` (also `targets[]`), `global_status` (default `OPEN`; `OPEN`/`ACTIVE` count as open), `user_status`, `eligible`, `created_at`, `expires_at`, `closed_at`, `remaining_ms` |
| 3 | `POST /v1/trades/sync` | `{}` | `uid`, `server_time`, `max_concurrent_trades`, `active_trade_count`, `active_signal_ids[]`, trade lists `trades`\|`active_trades`\|`closed_trades`\|`history`\|`items`\|`records` (each: `signal_id`, `status`, `slot_id`, `symbol`, `side`, `market_type`, `entry`/`stop_loss`/`tp1`/`tp2`, `risk_pct`, `confirmed_at`, `closed_at`, `close_reason`, `exit_price`, `realized_r`, `exchange`, `setup_id`) |
| 4 | `POST /v1/trades/confirm` | `{signal_id, risk_pct?}` | any 200 JSON; errors per the 409 codes above |
| 5 | `POST /v1/trades/reject` | `{signal_id}` | any 200 JSON |
| 6 | `POST /v1/trades/close` | `{signal_id, close_reason="CLOSED_USER", exit_price, realized_r?}` | any 200 JSON (server outcome stays authoritative) |
| 7 | `GET /v1/portfolio/performance?window=1D\|7D\|30D\|1Y\|ALL&market_type=ALL\|FUTURES\|SPOT` | query | "Contract V2.1": `strategy_futures`, `manual_futures`, `manual_spot` buckets (`wins`, `losses`, `closed_count`…), `win_rate`, `total_closed`, `points[]`/`closed_trades[]` (`t`\|`ts`\|`closed_at`), `as_of`, `window` |
| 8 | `GET /v1/portfolio/risk` | – | `server_time`, `max_concurrent_trades`\|`slot_limit`, `active_trade_count`\|`active_count`, `slots`, positions (`id`, `signal_id`, `symbol`, `side`, `market_type` + nullable exposure / Open-R fields; see `RiskPosition`/`PortfolioRisk`) |
| 9 | `POST /v1/user/slots` | `{max_concurrent_trades}` | `max_concurrent_trades`, `risk_pct`, `active_trade_count` |
| 10 | `PATCH /v1/user/settings` | `{risk_pct}` | same as 9 |
| 11 | `GET /v1/markets/catalogue?exchange&market_type&q` | optional filters | `markets[]` (`id`, `exchange`, `market_type`, `symbol`, `pair`, `contract_id`, `base`, `quote`, `coin_name`, `logo_url`, `fallback_logo_url`, `change_24h_pct`, `volume_24h`, `funding_rate`, `open_interest`, `active`, …), `exchange_status`, `state`/`status`, `count`, `updated_at` |
| 12 | `GET /v1/markets/ohlcv?exchange&market_type&symbol&timeframe&limit=300` | query | `candles[]`, `fetched_at`, `stale` |
| 13 | `GET /v1/markets/pulse` | – | `sentiment`, `summary`, `total_tracked`, `gainers`, `decliners`, `flat`, `gainer_pct`, `decliner_pct`, `majors[]` (`symbol`, `base`, `change_24h_pct`), `updated_at` |
| 14 | `GET /v1/news` | – | `stories[]` (`id`, `title`\|`headline`, `source`, `published_at`, `url`, `symbols`), `fresh`, `stale`, `partial`, `degraded`, `count`, `fetched_at`\|`updated_at`, `disclaimer` |
| 15 | `GET /v1/markets/coin-info/{BASE}` | path (A-Z0-9 only) | `name`, `symbol`, `description`, `market_cap_usd`, `market_cap_rank`, `circulating_supply`, `total_supply`, `max_supply`, `fully_diluted_valuation_usd`, `links`, `updated_at` |
| 16 | `GET /v1/manual-trades?status=ALL` | query | `trades[]` (`id`\|`trade_id`, `symbol`, `side`, `market_type`, `exchange`, `status`, `leverage`, `margin_usdt`, `quantity`, `notes`, `created_at`, `closed_at`, `realized_pnl_usdt`, `realized_r`) |
| 17 | `POST /v1/manual-trades` | trade body (client-built) | `{trade: {...}}` or the trade itself |
| 18 | `PATCH /v1/manual-trades/{id}/close` | `{exit_price}` | `{trade: {...}}` or the trade |
| 19 | `GET /v1/alerts?status=ALL` | query | `alerts[]` (`id`\|`alert_id`, `symbol`, `exchange`, `market_type`, `condition`, `repeat`, `status`, `note`, `triggered_count`, `last_triggered_at`) |
| 20 | `POST /v1/alerts` | alert body | `{alert: {...}}` or the alert |
| 21 | `PATCH /v1/alerts/{id}` | partial alert | `{alert: {...}}` or the alert |
| 22 | `DELETE /v1/alerts/{id}` | – | any 200 JSON |

Exact request bodies for 17, 20, 21 are built in the screens (not in `RupaiyyaApi.kt`); capture them with the
shadow-compare tool or read `ManualTrade`/`PriceAlert` constructors before implementing.

## Not on `API_BASE` (different hosts, separate decisions)

- **Cloud build service**, `CLOUD_BUILD_BASE` (`...rupaiyya-builder-fastapi-app...modal.run`), `cloud/CloudBuildApi.kt`:
  `GET /v1/builds`, `GET /v1/builds/{id}`, `GET /v1/builds/{id}/logs?offset=`, `POST /v1/builds/{id}/cancel`,
  `POST /v1/builds` (multipart zip), `GET /v1/builds/{id}/download`. No Firebase token is attached.
- **Direct third-party calls** from the app (no backend): Binance / Bybit / OKX / Bitget / MEXC / Gate / KuCoin public
  market-data endpoints (`data/MarketData.kt`, `data/PublicMarkets.kt`) and `api.frankfurter.dev` (USD→INR).

## Direct Firestore access in the app (must be replaced in the Android release, `data/TradingRepository.kt`)

Snapshot listeners / reads on: `signals` (OPEN, ordered by `created_at`, limit 100/400; plus a one-shot
`fetchLiveSignalsOnce()` fallback that sets `eligible = isOpen` and `user_status = null`), `users/{uid}`,
`users/{uid}/user_trades`, `users/{uid}/manual_trades`, `users/{uid}/alerts`, `config/trading`, and
`app_state/{catalogue,pulse,news}`. FCM topic `signals` is subscribed in `AppViewModel.kt`.
