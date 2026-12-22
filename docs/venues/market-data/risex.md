# RISEx Market Data

Public perpetual market data for **RISEx** on RISE Chain: full order-book snapshots, checksummed level updates, and trades over `wss://ws.rise.trade/ws`. Records only; no order-entry adapter.

| | |
| --- | --- |
| **Products & IDs** | USDC perpetuals (`RISEX.BTCUSDCP`, `RISEX.ONDOUSDCP`), native `{"market_id": 1}` resolved through `GET /v1/markets` |
| **Book** | Full snapshot on subscribe, then coalesced absolute level changes with a full-book CRC32 and `(block_number, log_index)`; capped in the feed by `max_book_depth_bps` |
| **Trades vs. book** | **No local cleaning** (`trades_lead_the_book = false`): in a 180 s probe 15.3% of fills arrived before the book update reflecting them |
| **Per-event updates** | Book updates are coalesced (~50 ms under load) and may cover several transactions; trades are one row per fill but several fills can share one match log |
| **Same-event correlation** | **Partial** — trade `id`, maker/taker order IDs, addresses, `tx_hash`, block and block-wide log index; book carries the latest block/log covered, not each constituent transaction |
| **Clock** | Replay on `receivedTimestampNs`; `worker_timestamp` in `timestampNs`; `supports_venue_time = false` because worker/build time is not execution time |
| **Seeding & backfill** | Venue snapshot on subscribe plus synthetic one-minute images; checksum mismatch emits an empty-snapshot unseed marker and resubscribes; **book is live-only**, while public REST trade history can reconcile/backfill trades |
| **Simulation & trading** | Signals/recordings only; no queue model or order entry |
| **Units** | Base units (`BASE_UNIT_VENUES`) |
| **Config hot-reload** | Yes — adding `market_id` entries takes effect within 60 s |

::: warning Watch out
- **No WebSocket resume.** Reconnect starts fresh; the recorder exits on socket end so the gap appears in segment names.
- **Checksum is the loss detector.** There is no feed sequence number. The recorder maintains the full uncapped book, validates CRC32 after every update, and unseeds/resubscribes on a mismatch. A matching checksum does not prove no earlier transient gap occurred.
- **`worker_timestamp` is not execution time.** It ran about 1.44 s before block time at the median in the validation sample. Replay stays on receive time.
- **Coalesced level changes are not cancels.** A level reduction can contain trades and/or cancels. Trade rows need not be unique by `(tx_hash, log_index)`; use `data.id`.
- **XLP/Fuse/external maker identity is not on the public feed.** Maker addresses are preserved, but must be labelled independently before attributing replenishment to a vault or external market maker.
- **Public-mempool MEV is acknowledged.** RISE's security policy excludes public-mempool front-running/sandwiching from scope. The public feed does not reveal pre-match cancellations or sequencing.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"market_id": 1}`. The resolver rejects spot IDs (`0x8000 | index`), inactive/locked markets, non-USDC quotes, missing categories, and malformed tick/size grids.
- **Instrument ID:** `RISEX.<BASE><QUOTE>P` from `config.name` (`BTC/USDC` → `RISEX.BTCUSDCP`). Market directories use the native ID so renames/deprecations cannot collide.
- **Market definitions:** each segment header carries the native ID, category, tick/step, minimum order size, leverage/risk fields, and launch time.

### Book

- One `orderbook` subscription sends a full snapshot per market, then absolute level changes. `quantity: "0"` removes a level; level `order_count` is archived even though the shared replay level model does not yet expose it.
- The full local book computes the venue's CRC32 over exact 1e18-scaled price/quantity strings. A depth-capped feed book is not sufficient for validation.
- The recorder writes synthetic whole-book images every minute, so replay seeds close to an arbitrary start (`feed_waits_for_a_snapshot = true`).

### Trades and book alignment

- Public trades carry maker/taker order IDs and addresses, `maker_side`, price, size, actual USDC fee amounts (negative maker values are rebates), liquidation fee, `tx_hash`, block, and log index.
- Aggressor side is the **opposite** of `maker_side`: maker buy → taker sell, maker sell → taker buy. `data.id` is the unique trade key.
- `trades_lead_the_book` stays off until a longer live measurement supports it.

### Clock and latency

- `receivedTimestampNs` is the replay clock. `worker_timestamp` is archived as the live venue timestamp but is a server worker/build clock, not execution time; `supports_venue_time = false`.
- Public REST trade-history rows use block time (`time`, ns) and are suitable for trade-gap reconciliation. Book history is not available through the documented public REST API.

## Gaps and Validity

- On checksum mismatch or backward `(block, log)` position, the recorder invalidates the local book, emits an empty `Snapshot`, and unsubscribes/re-subscribes the orderbook channel. Three consecutive checksum failures terminate the recorder.
- The socket has protocol ping/pong and optional JSON ping; there is no resume token. The recorder exits on close/read error and systemd restarts it.
- `SourceExchange::Risex`: `caps_book_depth = true`, `feed_waits_for_a_snapshot = true`, `trades_lead_the_book = false`, `trades_lead_the_book_by_sequence = false`.

## Recording and Development

```json
{
  "name": "risex",
  "binary": "risex_recorder",
  "instruments": [
    {"market_id": 1},
    {"market_id": 9},
    {"market_id": 44}
  ]
}
```

- **Binary:** `risex_recorder`; definitions in `crates/venues/src/risex.rs`, recorder in `crates/market_data/src/risex/`, replay in `crates/market_data/src/replay/risex.rs`.
- **Required env:** `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`; optional `RISEX_WS_URL`, `RISEX_REST_URL`, `RUN_SECONDS`, `SEGMENT_SECONDS` (900), `AVRO_CODEC`.
- **Output:** `risex/perp/events/<market_id>/YYYY/MM/DD/<start>_<end>.avro`, schema `risex_market_event.avsc`.
- **Fees:** tier 1 defaults are 1.0 bp maker / 3.0 bp taker (`docs.risechain.com/docs/risex/trading/fees`, read 2026-12-22). Actual public trade fees belong to the accounts in the print and are not charged to a simulated strategy.
- **Live fixture:** 2,425-row `RISEX.BTCUSDCP` capture under `tests/fixtures/market_data/risex/`, covered by `tests/test_longtail_signal_sampling.py`.

### Live smoke test

```bash
printf '{"instruments":[{"market_id":1}]}\n' > /tmp/risex-instruments.json
MARKET_DATA_ROOT=/tmp/risex-md \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/risex-instruments.json \
RUN_SECONDS=60 \
cargo run -p monte-market-data-recorder --bin risex_recorder
```

### Venue documentation

- [RISEx API reference](https://developer.rise.trade/reference/general-information)
- [Order-book channel](https://developer.rise.trade/reference/orderbook-channel.md)
- [Trades channel](https://developer.rise.trade/reference/trades-channel.md)
- [RISEx architecture](https://docs.risechain.com/docs/risex/about/Architecture)
- [Fees](https://docs.risechain.com/docs/risex/trading/fees)
