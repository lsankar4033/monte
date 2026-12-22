# Phemex Market Data

Public Phemex spot and USD-M linear-perpetual market data over `wss://ws.phemex.com`: 30-level order books plus trades, with venue snapshots every ~60 seconds. Records only; no order-entry adapter.

| | |
| --- | --- |
| **Products & IDs** | Spot (`PHEMEX.BTCUSDT`, native `sBTCUSDT`) and linear perps (`PHEMEX.BTCUSDTP`, native `BTCUSDT`), resolved through `GET /public/products` |
| **Book** | 30-level snapshot on subscribe, ~20 ms incremental absolute levels, and unsolicited full snapshots every ~60 s; capped in the feed by `max_book_depth_bps` |
| **Trades vs. book** | **No local cleaning** (`trades_lead_the_book = false`): same-sequence book/trade pairs and mixed arrival order were observed; measure before enabling |
| **Per-event updates** | Book and trades are separate 20 ms batches; trade rows are individual fills; historical trades are sent on subscribe and must be dropped |
| **Same-event correlation** | **Partial** — both streams carry per-symbol monotonic `sequence`, but it is not contiguous and does not uniquely order events within a batch |
| **Clock** | Replay on `receivedTimestampNs`; book `timestamp` / trade-row timestamp in `timestampNs`; perp `dts` in `eventTimestampNs` and `mts` in `matchingTimestampNs`; `supports_venue_time = false` |
| **Seeding & backfill** | Venue subscribe/60 s snapshots plus synthetic minute images; sequence decrease emits an empty unseed marker and resubscribes; **live-only** |
| **Simulation & trading** | Signals/recordings only; no queue model or order entry |
| **Units** | Base units (`BASE_UNIT_VENUES`) for spot and `PerpetualV2`; classic inverse COIN-M is rejected |
| **Config hot-reload** | Yes — adding instruments to a category's file takes effect within 60 s; category is one unit per connection |

::: warning Watch out
- **Sequence is monotonic, not contiguous.** Phemex advances `sequence` for events not delivered on this symbol's book; increments of 1–399 were measured. A jump is not a gap. Only a decrease invalidates the book.
- **Periodic snapshots can equal the previous sequence.** A full 60 s snapshot at the same sequence refreshes the book rather than being stale.
- **Trade subscribe sends history.** The whole `type: "snapshot"` trade message is dropped; it is not live flow and must never be archived as such.
- **Spot scaling is currency-specific.** Prices use `priceScale`; quantities use the **base currency's `valueScale`** (2, 3, 4, 6, or 8), not a universal 1e8. Linear perps use real-value `Rp`/`Rq` strings.
- **No public trade ID.** The synthetic ID is for stable labeling only; identical prints must not be deduped.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"category": "spot"|"perp", "symbol": "sBTCUSDT"|"BTCUSDT"}`. `PHEMEX_CATEGORY` selects one category per unit.
- **Resolver:** `/public/products` mixes spot rows with classic inverse contracts; the resolver filters to `Spot` and `PerpetualV2`, requires `Listed`, validates quote/settlement currencies, and rejects synthetic base names it cannot name safely.
- **Instrument ID:** spot `PHEMEX.<BASE><QUOTE>`; linear perp `PHEMEX.<BASE><QUOTE>P`.
- **Market definitions:** include category, native symbol, tick/step, minimum notional, spot `priceScale`/`valueScale`, and are embedded in each segment header.

### Book

- Spot uses `orderbook.subscribe`, perp `orderbook_p.subscribe`. Both send an immediate 30-level snapshot, ~20 ms incremental changes, and full snapshots about every 60 s.
- The shared sequenced-book runtime uses `SequencePolicy::Monotonic`: increases apply, equal is a duplicate, a decrease unseeds/resubscribes. Gate and KuCoin retain their contiguous `first/last` policy.
- `caps_book_depth = true`, `feed_waits_for_a_snapshot = true` because the recorder also writes synthetic minute images.

### Trades and book alignment

- Spot: `trade.subscribe`; perp: `trade_p.subscribe`. The subscribe snapshot is suppressed; live `incremental` rows are archived in base units with aggressor side from `Buy`/`Sell`.
- Trade rows carry no venue trade ID; a stable `timestamp:side:price:size` is assigned without deduping identical prints.
- `trades_lead_the_book = false` until a multi-hour measurement shows the book does not already reflect the trade.

### Clock and latency

- Replay uses `receivedTimestampNs`. `timestampNs` is book `timestamp` or per-trade execution time. Perp `dts` is publish time (`eventTimestampNs`), `mts` matching time (`matchingTimestampNs`, archive-only).
- Spot book timestamps are publish time while spot trades carry execution timestamps, so there is no single venue clock across book and trades (`supports_venue_time = false`).

## Gaps and Validity

- On a sequence decrease: invalidate the merged depth, emit an empty `Snapshot`, unsubscribe/re-subscribe the book only (leaving trades subscribed so history is not replayed). Three consecutive gaps terminate the recorder.
- Any close/read error exits so systemd restarts it. The recorder sends `server.ping` every 5 s.
- `SourceExchange::Phemex`: `caps_book_depth = true`, `feed_waits_for_a_snapshot = true`, `trades_lead_the_book = false`, `trades_lead_the_book_by_sequence = false`.

## Recording and Development

```json
{
  "name": "phemex-perp",
  "binary": "phemex_recorder",
  "extra_env": {"PHEMEX_CATEGORY": "perp"},
  "instruments": [
    {"category": "perp", "symbol": "BTCUSDT"},
    {"category": "perp", "symbol": "ETHUSDT"}
  ]
}
```

Use `PHEMEX_CATEGORY=spot`, native `sBTCUSDT` symbols, and a separate unit for spot.

- **Binary:** `phemex_recorder`; definitions in `crates/venues/src/phemex.rs`, recorder in `crates/market_data/src/phemex/`, replay in `crates/market_data/src/replay/phemex.rs`.
- **Required env:** `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`, `PHEMEX_CATEGORY`; optional `PHEMEX_WS_URL`, `PHEMEX_REST_URL`, `PHEMEX_OBU_DEPTH=30`, `RUN_SECONDS`, `SEGMENT_SECONDS`, `AVRO_CODEC`.
- **Output:** `phemex/<category>/events/<native_symbol>/YYYY/MM/DD/<start>_<end>.avro`, schema `phemex_market_event.avsc`.
- **Fees:** VIP 0 contract 1.0 bp maker / 6.0 bp taker; spot 10 / 10 bp (Phemex fee structure, 2026-02-12 schedule read 2026-12-22).
- **Live fixtures:** real `PHEMEX.BTCUSDT` and `PHEMEX.BTCUSDTP` captures under `tests/fixtures/market_data/phemex/`, covered by `tests/test_longtail_signal_sampling.py`.

### Live smoke test

```bash
printf '{"instruments":[{"category":"perp","symbol":"BTCUSDT"}]}\n' > /tmp/phemex-instruments.json
MARKET_DATA_ROOT=/tmp/phemex-md \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/phemex-instruments.json \
PHEMEX_CATEGORY=perp \
RUN_SECONDS=60 \
cargo run -p monte-market-data-recorder --bin phemex_recorder
```

### Venue documentation

- [Phemex API reference](https://phemex-docs.github.io/)
- [Public contract API](https://github.com/phemex/phemex-api-docs/blob/master/Public-Contract-API-en.md)
- [Public spot API](https://github.com/phemex/phemex-api-docs/blob/master/Public-Spot-API-en.md)
