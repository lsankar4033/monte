# BULK Market Data

Public perpetual market data for **BULK** on Solana: repeated full `l2Snapshot` book images and stateless trades over `wss://mainnet-ws1.bulk.trade`. Records only; no order-entry adapter.

| | |
| --- | --- |
| **Products & IDs** | Perpetuals (`BULK.BTCUSDP`, `BULK.AAPLUSDP`), native `{"symbol": "BTC-USD"}` resolved through `GET /exchangeInfo` |
| **Book** | Full `l2Snapshot` images, default top 50 levels per side (`BULK_SNAPSHOT_LEVELS`, `0` = full); `l2Delta` is deliberately not recorded |
| **Trades vs. book** | **No local cleaning** pending measurement (`trades_lead_the_book = false`) |
| **Per-event updates** | Each accepted `l2Snapshot` is a complete image; trades are stateless, one message per fill (a message can carry a sweep) |
| **Same-event correlation** | **No public trade ID** — preserve `(time, symbol, price, size, maker, taker, maker_fee, taker_fee)` and receive order; same-ms fills can be distinct trades |
| **Clock** | Replay on `receivedTimestampNs`; book `timestamp` (ns) / trade `time` (ms) in `timestampNs`; `supports_venue_time = false` |
| **Seeding & backfill** | Every `l2Snapshot` is a self-healing full image; empty images unseed; **live-only** (candles exist, but no historical tick/book/trade backfill) |
| **Simulation & trading** | Signals/recordings only; no queue model or order entry |
| **Units** | Base units (`BASE_UNIT_VENUES`) |
| **Config hot-reload** | Yes — adding native symbols takes effect within 60 s |

::: warning Watch out
- **`l2Delta` has no sequence, checksum, or resume cursor.** A slow consumer can miss updates silently. The recorder therefore uses only the self-contained `l2Snapshot` stream; a later delta feed needs an independent validator.
- **A snapshot is not proof of delta continuity.** Do not treat the two streams as a sequenced handoff.
- **No public trade ID.** Identical prints can occur; never dedupe on a synthetic ID. Preserve receive order, including same-ms fills.
- **Trade silence is not staleness.** Long-tail books can update continuously while prints remain sparse. Liveness tracks book and trade frames, not trade-only activity.
- **Liquidation prints need care.** `reason_code` 1/2/3/4 marks liquidation/ADL/sweep/market-closed. Opposite-side liquidation prints can share time/price/size; do not infer one aggressor direction from the reason alone.
- **MEV-aware design.** BULK documents quorum-controlled batch admission, a taker speed bump, deterministic shuffle, and cancel/post-only priority queues. The public feed does not expose the pre-consensus pending set.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"symbol": "BTC-USD"}` resolved through `GET /exchangeInfo`; only `TRADING` markets are accepted.
- **Instrument ID:** `BULK.<BASE><QUOTE>P` (`BTC-USD` → `BULK.BTCUSDP`, `SKHYNIX-USD` → `BULK.SKHYNIXUSDP`).
- **Market definitions:** each segment header carries the native symbol, base/quote, price tick, size increment, status, and max leverage.

### Book

- `l2Snapshot` provides full book images with nanosecond timestamps. The recorder archives each image as a venue `Snapshot`; replay seeds from the newest one at/before the start.
- Default depth is 50 levels per side to bound storage. `BULK_SNAPSHOT_LEVELS=0` records the venue's full image, at substantially higher bytes/day.
- `caps_book_depth = false`: the configured image is already the complete recorded depth.

### Trades and book alignment

- `side: true` means the taker bought (aggressor Buy); `false` is an aggressor sell. Maker/taker addresses, signed USDC fees, `reason_code`, and optional `reason` are archived.
- Fees: `maker_fee`/`taker_fee` are signed settlement amounts (negative = charge, positive = rebate), not rates.
- The trade timestamp is milliseconds; the book timestamp is nanoseconds. Both map to `timestampNs`; replay still uses recorder receive time.

### Clock and latency

- `receivedTimestampNs` is the replay clock. `supports_venue_time = false` until multi-hour live data establishes clock stability.
- In the validation sample, `l2Snapshot` receive-minus-venue latency was 46 ms minimum / 145 ms median / 449 ms p95 / 1000 ms max; `l2Delta` 34 / 117 / 238 / 1008 ms.

## Gaps and Validity

- A missed `l2Snapshot` is self-healed by the next image; an empty image is archived as an unseed marker. Stale/closed books should be filtered by research rather than treated as active liquidity.
- The recorder exits on socket close/read error so systemd restarts it and the segment names expose the gap. Transport ping/pong is used; there is no market-data replay on reconnect.
- `SourceExchange::Bulk`: `caps_book_depth = false`, `feed_waits_for_a_snapshot = true`, `trades_lead_the_book = false`, `trades_lead_the_book_by_sequence = false`.

## Recording and Development

```json
{
  "name": "bulk",
  "binary": "bulk_recorder",
  "extra_env": {"BULK_SNAPSHOT_LEVELS": "50"},
  "instruments": [
    {"symbol": "BTC-USD"},
    {"symbol": "ETH-USD"},
    {"symbol": "PUMP-USD"}
  ]
}
```

- **Binary:** `bulk_recorder`; definitions in `crates/venues/src/bulk.rs`, recorder in `crates/market_data/src/bulk/`, replay in `crates/market_data/src/replay/bulk.rs`.
- **Required env:** `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`; optional `BULK_WS_URL`, `BULK_REST_URL`, `BULK_SNAPSHOT_LEVELS` (50, `0` = full), `RUN_SECONDS`, `SEGMENT_SECONDS`, `AVRO_CODEC`.
- **Output:** `bulk/events/<SYMBOL>/YYYY/MM/DD/<start>_<end>.avro`, schema `bulk_market_event.avsc`.
- **Fees:** VIP 0 defaults are 0 bp maker / 3.5 bp taker for crypto perps; TradFi taker is 1.5 bp. Actual per-fill fees remain in the archive.
- **Live fixture:** real `BULK.BTCUSDP` capture under `tests/fixtures/market_data/bulk/`, covered by `tests/test_longtail_signal_sampling.py`.

### Live smoke test

```bash
printf '{"instruments":[{"symbol":"BTC-USD"}]}\n' > /tmp/bulk-instruments.json
MARKET_DATA_ROOT=/tmp/bulk-md \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/bulk-instruments.json \
RUN_SECONDS=60 \
cargo run -p monte-market-data-recorder --bin bulk_recorder
```

### Venue documentation

- [BULK API overview](https://docs.bulk.trade/api-reference/introduction.md)
- [L2 snapshot feed](https://docs.bulk.trade/api-reference/ws-market-data/l2-orderbook.md)
- [L2 delta limitations](https://docs.bulk.trade/api-reference/ws-market-data/l2-deltas.md)
- [Trades feed](https://docs.bulk.trade/api-reference/ws-market-data/trades.md)
- [Fees](https://docs.bulk.trade/bulk-exchange/fees.md)
