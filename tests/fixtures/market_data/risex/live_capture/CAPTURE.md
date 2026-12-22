# RISEx live fixture

Captured 2026-12-22 from the public RISEx mainnet WebSocket for
`RISEX.BTCUSDCP` (native `market_id` 1), using this branch's
`risex_recorder` in an isolated integration build.

- Start (first receive timestamp): `1797973821309873000`
  (2026-12-22 21:10:21.309873 UTC)
- End (last receive timestamp): `1797973940980512000`
  (2026-12-22 21:12:20.980512 UTC)
- Rows: 2,425 = 2,346 `L2Update`, 76 `Trade`, 3 `Snapshot`
- The three snapshots are the subscribe snapshot and two synthetic minute
  images.
- All 2,346 full-book CRC32 checksums match the venue values; all 76 trade
  IDs are unique; no crossed/locked books occur in the capture.
- Capture command environment: `MARKET_DATA_SEGMENT_SPOOL=none`,
  `MARKET_DATA_CONFIG_REFRESH_SECONDS=0`, `RUN_SECONDS=120`,
  `MARKET_DATA_RECORDED_INSTRUMENTS={"instruments":[{"market_id":1}]}`.
