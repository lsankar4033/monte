"""Signal sampling smoke tests for the new long-tail recorders.

The fixtures are short, real public captures made with the recorders in this
branch (2026-12-22):

- RISEx: 2,425 rows, including checksummed book updates and trades.
- BULK: 504 rows of full `l2Snapshot` images and trades.
- Phemex: 45 s of spot `sBTCUSDT` and perp `BTCUSDT`.

They verify deterministic replay and normalized book/trade invariants. They
are intentionally small; research runs belong on the full live recordings.
"""
from __future__ import annotations

import csv
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    ClockSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from monte.signals import BookField, TradeAttrImpulse
from tests.signal_sampling_fixture import assert_matches_fixture

ROOT = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = ROOT / "tests" / "fixtures" / "market_data"
FIXTURES = ROOT / "tests" / "fixtures"

CASES = {
    "RISEX.BTCUSDCP": {
        "stem": "risex_btcusdcp_2026-12-22_211021_211220",
        "start": "2026-12-22T21:10:21.309873000Z",
        "end": "2026-12-22T21:12:20.980512000Z",
    },
    "BULK.BTCUSDP": {
        "stem": "bulk_btcusdp_2026-12-22_214905_214951",
        "start": "2026-12-22T21:49:05.178116000Z",
        "end": "2026-12-22T21:49:51.463591000Z",
    },
    "PHEMEX.BTCUSDT": {
        "stem": "phemex_btcusdt_spot_2026-12-22_215155_215240",
        "start": "2026-12-22T21:51:55.041517000Z",
        "end": "2026-12-22T21:52:40.675743000Z",
    },
    "PHEMEX.BTCUSDTP": {
        "stem": "phemex_btcusdtp_perp_2026-12-22_215155_215240",
        "start": "2026-12-22T21:51:55.041198000Z",
        "end": "2026-12-22T21:52:40.684319000Z",
    },
}


def _sample(instrument: str, start: str, end: str, output_path: Path) -> str:
    fields = [
        BookField(instrument, "bid", "price", 0),
        BookField(instrument, "bid", "quantity", 0),
        BookField(instrument, "ask", "quantity", 0),
        BookField(instrument, "ask", "price", 0),
        TradeAttrImpulse(instrument, "signed_quantity"),
        TradeAttrImpulse(instrument, "price"),
    ]
    spec = SignalSamplingSpec(
        signals=fields,
        output_signals=fields,
        samplers=[ClockSampler(interval_ms=1000), TradeSampler(instrument)],
        start_ts=start,
        end_ts=end,
        output_path=str(output_path),
        output_format="csv",
    )
    SignalSampling.run(
        spec,
        binary_path=os.environ.get("MONTE_SIGNAL_SAMPLING_BINARY"),
        env={"MARKET_DATA_ROOT": MARKET_DATA_ROOT},
    )
    return output_path.read_text()


class LongtailSignalSamplingTests(unittest.TestCase):
    def _check(self, instrument: str) -> None:
        case = CASES[instrument]
        with TemporaryDirectory() as tmp:
            first = _sample(instrument, case["start"], case["end"], Path(tmp) / "a.csv")
            second = _sample(instrument, case["start"], case["end"], Path(tmp) / "b.csv")
        self.assertEqual(first, second, f"{instrument} replay is not deterministic")
        rows = list(csv.DictReader(first.splitlines()))
        # Clock rows before the first book snapshot carry no price, exactly as
        # in a live feed that has not seeded yet. Validate the seeded rows.
        seeded = [row for row in rows if row["best_bid_price_0"]]
        self.assertGreaterEqual(len(seeded), 20, f"{instrument} needs >=20 seeded rows")
        for row in seeded:
            bid = float(row["best_bid_price_0"])
            ask = float(row["best_ask_price_0"])
            self.assertGreater(bid, 0.0)
            self.assertGreater(ask, bid, f"{instrument} crossed/locked at {row['timestamp']}")
            self.assertGreater(float(row["best_bid_quantity_0"]), 0.0)
            self.assertGreater(float(row["best_ask_quantity_0"]), 0.0)
            trade_price = float(row["trade_price"])
            self.assertGreaterEqual(trade_price, 0.0)
        assert_matches_fixture(self, first, FIXTURES / f"{case['stem']}.csv")

    def test_risex_btcusdcp_sampling(self) -> None:
        self._check("RISEX.BTCUSDCP")

    def test_bulk_btcusdp_sampling(self) -> None:
        self._check("BULK.BTCUSDP")

    def test_phemex_btcusdt_spot_sampling(self) -> None:
        self._check("PHEMEX.BTCUSDT")

    def test_phemex_btcusdtp_perp_sampling(self) -> None:
        self._check("PHEMEX.BTCUSDTP")


if __name__ == "__main__":
    unittest.main()
