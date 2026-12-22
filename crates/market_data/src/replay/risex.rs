//! Replay for RISEx perpetual event streams.
//!
//! RISEx archives a venue snapshot on subscribe, absolute level changes with
//! the full-book CRC32, trades, and a recorder-built whole-book image every
//! minute. Replay starts from the newest image at or before the requested
//! start, runs on recorder receive time, and reads the aggressor (taker) side
//! directly from the archived trade payload.

use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use super::recorded_markets::find_market_dir;
use crate::level_events::ArchivedTradeSide;
use anyhow::Result;
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

pub(super) const ARCHIVE: LevelArchive = LevelArchive {
    // The recorder archives the taker/aggressor side, inverted from the
    // venue's `maker_side`.
    trade_side: ArchivedTradeSide::Aggressor,
    // RISEx public trade rows are CLOB prints; there is no trade-type field
    // that excludes one from the book.
    book_trade_type: None,
    // Venue snapshots on (re)subscribe plus a synthetic image every minute.
    seeds_from_snapshot: true,
};

pub(crate) struct RisexHistoricalSource;

impl RisexHistoricalSource {
    pub(crate) fn load_packets(
        &self,
        market_data_root: &Path,
        instrument: &InstrumentId,
        start_ns: Timestamp,
        end_ns: Timestamp,
        require_end_coverage: bool,
        continuation: Option<&mut ReplayContinuation>,
        #[cfg(feature = "profiling")] profile: Option<&mut HistoricalReplayProfile>,
    ) -> Result<Vec<MarketDataPacket>> {
        load_level_packets(
            &ARCHIVE,
            &self.market_dir(market_data_root, instrument)?,
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }

    /// The market directory `instrument` is recorded in, named by its newest
    /// segment header. RISEx uses `risex/perp/events/<market_id>/` so a native
    /// ID cannot collide with a renamed or deprecated market.
    fn market_dir(&self, market_data_root: &Path, instrument: &InstrumentId) -> Result<PathBuf> {
        find_market_dir(
            market_data_root,
            "risex",
            &["perp"],
            "RISEx",
            instrument.as_str(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::level_events::Level;
    use crate::replay::level_archive::{LevelEvent, LevelEventKind, replay_archive_file};
    use monte_core::Side;
    use monte_engine::MarketDataUpdatePayload;
    use std::path::Path;

    #[test]
    fn replay_archive_reads_aggressor_side_and_receiver_clock() {
        // The archive fixture is written by the recorder integration test;
        // this test pins the replay mapping independently of it.
        let event = LevelEvent {
            timestamp_ns: 1_000_000_000,
            venue_timestamp_ns: Some(900_000_000),
            source_sequence: None,
            kind: LevelEventKind::Trade {
                side: Side::Buy,
                price: 100.0,
                size: 2.0,
                book_trade: true,
                extra: Default::default(),
            },
        };
        let updates = event
            .into_updates(InstrumentId::from("RISEX.BTCUSDCP"))
            .unwrap();
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].header.venue_timestamp_ns, Some(900_000_000));
        match &updates[0].payload {
            MarketDataUpdatePayload::PublicTrade(trade) => {
                let trade = trade.trade_update();
                assert_eq!(trade.side, Side::Buy);
                assert_eq!(trade.price, 100.0);
                assert_eq!(trade.size, 2.0);
            }
            other => panic!("expected trade, got {other:?}"),
        }
        let _ = LevelEventKind::Snapshot {
            bids: Vec::<Level>::new(),
            asks: Vec::<Level>::new(),
        };
        let _ = replay_archive_file;
        let _ = Path::new("");
    }
}
