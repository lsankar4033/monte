use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_level_packets};
use crate::level_events::ArchivedTradeSide;
use anyhow::Result;
use monte_core::{InstrumentId, Timestamp};
use monte_engine::MarketDataPacket;
use std::path::{Path, PathBuf};

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;
use super::recorded_markets::find_market_dir;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    // Phemex's public trade channels print order-book trades.
    book_trade_type: None,
    // The Phemex recorder writes a full book snapshot on subscribe and every
    // minute, plus Phemex's own 60-second snapshots.
    seeds_from_snapshot: true,
};

pub(crate) struct PhemexHistoricalSource;

impl PhemexHistoricalSource {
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
            &market_dir(market_data_root, instrument)?,
            instrument,
            start_ns,
            end_ns,
            require_end_coverage,
            continuation,
            #[cfg(feature = "profiling")]
            profile,
        )
    }
}

/// The market directory `instrument` is recorded in, named by its newest
/// segment's `market_definition` header.
fn market_dir(market_data_root: &Path, instrument: &InstrumentId) -> Result<PathBuf> {
    find_market_dir(
        market_data_root,
        "phemex",
        &["spot", "perp"],
        "PHEMEX",
        instrument.as_str(),
    )
}
