//! Replay for BULK's repeated `l2Snapshot` full images and `trades`.
//!
//! Both use the shared level archive: a full image is a `Snapshot`, a trade
//! is a `Trade` with the aggressor side. BULK sends an image about every
//! 200 ms, so replay seeds from the newest archived snapshot at or before the
//! start (`seeds_from_snapshot`), which is always within the seed lookback.
//!
//! `timestampNs` is the book's nanosecond venue timestamp, or the trade's
//! millisecond venue time converted to nanoseconds; the packet clock is
//! `receivedTimestampNs`, the recorder's socket-read time.

use super::continuation::ReplayContinuation;
use super::level_archive::{LevelArchive, load_venue_events_packets};
use crate::level_events::ArchivedTradeSide;
use anyhow::Result;
use monte_core::{InstrumentId, Side, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use std::path::Path;

#[cfg(feature = "profiling")]
use super::HistoricalReplayProfile;

const ARCHIVE: LevelArchive = LevelArchive {
    trade_side: ArchivedTradeSide::Aggressor,
    // BULK archives no trade type; every public print is an order-book trade.
    book_trade_type: None,
    // l2Snapshot is a full image every ~200 ms.
    seeds_from_snapshot: true,
};

pub(crate) struct BulkHistoricalSource;

impl BulkHistoricalSource {
    #[allow(clippy::too_many_arguments)]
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
        load_venue_events_packets(
            &ARCHIVE,
            market_data_root,
            "bulk",
            "BULK",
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

/// One recorded BULK event on the replay clock (receive time), used by the
/// recorder's live normalizer so the live stream carries exactly what replay
/// builds.
#[derive(Clone, Debug)]
pub(crate) struct BulkRawEvent {
    pub(crate) timestamp_ns: i64,
    pub(crate) venue_timestamp_ns: Option<i64>,
    pub(crate) kind: BulkEventKind,
}

/// The archived payload as the recorder normalizes it. This mirrors the
/// level-archive payload union, but keeps the trade fields BULK archives in
/// `extra` out of the replay path.
#[derive(Clone, Debug)]
pub(crate) enum BulkEventKind {
    Snapshot { bids: Vec<Level>, asks: Vec<Level> },
    Trade { side: Side, price: f64, size: f64 },
}

pub(crate) use crate::level_events::Level;

impl BulkRawEvent {
    pub(crate) fn into_updates(self, instrument: InstrumentId) -> Result<Vec<MarketDataUpdate>> {
        let timestamp = Timestamp::try_from(self.timestamp_ns)
            .map_err(|_| anyhow::anyhow!("market-data timestamp is negative"))?;
        let mut updates = match self.kind {
            BulkEventKind::Snapshot { bids, asks } => {
                vec![MarketDataUpdate::book_snapshot(
                    monte_engine::BookSnapshot::new(
                        timestamp,
                        instrument,
                        bids.into_iter().map(|level| {
                            monte_feed::FeedBookLevel::aggregate(level.price, level.size)
                        }),
                        asks.into_iter().map(|level| {
                            monte_feed::FeedBookLevel::aggregate(level.price, level.size)
                        }),
                    ),
                )]
            }
            BulkEventKind::Trade { side, price, size } => {
                if price <= 0.0 || size <= 0.0 {
                    Vec::new()
                } else {
                    vec![MarketDataUpdate::public_trade_update(
                        instrument,
                        monte_feed::PublicTradeUpdate::TradeUpdate(monte_feed::TradeUpdate::new(
                            timestamp, side, price, size,
                        )),
                    )]
                }
            }
        };
        super::mark_venue_time(&mut updates, self.venue_timestamp_ns);
        Ok(updates)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn level(price: f64, size: f64) -> Level {
        Level { price, size }
    }

    #[test]
    fn full_images_replace_the_book_and_trades_keep_aggressor_side() {
        let instrument = InstrumentId::from("BULK.BTCUSDP");
        let snapshot = BulkRawEvent {
            timestamp_ns: 1_000,
            venue_timestamp_ns: Some(900),
            kind: BulkEventKind::Snapshot {
                bids: vec![level(100.0, 1.0), level(99.0, 2.0)],
                asks: vec![level(101.0, 3.0)],
            },
        }
        .into_updates(instrument.clone())
        .unwrap();
        let book = snapshot[0].as_book_snapshot().unwrap();
        assert_eq!(book.bids[0].price, 100.0);
        assert_eq!(book.asks[0].price, 101.0);
        assert_eq!(snapshot[0].header.venue_timestamp_ns, Some(900));

        let buy = BulkRawEvent {
            timestamp_ns: 2_000,
            venue_timestamp_ns: Some(1_500_000_000),
            kind: BulkEventKind::Trade {
                side: Side::Buy,
                price: 101.0,
                size: 0.5,
            },
        }
        .into_updates(instrument)
        .unwrap();
        match &buy[0].payload {
            monte_engine::MarketDataUpdatePayload::PublicTrade(
                monte_feed::PublicTradeUpdate::TradeUpdate(trade),
            ) => {
                assert_eq!(trade.side, Side::Buy);
                assert_eq!(trade.price, 101.0);
                assert_eq!(trade.size, 0.5);
            }
            other => panic!("expected trade, got {other:?}"),
        }
    }

    #[test]
    fn empty_image_is_an_unseed_marker() {
        let updates = BulkRawEvent {
            timestamp_ns: 1,
            venue_timestamp_ns: None,
            kind: BulkEventKind::Snapshot {
                bids: vec![],
                asks: vec![],
            },
        }
        .into_updates(InstrumentId::from("BULK.BTCUSDP"))
        .unwrap();
        let book = updates[0].as_book_snapshot().unwrap();
        assert!(book.bids.is_empty() && book.asks.is_empty());
    }
}
