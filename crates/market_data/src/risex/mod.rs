//! RISEx public perpetual market-data recorder.
//!
//! One process subscribes `orderbook` and `trades` on one public websocket,
//! writes one event stream per market (native ID directory) with a synthetic
//! minute book image, and publishes live envelopes through `LiveBatcher`.
//!
//! RISEx has no feed sequence. Book validity therefore rests on the full-book
//! CRC32: a full, uncapped local book is updated from absolute level changes and
//! checked after every update. A mismatch or a backward `(block, log)` step
//! emits an empty-snapshot unseed marker, discards the book, and resubscribes
//! the whole `orderbook` channel; repeated failures terminate the recorder.
//! `worker_timestamp` is archived as venue time but is a worker/build clock,
//! not execution time, so replay stays on recorder receive time.

mod book;
mod config;
mod parse;
mod wire;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader,
    live_updates_from_market_data_updates, new_publisher_session_id,
};
use crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV;
use crate::recorder_common::{
    IMAGE_TICK, ShutdownSignal, next_image_ns, now_timestamp_ns, optional_long_value,
    optional_string_value, periodic_images_enabled,
};
use crate::recorder_websocket::{
    DEFAULT_SILENCE_LIMIT, connect_websocket, drain_ready_frames, skip_interval,
};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, bail, ensure};
use apache_avro::{Schema, types::Value};
pub use book::{LocalBook, checksum_levels, parse_scaled_1e18};
pub use config::{Config, MarketConfig};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_core::InstrumentId;
use monte_engine::{BookSnapshot, MarketDataUpdate};
use monte_feed::{BookUpdate, FeedBookLevel, MultiLevelBookUpdate, TradeUpdate as FeedTradeUpdate};
pub use parse::{BookLevel, Control, TradeUpdate, parse_message, parse_worker_timestamp_ns};
use parse::{
    BookSnapshot as ParsedBookSnapshot, BookUpdate as ParsedBookUpdate, ParsedMessage,
    TradeUpdate as ParsedTradeUpdate,
};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use tokio::time::{Duration, Instant, interval, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// The venue as error messages name it.
const VENUE: &str = "RISEx";
const CATEGORY: &str = "perp";
/// Consecutive checksum/sequence invalidations before the recorder exits.
const MAX_CONSECUTIVE_CHECKSUM_FAILURES: u32 = 3;
/// How long an unseeded market may go without a fresh snapshot before the
/// recorder exits rather than silently skipping it.
const RESEED_TIMEOUT: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 30 });

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();
    let config = Config::from_env().await?;
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/risex_market_event.avsc"))
            .context("failed to parse RISEx Avro schema")?,
    ));
    App::from_config(config, schema)?.run().await
}

struct MarketRuntime {
    config: MarketConfig,
    instrument: InstrumentId,
    book: LocalBook,
    /// Last accepted book `(block, log)`; updates must move strictly forward.
    last_position: Option<(u64, u64)>,
    consecutive_checksum_failures: u32,
    /// Set while waiting for the snapshot that follows an unseed.
    unseeded_since: Option<Instant>,
    /// Last socket read that carried a book update for this market.
    last_book_received_ns: Option<i64>,
    next_image_ns: Option<i64>,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

struct App {
    config: Config,
    schema: &'static Schema,
    markets: HashMap<u64, MarketRuntime>,
    /// Market IDs whose subscribe ack has been validated.
    acked: HashSet<u64>,
    /// Markets that have produced their first snapshot.
    seeded: HashSet<u64>,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

impl App {
    fn from_config(config: Config, schema: &'static Schema) -> Result<Self> {
        let recording_start_ns = now_timestamp_ns()?;
        let publisher = BestEffortNatsPublisher::from_env("risex-market-data-writer");
        let publisher_session_id = new_publisher_session_id("risex");
        let mut markets = HashMap::with_capacity(config.markets.len());
        for market in &config.markets {
            let runtime = Self::build_market(
                schema,
                &config,
                market,
                recording_start_ns,
                &publisher,
                &publisher_session_id,
            )?;
            markets.insert(market.market_id, runtime);
        }
        ensure!(!markets.is_empty(), "RISEx recorder has no markets");
        Ok(Self {
            config,
            schema,
            markets,
            acked: HashSet::new(),
            seeded: HashSet::new(),
            publisher,
            publisher_session_id,
        })
    }

    fn build_market(
        schema: &'static Schema,
        config: &Config,
        market: &MarketConfig,
        recording_start_ns: i64,
        publisher: &BestEffortNatsPublisher,
        publisher_session_id: &str,
    ) -> Result<MarketRuntime> {
        let live = LiveBatcher::new(
            publisher.clone(),
            LiveEnvelopeHeader::for_market(
                "RISEX",
                &market.instrument_symbol,
                Some(CATEGORY),
                publisher_session_id,
            ),
        );
        let writer = RotatingAvroWriter::new(RotatingWriterSpec {
            schema,
            codec: config.avro_codec.codec(),
            dataset_dir: config.data_dir.join(CATEGORY).join("events"),
            market_dir: market.market_dir.clone(),
            metadata: vec![
                ("dataset_kind".to_string(), "events".to_string()),
                ("exchange".to_string(), "risex".to_string()),
                ("category".to_string(), CATEGORY.to_string()),
                ("market_id".to_string(), market.market_id.to_string()),
                ("venue_symbol".to_string(), market.venue_symbol.clone()),
                ("symbol".to_string(), market.instrument_symbol.clone()),
                ("instrument".to_string(), market.instrument.clone()),
                (
                    "market_definition".to_string(),
                    market.definition_json.clone(),
                ),
                ("schema_version".to_string(), "v1".to_string()),
            ],
            recording_start_ns,
            segment_duration: config.segment_duration,
            label: VENUE,
        });
        let writer =
            BackgroundAvroWriter::spawn(VENUE, format!("risex-avro-{}", market.market_id), writer)?;
        Ok(MarketRuntime {
            config: market.clone(),
            instrument: InstrumentId::from(market.instrument.clone()),
            book: LocalBook::default(),
            last_position: None,
            consecutive_checksum_failures: 0,
            unseeded_since: None,
            last_book_received_ns: None,
            next_image_ns: None,
            live,
            writer,
        })
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_loop().await;
        let flush_result = self.flush_live();
        let close_result = self.close_writers();
        result.and(flush_result).and(close_result)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut shutdown = ShutdownSignal::new()?;
        let (mut ws, receive_clock) = connect_websocket(&self.config.ws_url)
            .await
            .with_context(|| format!("failed to connect {}", self.config.ws_url))?;
        self.subscribe_orderbook(&mut ws).await?;
        self.subscribe_trades(&mut ws, &self.config.market_ids())
            .await?;

        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut heartbeat = skip_interval(Duration::from_secs(20));
        let mut rotate_tick = interval(Duration::from_secs(1));
        rotate_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut image_tick = interval(IMAGE_TICK);
        image_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_message = Instant::now();
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;

        loop {
            tokio::select! {
                _ = rotate_tick.tick() => {
                    if last_message.elapsed() > DEFAULT_SILENCE_LIMIT {
                        bail!("RISEx websocket silent for {}s", DEFAULT_SILENCE_LIMIT.as_secs());
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
                    self.check_reseed_timeouts()?;
                }
                _ = image_tick.tick(), if periodic_images_enabled() => {
                    self.write_due_images(now_timestamp_ns()?)?;
                }
                refresh = recv_refresh(&mut config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(&mut ws, new_config).await?;
                    } else {
                        config_refresh = None;
                    }
                }
                _ = shutdown.recv() => break,
                _ = async {
                    match stop_at {
                        Some(stop_at) => sleep_until(stop_at).await,
                        None => std::future::pending::<()>().await,
                    }
                } => break,
                _ = heartbeat.tick() => {
                    ws.send(Message::Text(json!({"method":"ping"}).to_string().into()))
                        .await
                        .context("failed to send RISEx ping")?;
                }
                message = ws.next() => {
                    last_message = Instant::now();
                    let mut need_book_resubscribe = false;
                    drain_ready_frames(&mut ws, &receive_clock, message, VENUE, |text, received_ns| {
                        need_book_resubscribe |= self.handle_text(text, received_ns)?;
                        Ok(())
                    })
                    .await?;
                    if need_book_resubscribe {
                        self.resubscribe_orderbook(&mut ws).await?;
                    }
                }
            }
            self.flush_live()?;
        }
        Ok(())
    }

    async fn subscribe_orderbook<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let ids = self.config.market_ids();
        self.send_subscribe(ws, "orderbook", &ids).await
    }

    async fn subscribe_trades<S>(&mut self, ws: &mut S, market_ids: &[u64]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        self.send_subscribe(ws, "trades", market_ids).await
    }

    async fn send_subscribe<S>(&self, ws: &mut S, channel: &str, market_ids: &[u64]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let request = json!({
            "method": "subscribe",
            "params": {"channel": channel, "market_ids": market_ids},
        });
        ws.send(Message::Text(request.to_string().into()))
            .await
            .with_context(|| format!("failed to subscribe RISEx {channel}"))?;
        Ok(())
    }

    /// Unsubscribe (which drops the whole orderbook channel) then re-subscribe.
    /// A plain re-subscribe would not resend snapshots for followed IDs.
    async fn resubscribe_orderbook<S>(&mut self, ws: &mut S) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        let request = json!({"method":"unsubscribe","params":{"channel":"orderbook"}});
        ws.send(Message::Text(request.to_string().into()))
            .await
            .context("failed to unsubscribe RISEx orderbook")?;
        self.acked.clear();
        self.subscribe_orderbook(ws).await?;
        Ok(())
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.config.ws_url {
            eprintln!("RISEx ws URL changed; restart required to apply");
            return Ok(());
        }
        let now_ns = now_timestamp_ns()?;
        let mut added = Vec::new();
        for market in &new_config.markets {
            if self.markets.contains_key(&market.market_id) {
                continue;
            }
            let runtime = Self::build_market(
                self.schema,
                &new_config,
                market,
                now_ns,
                &self.publisher,
                &self.publisher_session_id,
            )?;
            self.markets.insert(market.market_id, runtime);
            added.push(market.market_id);
        }
        self.config = new_config;
        if added.is_empty() {
            return Ok(());
        }
        // Orderbook subscription merges IDs and snapshots only newly added ones;
        // trades has one filter per connection, so a replace sends the full set.
        self.send_subscribe(ws, "orderbook", &added).await?;
        let all_ids = self.config.market_ids();
        self.send_subscribe(ws, "trades", &all_ids).await?;
        for id in &added {
            self.seeded.remove(id);
        }
        eprintln!(
            "RISEx hot-added markets {added:?}; trades filter now covers {} markets",
            all_ids.len()
        );
        Ok(())
    }

    /// Handle one text frame. Returns whether the orderbook must be
    /// unsubscribed/re-subscribed.
    fn handle_text(&mut self, text: &str, received_ns: i64) -> Result<bool> {
        match parse::parse_message(text, received_ns)? {
            ParsedMessage::Control(_) => Ok(false),
            ParsedMessage::Ack(ack) => {
                self.handle_ack(ack, text)?;
                Ok(false)
            }
            ParsedMessage::BookSnapshot(snapshot) => {
                self.handle_snapshot(snapshot, received_ns)?;
                Ok(false)
            }
            ParsedMessage::BookUpdate(update) => self.handle_update(update, received_ns),
            ParsedMessage::Trade(trade) => {
                self.handle_trade(trade, received_ns)?;
                Ok(false)
            }
        }
    }

    fn handle_ack(&mut self, ack: parse::Ack, raw: &str) -> Result<()> {
        if ack.status != "success" {
            bail!(
                "RISEx subscribe rejected for channel {}: {}",
                ack.channel.as_deref().unwrap_or("?"),
                ack.message.as_deref().unwrap_or(raw)
            );
        }
        let channel = ack.channel.as_deref().unwrap_or("");
        let ids = ack.market_ids.unwrap_or_default();
        if channel == "orderbook" {
            for id in ids {
                if self.markets.contains_key(&id) {
                    self.acked.insert(id);
                }
            }
        } else if channel == "trades" {
            for &id in self.markets.keys() {
                if !ids.contains(&id) {
                    bail!("RISEx trades ack did not echo market_id {id}: {raw}");
                }
            }
        }
        Ok(())
    }

    fn handle_snapshot(&mut self, snapshot: ParsedBookSnapshot, received_ns: i64) -> Result<()> {
        let Some(market) = self.markets.get_mut(&snapshot.market_id) else {
            return Ok(());
        };
        if let Some(expected) = snapshot.level_count {
            ensure!(
                expected as usize == snapshot.bids.len() + snapshot.asks.len(),
                "RISEx {} snapshot level_count {expected} != {} bids + {} asks",
                market.config.instrument,
                snapshot.bids.len(),
                snapshot.asks.len()
            );
        }
        market.book = LocalBook::from_snapshot(&snapshot.bids, &snapshot.asks)?;
        market.last_position = Some((snapshot.block_number, snapshot.log_index));
        market.last_book_received_ns = Some(received_ns);
        market.next_image_ns = Some(next_image_ns(received_ns));
        market.unseeded_since = None;
        market.consecutive_checksum_failures = 0;
        self.seeded.insert(snapshot.market_id);

        let timestamp_ns = snapshot.worker_timestamp_ns.unwrap_or(received_ns);
        let payload = LevelPayload::Snapshot {
            bids: snapshot
                .bids
                .iter()
                .map(|level| crate::level_events::Level {
                    price: level.price,
                    size: level.size,
                })
                .collect(),
            asks: snapshot
                .asks
                .iter()
                .map(|level| crate::level_events::Level {
                    price: level.price,
                    size: level.size,
                })
                .collect(),
        };
        let order_counts = OrderCountArchive::Snapshot {
            bids: snapshot
                .bids
                .iter()
                .map(|level| level.order_count)
                .collect(),
            asks: snapshot
                .asks
                .iter()
                .map(|level| level.order_count)
                .collect(),
        };
        let updates = book_updates(
            market,
            received_ns,
            snapshot.worker_timestamp_ns,
            LevelKind::VenueSnapshot,
            &snapshot.bids,
            &snapshot.asks,
        )?;
        append_event(
            market,
            timestamp_ns,
            received_ns,
            None,
            Some((snapshot.block_number, snapshot.log_index)),
            snapshot.level_count.and_then(|n| i64::try_from(n).ok()),
            None,
            None,
            payload,
            order_counts,
            updates,
        )?;
        Ok(())
    }

    fn handle_update(&mut self, update: ParsedBookUpdate, received_ns: i64) -> Result<bool> {
        let Some(market) = self.markets.get_mut(&update.market_id) else {
            return Ok(false);
        };
        let position = (update.block_number, update.log_index);
        let strictly_forward = market
            .last_position
            .is_none_or(|previous| position > previous);
        if !strictly_forward {
            // Equal/backward block/log: ignore rather than risk applying an
            // already-reflected coalesced state.
            eprintln!(
                "RISEx {} ignored non-forward book position {position:?} after {:?}",
                market.config.instrument, market.last_position
            );
            return Ok(false);
        }
        if !market.book.is_seeded() {
            // An update before its snapshot is not proof of the full book.
            return Ok(false);
        }
        let mut next = market.book.clone();
        let parsed_levels = next.apply_updates(&update.bids, &update.asks)?;
        let checksum = next.checksum();
        if checksum != update.checksum {
            let failures = market.consecutive_checksum_failures.saturating_add(1);
            market.consecutive_checksum_failures = failures;
            eprintln!(
                "RISEx {} checksum mismatch at {position:?}: local {checksum}, venue {} ({failures}/{MAX_CONSECUTIVE_CHECKSUM_FAILURES})",
                market.config.instrument, update.checksum
            );
            let instrument = market.config.instrument.clone();
            self.unseed_market(update.market_id, received_ns)?;
            ensure!(
                failures < MAX_CONSECUTIVE_CHECKSUM_FAILURES,
                "RISEx {instrument} hit {MAX_CONSECUTIVE_CHECKSUM_FAILURES} consecutive checksum failures"
            );
            return Ok(true);
        }
        market.consecutive_checksum_failures = 0;
        market.book = next;
        market.last_position = Some(position);
        market.last_book_received_ns = Some(received_ns);
        if market.next_image_ns.is_none() {
            market.next_image_ns = Some(next_image_ns(received_ns));
        }

        let changes = parsed_levels
            .iter()
            .map(|(side, price, size, _order_count)| LevelChange {
                side: *side,
                price: *price,
                size: *size,
            })
            .collect::<Vec<_>>();
        let timestamp_ns = update.worker_timestamp_ns.unwrap_or(received_ns);
        let updates = normalized_book_updates(
            market,
            received_ns,
            update.worker_timestamp_ns,
            position,
            &changes,
        )?;
        let payload = LevelPayload::L2Update {
            changes: changes
                .iter()
                .map(|change| crate::level_events::LevelChange {
                    side: change.side,
                    price: change.price,
                    size: change.size,
                })
                .collect(),
        };
        append_event(
            market,
            timestamp_ns,
            received_ns,
            None,
            Some(position),
            None,
            Some(update.checksum),
            None,
            payload,
            OrderCountArchive::Changes(
                parsed_levels
                    .iter()
                    .map(|(_side, _price, _size, order_count)| *order_count)
                    .collect(),
            ),
            updates,
        )?;
        Ok(false)
    }

    fn handle_trade(&mut self, trade: ParsedTradeUpdate, received_ns: i64) -> Result<()> {
        let Some(market) = self.markets.get_mut(&trade.market_id) else {
            return Ok(());
        };
        let timestamp_ns = trade.worker_timestamp_ns.unwrap_or(received_ns);
        let mut normalized = MarketDataUpdate::public_trade_update(
            market.instrument.clone(),
            monte_feed::PublicTradeUpdate::TradeUpdate(FeedTradeUpdate::new(
                timestamp_from(received_ns)?,
                trade.aggressor_side(),
                trade.price,
                trade.size,
            )),
        );
        normalized.header.venue_timestamp_ns = trade
            .worker_timestamp_ns
            .and_then(|ns| timestamp_from(ns).ok());
        normalized.header.source_message_id = Some(trade.trade_id.clone());
        // RISEx-specific evidence is not yet representable in the shared
        // PublicTradeUpdate enum (shared-file change requested). Keep the
        // archive row complete; live publishes the normalized trade through
        // the same normalizer as replay.
        let updates = live_updates_from_market_data_updates(vec![normalized]);
        let payload = LevelPayload::Trade {
            side: trade.aggressor_side(),
            price: trade.price,
            size: trade.size,
            trade_id: trade.trade_id.clone(),
            extra: RisexTradeExtra {
                maker_side: trade.maker_side,
                maker_order_id: trade.maker_order_id.clone(),
                taker_order_id: trade.taker_order_id.clone(),
                maker: trade.maker.clone(),
                taker: trade.taker.clone(),
                fee_maker: trade.fee_maker,
                fee_taker: trade.fee_taker,
                fee_liquidation: trade.fee_liquidation,
            },
        };
        append_event(
            market,
            timestamp_ns,
            received_ns,
            None,
            Some((trade.block_number, trade.log_index)),
            None,
            None,
            trade.tx_hash.clone(),
            payload,
            OrderCountArchive::None,
            updates,
        )?;
        Ok(())
    }

    fn unseed_market(&mut self, market_id: u64, received_ns: i64) -> Result<()> {
        let Some(market) = self.markets.get_mut(&market_id) else {
            return Ok(());
        };
        market.book.unseed();
        market.last_position = None;
        market.last_book_received_ns = None;
        market.next_image_ns = None;
        market.unseeded_since = Some(Instant::now());
        self.seeded.remove(&market_id);
        let payload = LevelPayload::Snapshot {
            bids: Vec::new(),
            asks: Vec::new(),
        };
        let updates = normalized_empty_snapshot(market, received_ns)?;
        append_event(
            market,
            received_ns,
            received_ns,
            None,
            None,
            None,
            None,
            None,
            payload,
            OrderCountArchive::Snapshot {
                bids: Vec::new(),
                asks: Vec::new(),
            },
            updates,
        )?;
        Ok(())
    }

    fn check_reseed_timeouts(&mut self) -> Result<()> {
        for market in self.markets.values() {
            if let Some(since) = market.unseeded_since {
                ensure!(
                    since.elapsed() <= RESEED_TIMEOUT,
                    "RISEx {} did not reseed within {}s",
                    market.config.instrument,
                    RESEED_TIMEOUT.as_secs()
                );
            }
        }
        Ok(())
    }

    fn write_due_images(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            if market.next_image_ns.is_none_or(|due_ns| now_ns < due_ns)
                || !market.book.is_seeded()
                || market.last_book_received_ns.is_none()
            {
                continue;
            }
            market.next_image_ns = Some(next_image_ns(now_ns));
            let (bids, asks) = market.book.level_vectors();
            let bids_archive = bids.clone();
            let asks_archive = asks.clone();
            let order_counts = OrderCountArchive::Snapshot {
                bids: bids.iter().map(|level| level.order_count).collect(),
                asks: asks.iter().map(|level| level.order_count).collect(),
            };
            let payload = LevelPayload::Snapshot {
                bids: bids
                    .into_iter()
                    .map(|level| crate::level_events::Level {
                        price: level.price,
                        size: level.size,
                    })
                    .collect(),
                asks: asks
                    .into_iter()
                    .map(|level| crate::level_events::Level {
                        price: level.price,
                        size: level.size,
                    })
                    .collect(),
            };
            let updates = book_updates(
                market,
                now_ns,
                None,
                LevelKind::RecorderImage,
                &bids_archive,
                &asks_archive,
            )?;
            append_event(
                market,
                now_ns,
                now_ns,
                None,
                market.last_position,
                None,
                None,
                None,
                payload,
                order_counts,
                updates,
            )?;
        }
        Ok(())
    }

    fn flush_live(&mut self) -> Result<()> {
        for market in self.markets.values_mut() {
            market.live.flush();
        }
        for market in self.markets.values_mut() {
            market.writer.release()?;
        }
        Ok(())
    }

    fn close_expired_writers(&mut self, now_ns: i64) -> Result<()> {
        for market in self.markets.values_mut() {
            market.writer.close_expired(now_ns)?;
        }
        Ok(())
    }

    fn close_writers(&mut self) -> Result<()> {
        let mut first_error = None;
        for market in self.markets.values_mut() {
            if let Err(error) = market.writer.close()
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
enum OrderCountArchive {
    None,
    Snapshot { bids: Vec<u32>, asks: Vec<u32> },
    Changes(Vec<u32>),
}

/// The shared `LevelPayload` writes price/size (and side) only. RISEx also
/// archives the venue's order count for each level. The schema declares those
/// fields, so append them to the shared payload's level records here.
fn with_order_counts(payload: Value, counts: &OrderCountArchive) -> Value {
    let Value::Union(branch, body) = payload else {
        return Value::Union(0, Box::new(Value::Null));
    };
    let Value::Record(mut fields) = *body else {
        return Value::Union(branch, Box::new(Value::Null));
    };
    match (branch, counts) {
        (0, OrderCountArchive::Snapshot { bids, asks }) => {
            for (name, counts) in [("bids", bids), ("asks", asks)] {
                for (field_name, value) in &mut fields {
                    if field_name == name {
                        let Value::Array(levels) = value else {
                            continue;
                        };
                        for (level, count) in levels.iter_mut().zip(counts) {
                            if let Value::Record(level_fields) = level {
                                level_fields
                                    .push(("orderCount".to_string(), Value::Int(*count as i32)));
                            }
                        }
                    }
                }
            }
        }
        (1, OrderCountArchive::Changes(counts)) => {
            for (field_name, value) in &mut fields {
                if field_name == "changes" {
                    let Value::Array(levels) = value else {
                        continue;
                    };
                    for (level, count) in levels.iter_mut().zip(counts) {
                        if let Value::Record(level_fields) = level {
                            level_fields
                                .push(("orderCount".to_string(), Value::Int(*count as i32)));
                        }
                    }
                }
            }
        }
        _ => {}
    }
    Value::Union(branch, Box::new(Value::Record(fields)))
}

#[allow(clippy::too_many_arguments)]
fn append_event(
    market: &mut MarketRuntime,
    timestamp_ns: i64,
    received_ns: i64,
    source_sequence: Option<i64>,
    position: Option<(u64, u64)>,
    level_count: Option<i64>,
    checksum: Option<u32>,
    tx_hash: Option<String>,
    payload: crate::level_events::LevelPayload<RisexTradeExtra>,
    order_counts: OrderCountArchive,
    updates: Vec<crate::live_publish::LiveMarketDataUpdate>,
) -> Result<()> {
    let sequence_number = market
        .live
        .add(timestamp_ns, received_ns, source_sequence, updates);
    let market_id = market.config.market_id;
    let venue_symbol = market.config.venue_symbol.clone();
    let symbol = market.config.instrument_symbol.clone();
    let category = CATEGORY.to_string();
    let block_number = position.map(|(block, _)| block as i64);
    let log_index = position.map(|(_, log)| log as i64);
    let checksum = checksum.map(i64::from);
    market.writer.hold_with(received_ns, move || {
        let event_type = payload.event_type();
        let payload_value = with_order_counts(payload.to_avro(), &order_counts);
        Value::Record(vec![
            ("eventType".to_string(), event_type),
            ("sequenceNumber".to_string(), Value::Long(sequence_number)),
            (
                "sourceSequence".to_string(),
                optional_long_value(source_sequence),
            ),
            ("timestampNs".to_string(), Value::Long(timestamp_ns)),
            ("receivedTimestampNs".to_string(), Value::Long(received_ns)),
            (
                "eventTimestampNs".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            ("category".to_string(), Value::String(category)),
            ("marketId".to_string(), Value::Long(market_id as i64)),
            ("venueSymbol".to_string(), Value::String(venue_symbol)),
            ("symbol".to_string(), Value::String(symbol)),
            ("blockNumber".to_string(), optional_long_value(block_number)),
            ("logIndex".to_string(), optional_long_value(log_index)),
            ("checksum".to_string(), optional_long_value(checksum)),
            ("levelCount".to_string(), optional_long_value(level_count)),
            (
                "transactionHash".to_string(),
                optional_string_value(tx_hash),
            ),
            ("payload".to_string(), payload_value),
        ])
    });
    Ok(())
}

#[derive(Clone, Debug)]
struct LevelChange {
    side: monte_core::Side,
    price: f64,
    size: f64,
}

#[derive(Clone, Debug)]
struct RisexTradeExtra {
    maker_side: monte_core::Side,
    maker_order_id: String,
    taker_order_id: String,
    maker: String,
    taker: String,
    fee_maker: f64,
    fee_taker: f64,
    fee_liquidation: f64,
}

impl crate::level_events::TradeExtra for RisexTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            (
                "makerSide".to_string(),
                crate::recorder_common::side_avro_enum(self.maker_side),
            ),
            (
                "makerOrderId".to_string(),
                Value::String(self.maker_order_id),
            ),
            (
                "takerOrderId".to_string(),
                Value::String(self.taker_order_id),
            ),
            ("maker".to_string(), Value::String(self.maker)),
            ("taker".to_string(), Value::String(self.taker)),
            ("feeMaker".to_string(), Value::Double(self.fee_maker)),
            ("feeTaker".to_string(), Value::Double(self.fee_taker)),
            (
                "feeLiquidation".to_string(),
                Value::Double(self.fee_liquidation),
            ),
        ]
    }
}

type LevelPayload = crate::level_events::LevelPayload<RisexTradeExtra>;

#[derive(Clone, Copy)]
enum LevelKind {
    VenueSnapshot,
    RecorderImage,
}

fn timestamp_from(ns: i64) -> Result<monte_core::Timestamp> {
    monte_core::Timestamp::try_from(ns).context("RISEx timestamp is negative")
}

#[allow(clippy::too_many_arguments)]
fn book_updates(
    market: &MarketRuntime,
    received_ns: i64,
    venue_timestamp_ns: Option<i64>,
    kind: LevelKind,
    bids: &[BookLevel],
    asks: &[BookLevel],
) -> Result<Vec<crate::live_publish::LiveMarketDataUpdate>> {
    let timestamp = timestamp_from(received_ns)?;
    let snapshot = BookSnapshot::new(
        timestamp,
        market.instrument.clone(),
        bids.iter().map(|level| {
            FeedBookLevel::aggregate(level.price, level.size)
                .with_order_count(Some(level.order_count))
        }),
        asks.iter().map(|level| {
            FeedBookLevel::aggregate(level.price, level.size)
                .with_order_count(Some(level.order_count))
        }),
    );
    let mut update = match kind {
        LevelKind::VenueSnapshot => MarketDataUpdate::book_snapshot(snapshot),
        LevelKind::RecorderImage => MarketDataUpdate::recorder_book_snapshot(snapshot),
    };
    update.header.venue_timestamp_ns = venue_timestamp_ns.and_then(|ns| timestamp_from(ns).ok());
    Ok(live_updates_from_market_data_updates(vec![update]))
}

fn normalized_book_updates(
    market: &MarketRuntime,
    received_ns: i64,
    venue_timestamp_ns: Option<i64>,
    position: (u64, u64),
    changes: &[LevelChange],
) -> Result<Vec<crate::live_publish::LiveMarketDataUpdate>> {
    let timestamp = timestamp_from(received_ns)?;
    let updates = changes
        .iter()
        .map(|change| {
            BookUpdate::new(timestamp, change.side, change.price, 0.0, change.size)
                .with_blockchain_attrs(monte_feed::BlockchainAttrs::new_optional(
                    position.0, None, position.1,
                ))
        })
        .collect::<Vec<_>>();
    let mut update = MarketDataUpdate::multi_level_book_update(
        market.instrument.clone(),
        MultiLevelBookUpdate::new(timestamp, updates),
    );
    update.header.venue_timestamp_ns = venue_timestamp_ns.and_then(|ns| timestamp_from(ns).ok());
    Ok(live_updates_from_market_data_updates(vec![update]))
}

fn normalized_empty_snapshot(
    market: &MarketRuntime,
    received_ns: i64,
) -> Result<Vec<crate::live_publish::LiveMarketDataUpdate>> {
    let timestamp = timestamp_from(received_ns)?;
    let snapshot = BookSnapshot::new(
        timestamp,
        market.instrument.clone(),
        Vec::<FeedBookLevel>::new(),
        Vec::<FeedBookLevel>::new(),
    );
    let update = MarketDataUpdate::book_snapshot(snapshot);
    Ok(live_updates_from_market_data_updates(vec![update]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replay::HistoricalMarketDataReader;
    use monte_core::Side;
    use monte_engine::{MarketDataUpdatePayload, PublicTradeUpdate, SnapshotUpdate};

    #[test]
    fn timestamps_parse_from_decimal_strings() {
        assert_eq!(
            parse::parse_worker_timestamp_ns("1786934053513837410").unwrap(),
            1_786_934_053_513_837_410
        );
        assert!(parse::parse_worker_timestamp_ns("not-a-number").is_err());
    }

    #[test]
    fn snapshot_validation_checks_level_count_and_sort_order() {
        let bids = vec![
            BookLevel {
                price: 100.0,
                size: 1.0,
                order_count: 1,
                price_scaled: parse_scaled_1e18("100").unwrap(),
                size_scaled: parse_scaled_1e18("1").unwrap(),
            },
            BookLevel {
                price: 99.0,
                size: 2.0,
                order_count: 1,
                price_scaled: parse_scaled_1e18("99").unwrap(),
                size_scaled: parse_scaled_1e18("2").unwrap(),
            },
        ];
        let asks = vec![
            BookLevel {
                price: 101.0,
                size: 1.0,
                order_count: 1,
                price_scaled: parse_scaled_1e18("101").unwrap(),
                size_scaled: parse_scaled_1e18("1").unwrap(),
            },
            BookLevel {
                price: 102.0,
                size: 2.0,
                order_count: 1,
                price_scaled: parse_scaled_1e18("102").unwrap(),
                size_scaled: parse_scaled_1e18("2").unwrap(),
            },
        ];
        assert!(LocalBook::from_snapshot(&bids, &asks).is_ok());
        let mut crossed = asks.clone();
        crossed[0].price = 99.5;
        assert!(LocalBook::from_snapshot(&bids, &crossed).is_err());
        let mut unsorted = bids.clone();
        unsorted.swap(0, 1);
        assert!(LocalBook::from_snapshot(&unsorted, &asks).is_err());
    }

    #[test]
    fn trade_side_is_opposite_maker_side() {
        let buy_aggressor = parse::TradeUpdate {
            market_id: 1,
            trade_id: "t".into(),
            maker_order_id: "m".into(),
            taker_order_id: "k".into(),
            maker: "0x1".into(),
            taker: "0x2".into(),
            maker_side: Side::Sell,
            price: 1.0,
            size: 2.0,
            fee_maker: 0.0,
            fee_taker: 0.0,
            fee_liquidation: 0.0,
            tx_hash: None,
            block_number: 1,
            log_index: 2,
            worker_timestamp_ns: None,
        };
        assert_eq!(buy_aggressor.aggressor_side(), Side::Buy);
        let sell_aggressor = parse::TradeUpdate {
            maker_side: Side::Buy,
            ..buy_aggressor
        };
        assert_eq!(sell_aggressor.aggressor_side(), Side::Sell);
    }

    fn test_market(id: u64) -> MarketConfig {
        MarketConfig {
            market_id: id,
            instrument: "RISEX.BTCUSDCP".into(),
            instrument_symbol: "BTCUSDCP".into(),
            venue_symbol: "BTC/USDC".into(),
            market_dir: id.to_string(),
            definition_json: serde_json::to_string(&monte_venues::risex::MarketDefinition {
                schema_version: monte_venues::risex::DEFINITION_SCHEMA_VERSION,
                instrument: "RISEX.BTCUSDCP".into(),
                market_id: id,
                venue_symbol: "BTC/USDC".into(),
                kind: monte_venues::risex::MarketKind::Perp,
                base: "BTC".into(),
                quote: "USDC".into(),
                category: "crypto".into(),
                price_tick: "0.1".into(),
                quantity_step: "0.000001".into(),
                min_order_size: "0.00015".into(),
                max_leverage: None,
                maintenance_margin_factor: None,
                match_price_band: None,
                open_interest_limit: None,
                max_position_size: None,
                launched_at: None,
            })
            .unwrap(),
        }
    }

    fn test_app(root: &std::path::Path, market: MarketConfig) -> App {
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../../schemas/risex_market_event.avsc")).unwrap(),
        ));
        App::from_config(
            Config {
                data_dir: root.join("risex"),
                ws_url: "ws://127.0.0.1:1".into(),
                run_seconds: None,
                segment_duration: Some(Duration::from_secs(900)),
                avro_codec: crate::recorder_common::AvroCodecChoice::Null,
                markets: vec![market],
            },
            schema,
        )
        .unwrap()
    }

    fn snapshot_json(
        market_id: u64,
        bids: &[(&str, &str, u32)],
        asks: &[(&str, &str, u32)],
    ) -> String {
        let level = |levels: &[(&str, &str, u32)]| {
            levels
                .iter()
                .map(|(p, q, n)| json!({"price": p, "quantity": q, "order_count": n}))
                .collect::<Vec<_>>()
        };
        json!({
            "method":"snapshot","channel":"orderbook","type":"snapshot",
            "market_id":market_id.to_string(),
            "data":{"market_id":market_id,"bids":level(bids),"asks":level(asks)},
            "level_count":bids.len()+asks.len(),
            "block_number":100,"log_index":0,
            "worker_timestamp":"1786934053513837410"
        })
        .to_string()
    }

    #[test]
    fn recorder_seeds_checksum_book_unseeds_on_gap_and_replays() {
        let dir = std::env::temp_dir().join(format!("monte-risex-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        crate::test_env::with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
            let mut app = test_app(&dir, test_market(1));
            let base = now_timestamp_ns().unwrap();
            let snap = snapshot_json(
                1,
                &[("100.0", "1", 1), ("99.0", "2", 1)],
                &[("101.0", "1", 1), ("102.0", "2", 1)],
            );
            assert!(!app.handle_text(&snap, base).unwrap());
            assert!(app.markets[&1].book.is_seeded());

            // Apply one bid/ask delta then compute the exact checksum the
            // venue would send, using the same full-book algorithm.
            let mut probe = app.markets[&1].book.clone();
            probe
                .apply_updates(
                    &[BookLevel {
                        price: 100.0,
                        size: 0.5,
                        order_count: 1,
                        price_scaled: parse_scaled_1e18("100.0").unwrap(),
                        size_scaled: parse_scaled_1e18("0.5").unwrap(),
                    }],
                    &[BookLevel {
                        price: 101.0,
                        size: 0.0,
                        order_count: 0,
                        price_scaled: parse_scaled_1e18("101.0").unwrap(),
                        size_scaled: 0,
                    }],
                )
                .unwrap();
            let checksum = probe.checksum();
            let update = json!({
                "channel":"orderbook","type":"update","market_id":"1",
                "data":{"market_id":1,
                    "bids":[{"price":"100.0","quantity":"0.5","order_count":1}],
                    "asks":[{"price":"101.0","quantity":"0","order_count":0}]},
                "checksum":checksum,"block_number":101,"log_index":7,
                "worker_timestamp":"1786934053513837411"
            })
            .to_string();
            assert!(!app.handle_text(&update, base + 1).unwrap());
            let market = &app.markets[&1];
            assert_eq!(market.book.bids()[0].size, 0.5);
            assert!(market.book.asks().iter().all(|l| l.price != 101.0));

            // A checksum mismatch emits an empty-snapshot unseed marker,
            // drops the book, and asks the caller to re-subscribe.
            let bad = json!({
                "channel":"orderbook","type":"update","market_id":"1",
                "data":{"market_id":1,"bids":[{"price":"99.0","quantity":"3","order_count":1}],"asks":[]},
                "checksum":checksum ^ 0xffff_ffff,"block_number":102,"log_index":1,
                "worker_timestamp":"1786934053513837412"
            })
            .to_string();
            assert!(app.handle_text(&bad, base + 2).unwrap());
            assert!(!app.markets[&1].book.is_seeded());
            assert!(app.markets[&1].unseeded_since.is_some());

            // A trade uses aggressor side = opposite maker_side, and carries
            // worker time separately from receive time.
            let trade = json!({
                "channel":"trades","type":"update","market_id":"1",
                "data":{"id":"m-t","maker_order_id":"m","taker_order_id":"t",
                    "maker":"0xaa","taker":"0xbb","maker_side":1,
                    "price":"100.1","size":"0.25","fee_maker":"-0.001",
                    "fee_taker":"0.002","fee_liquidation":"0"},
                "tx_hash":"0xdead","block_number":103,"log_index":4,
                "worker_timestamp":"1786934053513837413"
            })
            .to_string();
            assert!(!app.handle_text(&trade, base + 3).unwrap());
            app.flush_live().unwrap();
            app.close_writers().unwrap();

            let reader = HistoricalMarketDataReader::new(Some(dir.clone())).unwrap();
            let packets = reader
                .load_packets(
                    &InstrumentId::from("RISEX.BTCUSDCP"),
                    (base - 1) as u64,
                    (base + 100) as u64,
                )
                .unwrap();
            assert_eq!(packets.len(), 4, "snapshot, update, unseed, trade");
            let snapshot = packets[0].updates()[0].as_book_snapshot().unwrap();
            assert_eq!(snapshot.bids.len(), 2);
            assert_eq!(snapshot.bids[0].order_count, None);
            assert_eq!(
                packets[1].updates()[0].header.venue_timestamp_ns,
                Some(1_786_934_053_513_837_411)
            );
            let unseed = packets[2].updates()[0].as_book_snapshot().unwrap();
            assert!(unseed.bids.is_empty() && unseed.asks.is_empty());
            match &packets[3].updates()[0].payload {
                MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t)) => {
                    assert_eq!(t.side, Side::Buy);
                    assert!((t.price - 100.1).abs() < 1e-12);
                    assert!((t.size - 0.25).abs() < 1e-12);
                    assert_eq!(
                        packets[3].updates()[0].header.venue_timestamp_ns,
                        Some(1_786_934_053_513_837_413)
                    );
                }
                other => panic!("expected trade, got {other:?}"),
            }
            assert!(matches!(
                packets[1].updates()[0].payload,
                MarketDataUpdatePayload::Level(_)
            ));
            assert!(matches!(
                packets[2].updates()[0].payload,
                MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(_))
            ));
            let _ = std::fs::remove_dir_all(&dir);
        });
    }

    #[test]
    fn minute_image_carries_no_venue_time_and_last_position() {
        let dir =
            std::env::temp_dir().join(format!("monte-risex-image-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        crate::test_env::with_env(&[("MARKET_DATA_SEGMENT_SPOOL", Some("none"))], || {
            let mut app = test_app(&dir, test_market(1));
            let base = now_timestamp_ns().unwrap();
            app.handle_text(
                &snapshot_json(1, &[("100", "1", 1)], &[("101", "1", 1)]),
                base,
            )
            .unwrap();
            let due = next_image_ns(base);
            app.write_due_images(due).unwrap();
            app.flush_live().unwrap();
            app.close_writers().unwrap();

            let reader = HistoricalMarketDataReader::new(Some(dir.clone())).unwrap();
            let packets = reader
                .load_packets(
                    &InstrumentId::from("RISEX.BTCUSDCP"),
                    base as u64,
                    (due + 2) as u64,
                )
                .unwrap();
            let image = packets.last().unwrap().updates()[0]
                .as_book_snapshot()
                .unwrap();
            assert_eq!(image.bids[0].price, 100.0);
            let update = packets.last().unwrap().updates().first().unwrap();
            assert_eq!(update.header.venue_timestamp_ns, None);
            assert_eq!(update.header.timestamp_ns, due as u64);
            let _ = std::fs::remove_dir_all(&dir);
        });
    }
}
