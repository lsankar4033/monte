//! BULK public market-data recorder.
//!
//! One websocket subscribes to repeated `l2Snapshot` full images and the
//! stateless `trades` stream. Every `l2Snapshot` is a complete, self-healing
//! book image on BULK's nanosecond clock, so it is archived as a `Snapshot`
//! payload and replay seeds from the newest image at or before its start
//! (`seeds_from_snapshot`). The `l2Delta` stream is deliberately not recorded:
//! it has no sequence, checksum, or resume cursor, so a silent gap cannot be
//! detected or repaired.
//!
//! Book `timestamp` is venue nanoseconds; trade `time` is venue milliseconds.
//! Both map to `timestampNs`; `receivedTimestampNs` is the recorder's socket
//! read clock and the replay clock. Trades carry the aggressor side
//! (`side: true` = taker bought) and archive `maker`, `taker`, signed
//! `maker_fee`/`taker_fee`, `reason_code`, and `reason` as venue fields.

mod wire;

use crate::background_avro_writer::BackgroundAvroWriter;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::level_events::{Level, LevelPayload, TradeExtra};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBatcher, LiveEnvelopeHeader,
    live_updates_from_market_data_updates, new_publisher_session_id,
};
use crate::recorded_instruments::{RECORDED_INSTRUMENTS_ENV, load_recorded};
use crate::recorder_common::{
    AvroCodecChoice, ShutdownSignal, WsStr, env_var_any, initial_lookback_env,
    market_data_root_env, now_timestamp_ns, optional_long_value, optional_string_value,
    optional_value, parse_segment_duration_env, rest_client, run_seconds_env, timestamp_ms_to_ns,
};
use crate::recorder_websocket::{
    DEFAULT_SILENCE_LIMIT, connect_websocket, drain_ready_frames, skip_interval,
};
use crate::replay::bulk::{BulkEventKind, BulkRawEvent};
use crate::rotating_writer::{RotatingAvroWriter, RotatingWriterSpec};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, Schema, types::Value};
use dotenvy::dotenv;
use futures_util::{Sink, SinkExt, StreamExt};
use monte_core::InstrumentId;
use monte_venues::bulk;
use serde::Deserialize;
use serde_json::json;
use std::{collections::HashMap, path::PathBuf};
use tokio::time::{Duration, Instant, sleep_until};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use wire::{WsBookMessage, WsEnvelope, WsSubscriptionResponse, WsTradesMessage};

/// The venue as error messages name it.
const VENUE: &str = "BULK";
const BULK_DATA_DIR_NAME: &str = "bulk";
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
/// Default depth per side of the recorded `l2Snapshot` images. `0` records
/// the venue's full book. Full depth on BTC is ~770/135 levels every 200 ms,
/// which is tens of GB per market per day, so the recorder defaults to the
/// top 50 per side; every image is still a complete, self-healing image of
/// that depth.
const DEFAULT_SNAPSHOT_LEVELS: u32 = 50;

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env().await?;
    // Claimed here, not in `Config::from_env`, which the config watcher
    // re-runs: a second claim would conflict with our own lock.
    crate::archive_lock::claim(&config.data_dir)?;
    let schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/bulk_market_event.avsc"))
            .context("failed to parse BULK Avro schema")?,
    ));
    App::new(config, schema)?.run().await
}

#[derive(Clone, Debug)]
struct Config {
    ws_url: String,
    data_dir: PathBuf,
    run_seconds: Option<Duration>,
    segment_duration: Option<Duration>,
    initial_lookback: Duration,
    avro_codec: AvroCodecChoice,
    /// `l2Snapshot` depth per side, `0` for the full book.
    snapshot_levels: u32,
    markets: Vec<MarketConfig>,
}

#[derive(Clone, Debug)]
struct MarketConfig {
    /// The native symbol as BULK spells it, e.g. `BTC-USD`.
    venue_symbol: String,
    /// The canonical symbol after the prefix, e.g. `BTCUSDP`.
    instrument_symbol: String,
    /// The market's directory under `bulk/events/`.
    market_dir: String,
    /// `BULK.BTCUSDP`.
    instrument: String,
    /// The market definition as each segment header holds it.
    definition_json: String,
}

impl Config {
    /// The recorder's settings, with the definition of every native symbol in
    /// the recorded instruments file resolved through `/exchangeInfo`. The
    /// config watcher re-runs this whenever that file changes.
    async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let symbols = recorded_symbols()?;
        let ws_url = env_var_any(&["BULK_WS_URL", "WS_URL"])
            .unwrap_or_else(|| bulk::DEFAULT_WS_URL.to_string());
        let rest_url = env_var_any(&["BULK_REST_URL", "BULK_API_URL"])
            .unwrap_or_else(|| bulk::DEFAULT_REST_URL.to_string());
        let data_dir = market_data_root_env().join(BULK_DATA_DIR_NAME);
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let initial_lookback = initial_lookback_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;
        let snapshot_levels = env_var_any(&["BULK_SNAPSHOT_LEVELS"])
            .map(|value| value.parse::<u32>().context("invalid BULK_SNAPSHOT_LEVELS"))
            .transpose()?
            .unwrap_or(DEFAULT_SNAPSHOT_LEVELS);
        let http = rest_client("the BULK exchangeInfo client")?;
        let markets = bulk::resolve_markets(&http, &rest_url, &symbols)
            .await
            .map_err(|error| anyhow!(error))
            .context("failed to resolve the recorded BULK markets")?
            .into_iter()
            .map(|definition| {
                Ok(MarketConfig {
                    venue_symbol: definition.venue_symbol.clone(),
                    instrument_symbol: definition.symbol().to_owned(),
                    market_dir: definition.market_dir(),
                    instrument: definition.instrument.clone(),
                    definition_json: serde_json::to_string(&definition)
                        .context("failed to encode a BULK market definition")?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            ws_url,
            data_dir,
            run_seconds,
            segment_duration,
            initial_lookback,
            avro_codec,
            snapshot_levels,
            markets,
        })
    }
}

/// One entry of the recorded instruments file: the native BULK symbol, e.g.
/// `{"symbol": "BTC-USD"}`. The instrument ID comes from the naming rule in
/// `monte_venues::bulk`, never from the host.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedSymbol {
    symbol: String,
}

fn recorded_symbols() -> Result<Vec<String>> {
    let mut symbols = Vec::new();
    for RecordedSymbol { symbol } in load_recorded::<RecordedSymbol>()? {
        ensure!(
            !symbol.is_empty() && symbol.trim() == symbol,
            "invalid BULK symbol {symbol:?}"
        );
        ensure!(
            !symbols.contains(&symbol),
            "BULK symbol {symbol} is listed twice"
        );
        symbols.push(symbol);
    }
    Ok(symbols)
}

/// BULK's per-fill venue fields. `maker_fee`/`taker_fee` are signed
/// settlement-currency amounts: negative is a charge, positive a rebate.
#[derive(Clone, Debug, PartialEq)]
struct BulkTradeExtra {
    maker: Option<String>,
    taker: Option<String>,
    maker_fee: Option<f64>,
    taker_fee: Option<f64>,
    reason_code: Option<i64>,
    reason: Option<String>,
}

impl TradeExtra for BulkTradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)> {
        vec![
            ("maker".to_string(), optional_string_value(self.maker)),
            ("taker".to_string(), optional_string_value(self.taker)),
            (
                "makerFee".to_string(),
                optional_value(self.maker_fee.map(Value::Double)),
            ),
            (
                "takerFee".to_string(),
                optional_value(self.taker_fee.map(Value::Double)),
            ),
            (
                "reasonCode".to_string(),
                optional_long_value(self.reason_code),
            ),
            ("reason".to_string(), optional_string_value(self.reason)),
        ]
    }
}

type BulkPayload = LevelPayload<BulkTradeExtra>;

struct App {
    config: Config,
    schema: &'static Schema,
    markets: HashMap<String, MarketRuntime>,
    min_event_timestamp_ns: i64,
    publisher: BestEffortNatsPublisher,
    publisher_session_id: String,
}

struct MarketRuntime {
    config: MarketConfig,
    instrument: InstrumentId,
    live: LiveBatcher,
    writer: BackgroundAvroWriter,
}

impl App {
    fn new(config: Config, schema: &'static Schema) -> Result<Self> {
        let lookback_ns = config.initial_lookback.as_nanos().min(i64::MAX as u128) as i64;
        let recording_start_ns = now_timestamp_ns()?;
        let min_event_timestamp_ns = recording_start_ns.saturating_sub(lookback_ns);
        let publisher = BestEffortNatsPublisher::from_env("bulk-market-data-writer");
        let publisher_session_id = new_publisher_session_id("bulk");
        let markets = config
            .markets
            .iter()
            .map(|market| {
                Ok((
                    market.venue_symbol.clone(),
                    Self::build_market(
                        schema,
                        &config,
                        market,
                        recording_start_ns,
                        &publisher,
                        &publisher_session_id,
                    )?,
                ))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        Ok(Self {
            config,
            schema,
            markets,
            min_event_timestamp_ns,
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
        Ok(MarketRuntime {
            config: market.clone(),
            instrument: InstrumentId::from(market.instrument.as_str()),
            live: LiveBatcher::new(
                publisher.clone(),
                LiveEnvelopeHeader::for_market(
                    "BULK",
                    &market.instrument_symbol,
                    Some("perp"),
                    publisher_session_id,
                ),
            ),
            writer: new_background(
                schema,
                config.avro_codec.codec(),
                config.data_dir.clone(),
                market,
                recording_start_ns,
                config.segment_duration,
            )?,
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

        let initial: Vec<String> = self
            .markets
            .values()
            .map(|market| market.config.venue_symbol.clone())
            .collect();
        self.subscribe(&mut ws, &initial).await?;

        let stop_at = self
            .config
            .run_seconds
            .map(|duration| Instant::now() + duration);
        let mut heartbeat = skip_interval(HEARTBEAT_INTERVAL);
        let mut rotate_tick = skip_interval(Duration::from_secs(1));
        // Only book/trade frames prove the data feed is alive. Subscription
        // acknowledgements and websocket pongs do not.
        let mut last_market_data = Instant::now();
        // Editing the recorded instruments file adds its new markets.
        let mut config_refresh =
            spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], Config::from_env)?;
        loop {
            tokio::select! {
                _ = shutdown.recv() => break,
                _ = async {
                    if let Some(stop_at) = stop_at {
                        sleep_until(stop_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => break,
                _ = heartbeat.tick() => {
                    ws.send(Message::Ping(Vec::new().into()))
                        .await
                        .context("failed to send BULK websocket ping")?;
                }
                _ = rotate_tick.tick() => {
                    if last_market_data.elapsed() > DEFAULT_SILENCE_LIMIT {
                        bail!(
                            "BULK market data silent for {}s",
                            DEFAULT_SILENCE_LIMIT.as_secs()
                        );
                    }
                    self.close_expired_writers(now_timestamp_ns()?)?;
                }
                refresh = recv_refresh(&mut config_refresh) => {
                    if let Some(new_config) = refresh {
                        self.refresh_config(&mut ws, new_config).await?;
                    } else {
                        config_refresh = None;
                    }
                }
                message = ws.next() => {
                    let mut saw_market_data = false;
                    drain_ready_frames(&mut ws, &receive_clock, message, VENUE, |text, received_ns| {
                        saw_market_data |= self.handle_text(text, received_ns)?;
                        Ok(())
                    })
                    .await?;
                    if saw_market_data {
                        last_market_data = Instant::now();
                    }
                    // One envelope per market per socket read, then queue the
                    // archive rows held for it.
                    self.flush_live()?;
                }
            }
        }
        Ok(())
    }

    /// Subscribe to one `l2Snapshot` (full depth, no aggregation) and one
    /// `trades` topic per symbol.
    async fn subscribe<S>(&self, ws: &mut S, symbols: &[String]) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if symbols.is_empty() {
            return Ok(());
        }
        let mut subscription = Vec::with_capacity(symbols.len() * 2);
        for symbol in symbols {
            // No `aggregation`: it buckets prices into quote-currency
            // ranges and can collapse the whole book to one level per side.
            // `nlevels: 0` means full depth (the venue default when the
            // field is omitted).
            if self.config.snapshot_levels == 0 {
                subscription.push(json!({"type": "l2Snapshot", "symbol": symbol}));
            } else {
                subscription.push(json!({
                    "type": "l2Snapshot",
                    "symbol": symbol,
                    "nlevels": self.config.snapshot_levels,
                }));
            }
            subscription.push(json!({"type": "trades", "symbol": symbol}));
        }
        ws.send(Message::Text(
            json!({"method": "subscribe", "subscription": subscription})
                .to_string()
                .into(),
        ))
        .await
        .context("failed to subscribe to BULK l2Snapshot and trades")?;
        Ok(())
    }

    async fn refresh_config<S>(&mut self, ws: &mut S, new_config: Config) -> Result<()>
    where
        S: Sink<Message, Error = WsError> + Unpin,
    {
        if new_config.ws_url != self.config.ws_url {
            eprintln!("BULK websocket URL changed; restart required to apply connection settings");
            return Ok(());
        }
        let now_ns = now_timestamp_ns()?;
        let mut added = Vec::new();
        for market in &new_config.markets {
            if self.markets.contains_key(&market.venue_symbol) {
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
            eprintln!(
                "hot-added BULK market {} ({})",
                market.instrument, market.venue_symbol
            );
            added.push(market.venue_symbol.clone());
            self.markets.insert(market.venue_symbol.clone(), runtime);
        }
        self.config = new_config;
        self.subscribe(ws, &added).await?;
        Ok(())
    }

    /// Handle one text frame. Returns whether it carried market data.
    fn handle_text(&mut self, text: &str, received_timestamp_ns: i64) -> Result<bool> {
        // Fast path: market-data frames lead with `{"type":"l2Snapshot"...}`
        // or `{"type":"trades"...}`. Route on the type before decoding the
        // payload, and leave control/error frames to the envelope.
        if let Some(rest) = text.strip_prefix(r#"{"type":""#) {
            if let Some(body) = rest
                .strip_prefix(r#"l2Snapshot","data":"#)
                .and_then(|body| body.strip_suffix('}'))
                && let Ok(parsed) = serde_json::from_str::<WsBookMessage<'_>>(body)
            {
                self.apply_book(parsed, received_timestamp_ns)?;
                return Ok(true);
            }
            if let Some(body) = rest
                .strip_prefix(r#"trades","data":"#)
                .and_then(|body| body.strip_suffix('}'))
                && let Ok(parsed) = serde_json::from_str::<WsTradesMessage<'_>>(body)
            {
                self.apply_trades(parsed, received_timestamp_ns)?;
                return Ok(true);
            }
        }
        let envelope: WsEnvelope<'_> =
            serde_json::from_str(text).with_context(|| format!("bad BULK message {text}"))?;
        match &*envelope.kind {
            "l2Snapshot" => {
                let data: WsBookMessage<'_> = serde_json::from_str(envelope.data())
                    .context("failed to decode BULK l2Snapshot")?;
                self.apply_book(data, received_timestamp_ns)?;
                Ok(true)
            }
            "trades" => {
                let data: WsTradesMessage<'_> = serde_json::from_str(envelope.data())
                    .context("failed to decode BULK trades")?;
                self.apply_trades(data, received_timestamp_ns)?;
                Ok(true)
            }
            "subscriptionResponse" => {
                let response: WsSubscriptionResponse<'_> = serde_json::from_str(envelope.data())
                    .unwrap_or(WsSubscriptionResponse { topics: Vec::new() });
                let _ = response;
                Ok(false)
            }
            "error" => bail!("BULK error frame: {text}"),
            // Pong/heartbeat/control frames prove the socket is alive, not
            // that market data is flowing.
            _ => Ok(false),
        }
    }

    fn apply_book(&mut self, message: WsBookMessage<'_>, received_timestamp_ns: i64) -> Result<()> {
        let WsBookMessage { book } = message;
        let Some(market) = self.markets.get_mut(&*book.symbol) else {
            return Ok(());
        };
        // Book timestamps are already nanoseconds.
        let timestamp_ns = book.timestamp;
        let [raw_bids, raw_asks] = book.levels;
        let bids = levels(raw_bids, "l2Snapshot bids")?;
        let asks = levels(raw_asks, "l2Snapshot asks")?;
        // Empty images are valid venue snapshots (a closed market sends one)
        // but do not seed a tradeable book; the feed treats an empty snapshot
        // as the unseed marker. The recorder still archives it so replay sees
        // the same validity transition.
        let kind = BulkEventKind::Snapshot {
            bids: bids.clone(),
            asks: asks.clone(),
        };
        let payload = BulkPayload::Snapshot { bids, asks };
        record_event(
            market,
            timestamp_ns,
            received_timestamp_ns,
            kind,
            payload,
            self.publisher_session_id.as_str(),
        )
    }

    fn apply_trades(
        &mut self,
        message: WsTradesMessage<'_>,
        received_timestamp_ns: i64,
    ) -> Result<()> {
        let mut any = false;
        for trade in message.trades {
            let Some(market) = self.markets.get_mut(&*trade.symbol) else {
                continue;
            };
            let timestamp_ns = timestamp_ms_to_ns(VENUE, trade.time)?;
            if timestamp_ns < self.min_event_timestamp_ns {
                continue;
            }
            let side = if trade.side {
                monte_core::Side::Buy
            } else {
                monte_core::Side::Sell
            };
            let payload = BulkPayload::Trade {
                side,
                price: trade.px,
                size: trade.sz,
                // BULK's public stream has no trade id; leave it empty rather
                // than inventing one.
                trade_id: String::new(),
                extra: BulkTradeExtra {
                    maker: trade.maker.map(cow_into_owned),
                    taker: trade.taker.map(cow_into_owned),
                    maker_fee: trade.maker_fee,
                    taker_fee: trade.taker_fee,
                    reason_code: trade.reason_code,
                    reason: trade.reason.map(cow_into_owned),
                },
            };
            record_event(
                market,
                timestamp_ns,
                received_timestamp_ns,
                BulkEventKind::Trade {
                    side,
                    price: trade.px,
                    size: trade.sz,
                },
                payload,
                self.publisher_session_id.as_str(),
            )?;
            any = true;
        }
        let _ = any;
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

fn cow_into_owned(value: WsStr<'_>) -> String {
    value.0.into_owned()
}

fn levels(raw: Vec<wire::WsLevel>, field: &str) -> Result<Vec<Level>> {
    raw.into_iter()
        .map(|level| {
            ensure!(
                level.px.is_finite() && level.sz.is_finite() && level.px >= 0.0 && level.sz >= 0.0,
                "BULK {field} has invalid level px={} sz={}",
                level.px,
                level.sz
            );
            Ok(Level {
                price: level.px,
                size: level.sz,
            })
        })
        .collect()
}

/// Normalize one archived event through the same replay normalizer, add it to
/// the current socket read's live envelope, and hold its Avro row until the
/// read is flushed.
fn record_event(
    market: &mut MarketRuntime,
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    kind: BulkEventKind,
    payload: BulkPayload,
    _publisher_session_id: &str,
) -> Result<()> {
    let venue_timestamp_ns = crate::replay::venue_time(timestamp_ns, received_timestamp_ns);
    let event = BulkRawEvent {
        timestamp_ns: received_timestamp_ns,
        venue_timestamp_ns,
        kind,
    };
    let updates = event.clone().into_updates(market.instrument.clone())?;
    let sequence_number = market.live.add(
        timestamp_ns,
        received_timestamp_ns,
        None,
        live_updates_from_market_data_updates(updates),
    );
    let symbol = market.config.venue_symbol.clone();
    market.writer.hold_with(received_timestamp_ns, move || {
        encode_avro_event(
            sequence_number,
            timestamp_ns,
            received_timestamp_ns,
            &symbol,
            payload,
        )
    });
    Ok(())
}

fn encode_avro_event(
    sequence_number: i64,
    timestamp_ns: i64,
    received_timestamp_ns: i64,
    symbol: &str,
    payload: BulkPayload,
) -> Value {
    let event_type = payload.event_type();
    Value::Record(vec![
        ("eventType".to_string(), event_type),
        ("sequenceNumber".to_string(), Value::Long(sequence_number)),
        (
            "sourceSequence".to_string(),
            Value::Union(0, Box::new(Value::Null)),
        ),
        ("timestampNs".to_string(), Value::Long(timestamp_ns)),
        (
            "receivedTimestampNs".to_string(),
            Value::Long(received_timestamp_ns),
        ),
        ("symbol".to_string(), Value::String(symbol.to_string())),
        ("payload".to_string(), payload.to_avro()),
    ])
}

fn new_background(
    schema: &'static Schema,
    codec: Codec,
    data_dir: PathBuf,
    market: &MarketConfig,
    recording_start_ns: i64,
    segment_duration: Option<Duration>,
) -> Result<BackgroundAvroWriter> {
    let writer = RotatingAvroWriter::new(RotatingWriterSpec {
        schema,
        codec,
        dataset_dir: data_dir.join("events"),
        market_dir: market.market_dir.clone(),
        metadata: vec![
            ("dataset_kind".to_string(), "events".to_string()),
            ("exchange".to_string(), "BULK".to_string()),
            ("stream".to_string(), "events".to_string()),
            ("symbol".to_string(), market.instrument_symbol.clone()),
            ("venue_symbol".to_string(), market.venue_symbol.clone()),
            (
                "market_definition".to_string(),
                market.definition_json.clone(),
            ),
            ("schema_version".to_string(), "v1".to_string()),
        ],
        recording_start_ns,
        segment_duration,
        label: "BULK",
    });
    BackgroundAvroWriter::spawn(
        "BULK",
        format!("bulk-avro-{}", market.instrument_symbol),
        writer,
    )
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
