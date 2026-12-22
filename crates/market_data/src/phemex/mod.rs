//! Phemex public market-data recorder for spot `s*USDT` pairs and USD-M
//! linear perpetuals.
//!
//! Each category runs on its own WebSocket connection to
//! `wss://ws.phemex.com`, subscribing to `orderbook.subscribe` +
//! `trade.subscribe` (spot) or `orderbook_p.subscribe` + `trade_p.subscribe`
//! (linear perps). The book channel sends an immediate 30-level snapshot,
//! 20 ms incremental level changes, and a full snapshot every 60 seconds.
//! The trade channel sends 200 historical trades on subscribe, which the
//! parser drops; only live incremental trades are archived.
//!
//! Phemex's `sequence` is a monotonic per-symbol counter, not a contiguous
//! first/last range: it advances for events that are not delivered on this
//! symbol's book channel, so measured increments vary from 1 to hundreds.
//! The shared [`SequencedObuVenue`] path therefore uses
//! [`crate::merged_book::SequencePolicy::Monotonic`] for Phemex, while Gate
//! and KuCoin keep contiguous-range gap detection.

mod config;
mod parse;
#[cfg(test)]
mod tests;

use crate::merged_book::SequencePolicy;
use crate::sequenced_obu::{MarketConfig, ObuConfig, ParsedMessage, SequencedObuVenue};
use anyhow::Result;
use serde_json::json;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{OnceLock, RwLock};
use tokio::time::Duration;

struct PhemexVenue;

/// Spot raw-integer scaling is resolved from `/public/products` and stored in
/// each market's `market_definition`; the parser receives it here. Refreshed
/// by `config::load_config` on startup and config hot-add. This process-global
/// registry is the one deliberately Phemex-local piece of shared-runtime
/// state: the generic `SequencedObuVenue::parse_message` signature has no
/// per-market context, and adding one would churn every venue. The map is
/// keyed by native symbol and only read during parsing.
static SPOT_SCALES: OnceLock<RwLock<HashMap<String, parse::PhemexScales>>> = OnceLock::new();

fn spot_scales() -> &'static RwLock<HashMap<String, parse::PhemexScales>> {
    SPOT_SCALES.get_or_init(|| RwLock::new(HashMap::new()))
}

pub(crate) fn install_spot_scales(markets: &[MarketConfig]) {
    let mut scales = spot_scales().write().unwrap();
    scales.clear();
    for market in markets {
        if market.category != "spot" {
            continue;
        }
        let Ok(def) =
            serde_json::from_str::<monte_venues::phemex::MarketDefinition>(&market.definition_json)
        else {
            continue;
        };
        if let (Some(price_scale), Some(value_scale)) = (def.price_scale, def.value_scale) {
            scales.insert(
                market.pair.clone(),
                parse::PhemexScales {
                    price_scale,
                    value_scale,
                },
            );
        }
    }
}

impl SequencedObuVenue for PhemexVenue {
    const LABEL: &'static str = "Phemex";
    const VENUE_ID: &'static str = monte_venues::phemex::VENUE;
    const EXCHANGE_KEY: &'static str = "phemex";
    const WRITER_THREAD_NAME: &'static str = "phemex-avro-writer";
    const PUBLISHER_NAME: &'static str = "phemex-market-data-writer";
    const AVRO_SCHEMA: &'static str = include_str!("../../schemas/phemex_market_event.avsc");
    /// Phemex drops a client that does not ping within 30 s; the docs
    /// recommend 5 s and reconnect after three missed heartbeat intervals.
    const DEFAULT_HEARTBEAT_PERIOD: Duration = Duration::from_secs(5);
    const FIRST_SEQ_LABEL: &'static str = "sequence";
    const LAST_SEQ_LABEL: &'static str = "sequence";
    const SEQUENCE_POLICY: SequencePolicy = SequencePolicy::Monotonic;
    type TradeExtra = ();

    fn extra_avro_fields(
        auxiliary_timestamp_ns: Option<i64>,
    ) -> Vec<(String, apache_avro::types::Value)> {
        vec![(
            "matchingTimestampNs".to_string(),
            match auxiliary_timestamp_ns {
                Some(ns) => apache_avro::types::Value::Union(
                    1,
                    Box::new(apache_avro::types::Value::Long(ns)),
                ),
                None => {
                    apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Null))
                }
            },
        )]
    }

    fn load_config() -> Pin<Box<dyn Future<Output = Result<ObuConfig>> + Send>> {
        Box::pin(config::load_config())
    }

    fn parse_message(text: &str) -> Result<ParsedMessage> {
        // Spot payloads need the scales resolved at startup; perp payloads
        // are self-describing real-value strings. The parser resolves scales
        // by the symbol it has already decoded, so each frame is parsed once.
        parse::parse_message_with(text, |symbol| {
            spot_scales().read().unwrap().get(symbol).cloned()
        })
    }

    fn depth_levels(_obu_depth: &str) -> u16 {
        30
    }

    fn subscribe_messages(
        category: &str,
        _obu_depth: &str,
        _fast_obu_depth: Option<&str>,
        pairs: &[String],
        next_req_id: &mut u64,
    ) -> Vec<serde_json::Value> {
        let category = parse_category_name(category);
        let mut messages = Vec::with_capacity(pairs.len() * 2);
        for pair in pairs {
            messages.push(json!({
                "id": alloc_request_id(next_req_id),
                "method": category.book_method(),
                "params": [pair],
            }));
            messages.push(json!({
                "id": alloc_request_id(next_req_id),
                "method": category.trade_method(),
                "params": [pair],
            }));
        }
        messages
    }

    fn resubscribe_obu_messages(
        category: &str,
        _obu_depth: &str,
        pairs: &[String],
        next_req_id: &mut u64,
    ) -> Vec<serde_json::Value> {
        let category = parse_category_name(category);
        let mut messages = Vec::with_capacity(pairs.len() * 2);
        for pair in pairs {
            // Unsubscribing the book channel for one symbol is supported and
            // a fresh subscribe returns a snapshot. The trade subscription is
            // intentionally left intact so the 200-trade history snapshot is
            // not replayed.
            messages.push(json!({
                "id": alloc_request_id(next_req_id),
                "method": match category {
                    monte_venues::phemex::Category::Spot => "orderbook.unsubscribe",
                    monte_venues::phemex::Category::Perp => "orderbook_p.unsubscribe",
                },
                "params": [pair],
            }));
            messages.push(json!({
                "id": alloc_request_id(next_req_id),
                "method": category.book_method(),
                "params": [pair],
            }));
        }
        messages
    }

    fn ping_message(_category: &str, next_req_id: &mut u64) -> serde_json::Value {
        json!({
            "id": alloc_request_id(next_req_id),
            "method": "server.ping",
            "params": [],
        })
    }
}

fn parse_category_name(category: &str) -> monte_venues::phemex::Category {
    match category {
        "spot" => monte_venues::phemex::Category::Spot,
        _ => monte_venues::phemex::Category::Perp,
    }
}

fn alloc_request_id(next_req_id: &mut u64) -> u64 {
    let id = *next_req_id;
    *next_req_id = next_req_id.wrapping_add(1);
    id
}

pub async fn run_from_env() -> Result<()> {
    crate::sequenced_obu::run_from_env::<PhemexVenue>().await
}
