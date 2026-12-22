//! BULK market definitions: what a perpetual market is, looked up from the
//! venue's public `GET /exchangeInfo` REST API, and the instrument ID every
//! installation gives it.
//!
//! A host names the markets it wants by BULK's native symbol, e.g.
//! `{"symbol": "BTC-USD"}`. The naming rule is QFEX's: keep ASCII letters and
//! digits, uppercased, and append `P` because every BULK market is a
//! perpetual future.
//!
//! - `BTC-USD` is `BULK.BTCUSDP`
//! - `AAPL-USD` is `BULK.AAPLUSDP`
//! - `SKHYNIX-USD` is `BULK.SKHYNIXUSDP`
//!
//! Every market's resolved [`MarketDefinition`] is written into each recorded
//! segment's header so replay and simulation share the exact price tick and
//! quantity step.

use crate::market_rest::{
    DistinctNames, get_json, instrument_symbol, parse_positive_decimal, symbol_part,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// The instrument ID prefix.
pub const VENUE: &str = "BULK";
/// The production REST API origin.
pub const DEFAULT_REST_URL: &str = "https://mainnet-api1.bulk.trade/api/v1";
/// The production public market-data WebSocket URL.
pub const DEFAULT_WS_URL: &str = "wss://mainnet-ws1.bulk.trade";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Everything needed to read one BULK market's recording, as `GET
/// /exchangeInfo` described it when resolved. Recorders write it into each
/// segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `BULK.<symbol>`, e.g. `BULK.BTCUSDP`.
    pub instrument: String,
    /// The market's native symbol as BULK spells it: `BTC-USD`.
    pub venue_symbol: String,
    pub base: String,
    pub quote: String,
    /// Minimum price increment, as a decimal string (e.g. `"0.01"`).
    pub price_tick: String,
    /// Minimum quantity increment in base units, as a decimal string.
    pub quantity_step: String,
    /// Venue status at resolution time, e.g. `TRADING`.
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_leverage: Option<u32>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `BTCUSDP`.
    pub fn symbol(&self) -> &str {
        instrument_symbol(&self.instrument)
    }

    /// The market's directory under `bulk/events/`: the canonical symbol,
    /// e.g. `BTCUSDP`.
    pub fn market_dir(&self) -> String {
        self.symbol().to_owned()
    }
}

/// One symbol entry from `GET /exchangeInfo`.
#[derive(Clone, Debug, Deserialize)]
pub struct ExchangeInfoEntry {
    pub symbol: String,
    #[serde(rename = "baseAsset")]
    pub base_asset: String,
    #[serde(rename = "quoteAsset")]
    pub quote_asset: String,
    pub status: String,
    #[serde(rename = "pricePrecision")]
    pub price_precision: u32,
    #[serde(rename = "sizeDecimals")]
    pub size_decimals: u32,
    #[serde(rename = "tickSize")]
    pub tick_size: f64,
    #[serde(rename = "sizeIncrement")]
    pub size_increment: f64,
    #[serde(rename = "minNotional", default)]
    pub min_notional: Option<f64>,
    #[serde(rename = "maxLeverage", default)]
    pub max_leverage: Option<u32>,
}

/// Canonical instrument ID for a BULK perpetual: `BULK.<BASE><QUOTE>P`.
pub fn instrument_id_for(base_asset: &str, quote_asset: &str) -> Result<String, String> {
    let base = symbol_part(VENUE, base_asset)?;
    let quote = symbol_part(VENUE, quote_asset)?;
    Ok(format!("{VENUE}.{base}{quote}P"))
}

/// Render a venue tick/step as a plain decimal string. `exchangeInfo` sends
/// JSON numbers, so `1e-8` arrives as `0.00000001` and `0.01` as `0.01`.
fn decimal_string(value: f64) -> String {
    format!("{value:.12}")
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_string()
}

/// Build a [`MarketDefinition`] from one `/exchangeInfo` entry.
pub fn definition_from_exchange_info(
    entry: &ExchangeInfoEntry,
) -> Result<MarketDefinition, String> {
    let venue_symbol = entry.symbol.trim();
    if venue_symbol.is_empty() {
        return Err("BULK exchangeInfo entry has empty symbol".to_string());
    }
    let instrument = instrument_id_for(&entry.base_asset, &entry.quote_asset)?;
    let price_tick = decimal_string(entry.tick_size);
    if parse_positive_decimal(&price_tick).is_none() {
        return Err(format!(
            "BULK market {venue_symbol} has non-positive tickSize {:?}",
            entry.tick_size
        ));
    }
    let quantity_step = decimal_string(entry.size_increment);
    if parse_positive_decimal(&quantity_step).is_none() {
        return Err(format!(
            "BULK market {venue_symbol} has non-positive sizeIncrement {:?}",
            entry.size_increment
        ));
    }
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument,
        venue_symbol: venue_symbol.to_string(),
        base: entry.base_asset.trim().to_string(),
        quote: entry.quote_asset.trim().to_string(),
        price_tick,
        quantity_step,
        status: entry.status.trim().to_string(),
        max_leverage: entry.max_leverage,
    })
}

/// Fetch all market entries from `GET {rest_url}/exchangeInfo`.
pub async fn fetch_exchange_info(
    http: &reqwest::Client,
    rest_url: &str,
) -> Result<Vec<ExchangeInfoEntry>, String> {
    let url = format!("{}/exchangeInfo", rest_url.trim_end_matches('/'));
    get_json(http, VENUE, &url).await
}

/// Resolve the requested BULK native symbols (e.g. `["BTC-USD", "AAPL-USD"]`)
/// against `entries` from `/exchangeInfo`.
pub fn resolve_markets_from_exchange_info(
    requested: &[String],
    entries: &[ExchangeInfoEntry],
) -> Result<Vec<MarketDefinition>, String> {
    if requested.is_empty() {
        return Err("no BULK markets configured".to_string());
    }
    let by_symbol: HashMap<&str, &ExchangeInfoEntry> = entries
        .iter()
        .map(|entry| (entry.symbol.trim(), entry))
        .collect();
    let mut seen_native = HashSet::new();
    let mut distinct = DistinctNames::new(VENUE);
    let mut out = Vec::with_capacity(requested.len());
    for raw in requested {
        let symbol = raw.trim();
        if symbol.is_empty() {
            return Err("BULK recorded instruments contains an empty symbol".to_string());
        }
        if !seen_native.insert(symbol.to_string()) {
            return Err(format!("duplicate BULK market {symbol}"));
        }
        let entry = by_symbol
            .get(symbol)
            .copied()
            .ok_or_else(|| format!("BULK market {symbol} not found in /exchangeInfo"))?;
        let def = definition_from_exchange_info(entry)?;
        distinct.insert(&def.instrument, &def.venue_symbol)?;
        out.push(def);
    }
    Ok(out)
}

/// Fetch `/exchangeInfo` from `rest_url` and resolve `requested` native
/// symbols.
pub async fn resolve_markets(
    http: &reqwest::Client,
    rest_url: &str,
    requested: &[String],
) -> Result<Vec<MarketDefinition>, String> {
    let entries = fetch_exchange_info(http, rest_url).await?;
    resolve_markets_from_exchange_info(requested, &entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(symbol: &str, base: &str, quote: &str) -> ExchangeInfoEntry {
        ExchangeInfoEntry {
            symbol: symbol.to_string(),
            base_asset: base.to_string(),
            quote_asset: quote.to_string(),
            status: "TRADING".to_string(),
            price_precision: 3,
            size_decimals: 8,
            tick_size: 0.001,
            size_increment: 1e-8,
            min_notional: Some(50.0),
            max_leverage: Some(25),
        }
    }

    #[test]
    fn pins_canonical_names() {
        for (base, quote, expected) in [
            ("BTC", "USD", "BULK.BTCUSDP"),
            ("AAPL", "USD", "BULK.AAPLUSDP"),
            ("SKHYNIX", "USD", "BULK.SKHYNIXUSDP"),
            ("PUMP", "USD", "BULK.PUMPUSDP"),
            ("1000BONK", "USD", "BULK.1000BONKUSDP"),
        ] {
            assert_eq!(instrument_id_for(base, quote).unwrap(), expected);
        }
    }

    #[test]
    fn resolves_live_shaped_entries() {
        let entries = vec![
            entry("BTC-USD", "BTC", "USD"),
            entry("AAPL-USD", "AAPL", "USD"),
        ];
        let defs = resolve_markets_from_exchange_info(
            &["BTC-USD".to_string(), "AAPL-USD".to_string()],
            &entries,
        )
        .unwrap();
        assert_eq!(defs[0].instrument, "BULK.BTCUSDP");
        assert_eq!(defs[0].market_dir(), "BTCUSDP");
        assert_eq!(defs[0].price_tick, "0.001");
        assert_eq!(defs[0].quantity_step, "0.00000001");
        assert_eq!(defs[0].status, "TRADING");
        assert_eq!(defs[1].instrument, "BULK.AAPLUSDP");

        assert!(resolve_markets_from_exchange_info(&["NOPE-USD".to_string()], &entries).is_err());
        assert!(
            resolve_markets_from_exchange_info(
                &["BTC-USD".to_string(), "BTC-USD".to_string()],
                &entries
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_non_positive_tick_or_step() {
        let mut bad = entry("BTC-USD", "BTC", "USD");
        bad.tick_size = 0.0;
        assert!(definition_from_exchange_info(&bad).is_err());
        let mut bad = entry("BTC-USD", "BTC", "USD");
        bad.size_increment = 0.0;
        assert!(definition_from_exchange_info(&bad).is_err());
    }

    /// Values observed on the live `/exchangeInfo` (2026-12-22).
    #[test]
    fn parses_live_exchange_info() {
        let raw = r#"[
            {"symbol":"BTC-USD","baseAsset":"BTC","quoteAsset":"USD","status":"TRADING",
             "pricePrecision":2,"sizeDecimals":8,"tickSize":0.01,"sizeIncrement":1e-8,
             "minNotional":1.0,"maxLeverage":40,"orderTypes":["LIMIT"],
             "timeInForces":["GTC"]},
            {"symbol":"PUMP-USD","baseAsset":"PUMP","quoteAsset":"USD","status":"TRADING",
             "pricePrecision":6,"sizeDecimals":8,"tickSize":0.000001,"sizeIncrement":1e-8,
             "minNotional":50.0,"maxLeverage":10,"orderTypes":["LIMIT"],
             "timeInForces":["GTC"]}
        ]"#;
        let entries: Vec<ExchangeInfoEntry> = serde_json::from_str(raw).unwrap();
        let defs = resolve_markets_from_exchange_info(
            &["BTC-USD".to_string(), "PUMP-USD".to_string()],
            &entries,
        )
        .unwrap();
        assert_eq!(defs[0].price_tick, "0.01");
        assert_eq!(defs[0].quantity_step, "0.00000001");
        assert_eq!(defs[1].price_tick, "0.000001");
    }
}
