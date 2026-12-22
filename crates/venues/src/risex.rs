//! RISEx perpetual market definitions: what a market is, looked up from the
//! venue's public `GET /v1/markets`, and the instrument ID every installation
//! gives it.
//!
//! A host names a market by its native numeric ID, as `{"market_id": 1}`. The
//! naming rule keeps only ASCII letters and digits of `config.name`, uppercases
//! them, and appends `P` because every RISEx market on this endpoint is a
//! perpetual: `BTC/USDC` is `RISEX.BTCUSDCP`. Base and quote come from
//! `config.name`, not `base_asset_symbol` (which spells the whole pair on this
//! API). Quantities are base units; prices are quote per base. The market
//! directory is the native ID so a rename or deprecation cannot collide.

use crate::market_rest::{DistinctNames, get_json, parse_positive_decimal, symbol_part};
use serde::{Deserialize, Serialize};

/// The instrument ID prefix.
pub const VENUE: &str = "RISEX";
/// The production REST API.
pub const DEFAULT_REST_URL: &str = "https://api.rise.trade";
/// The production public market-data WebSocket.
pub const DEFAULT_WS_URL: &str = "wss://ws.rise.trade/ws";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;
/// The only quote/settlement asset the first recorder accepts.
pub const QUOTE_ASSET: &str = "USDC";

/// What kind of RISEx market a definition is. The public `/v1/markets` list is
/// perpetual-only; spot IDs (`0x8000 | index`) are rejected by this resolver.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketKind {
    Perp,
}

impl MarketKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Perp => "perp",
        }
    }
}

/// Everything needed to read one RISEx market's recording and enforce its
/// price/size grid, as `GET /v1/markets` described it when resolved. Recorders
/// write it into each segment's header. Decimal values stay strings, exactly
/// as the venue reports them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `RISEX.<BASE><QUOTE>P`, e.g. `RISEX.BTCUSDCP`.
    pub instrument: String,
    /// Native numeric market ID used by REST and WS subscriptions.
    pub market_id: u64,
    /// The venue's pair name, `BTC/USDC`.
    pub venue_symbol: String,
    pub kind: MarketKind,
    pub base: String,
    pub quote: String,
    /// Venue category (`crypto`, `stocks`, `commodity`, `index_etf`). Kept in
    /// the definition so RWA/session confounds stay visible to research.
    pub category: String,
    /// Minimum price increment in quote/base, e.g. `"0.1"`.
    pub price_tick: String,
    /// Minimum size increment in base units, e.g. `"0.000001"`.
    pub quantity_step: String,
    /// Minimum order size in base units, e.g. `"0.00015"`.
    pub min_order_size: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_leverage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maintenance_margin_factor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_price_band: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_interest_limit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_position_size: Option<String>,
    /// Unix seconds; 0 means the venue did not record a launch time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launched_at: Option<u64>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `BTCUSDCP`.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }

    /// The market's directory under `risex/perp/events/`: the native ID, so a
    /// renamed or deprecated market cannot collide with its replacement.
    pub fn market_dir(&self) -> String {
        self.market_id.to_string()
    }
}

/// One entry of the top-level `GET /v1/markets` response.
#[derive(Clone, Debug, Deserialize)]
pub struct MarketsResponse {
    pub data: MarketsData,
}

#[derive(Clone, Debug, Deserialize)]
pub struct MarketsData {
    #[serde(default)]
    pub markets: Vec<MarketInfo>,
    #[serde(default)]
    pub spot_markets: Vec<MarketInfo>,
}

/// One perp row of `GET /v1/markets`. `market_id` is a string on the wire.
#[derive(Clone, Debug, Deserialize)]
pub struct MarketInfo {
    pub market_id: String,
    pub config: MarketConfigInfo,
    #[serde(default)]
    pub quote_asset_symbol: Option<String>,
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub max_position_size: Option<String>,
    #[serde(default)]
    pub launched_at: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct MarketConfigInfo {
    pub name: String,
    pub step_price: String,
    pub step_size: String,
    pub min_order_size: String,
    #[serde(default)]
    pub unlocked: bool,
    #[serde(default)]
    pub max_leverage: Option<String>,
    #[serde(default)]
    pub maintenance_margin_factor: Option<String>,
    #[serde(default)]
    pub match_price_band: Option<String>,
    #[serde(default)]
    pub open_interest_limit: Option<String>,
}

/// Canonical instrument ID for a RISEx perp: `RISEX.<BASE><QUOTE>P`.
pub fn instrument_id_for(base: &str, quote: &str) -> Result<String, String> {
    let base = symbol_part(VENUE, base)?;
    let quote = symbol_part(VENUE, quote)?;
    Ok(format!("{VENUE}.{base}{quote}P"))
}

/// Split a `config.name` such as `BTC/USDC` into its base and quote. Only the
/// first `/` separates them; a name without one is refused.
fn split_pair(venue_symbol: &str) -> Result<(&str, &str), String> {
    let (base, quote) = venue_symbol
        .split_once('/')
        .ok_or_else(|| format!("RISEx market name {venue_symbol:?} is not BASE/QUOTE"))?;
    if base.is_empty() || quote.is_empty() || quote.contains('/') {
        return Err(format!(
            "RISEx market name {venue_symbol:?} is not BASE/QUOTE"
        ));
    }
    Ok((base.trim(), quote.trim()))
}

/// Build a [`MarketDefinition`] from one `/v1/markets` row, refusing spot IDs,
/// inactive or locked markets, non-USDC quotes, uncategorized rows, and bad
/// price/size grids.
pub fn definition_from_market(market: &MarketInfo) -> Result<MarketDefinition, String> {
    let market_id: u64 = market
        .market_id
        .trim()
        .parse()
        .map_err(|_| format!("RISEx market_id {:?} is not a u64", market.market_id))?;
    // Spot IDs occupy a disjoint high range (`0x8000 | index`).
    if market_id & 0x8000 != 0 {
        return Err(format!(
            "RISEx market {market_id} is a spot ID; this recorder is perpetual-only"
        ));
    }
    let venue_symbol = market.config.name.trim();
    let (base_raw, quote_raw) = split_pair(venue_symbol)?;
    let quote_asset = market.quote_asset_symbol.as_deref().unwrap_or("").trim();
    if !quote_asset.eq_ignore_ascii_case(QUOTE_ASSET) {
        return Err(format!(
            "RISEx market {market_id} ({venue_symbol}) quotes in {quote_asset:?}, not {QUOTE_ASSET}"
        ));
    }
    if !quote_raw.eq_ignore_ascii_case(QUOTE_ASSET) {
        return Err(format!(
            "RISEx market {market_id} ({venue_symbol}) quote does not match {QUOTE_ASSET}"
        ));
    }
    if !market.active {
        return Err(format!(
            "RISEx market {market_id} ({venue_symbol}) is inactive"
        ));
    }
    if !market.config.unlocked {
        return Err(format!(
            "RISEx market {market_id} ({venue_symbol}) is locked"
        ));
    }
    let category = market.category.as_deref().unwrap_or("").trim();
    if category.is_empty() {
        return Err(format!(
            "RISEx market {market_id} ({venue_symbol}) has no category"
        ));
    }
    let price_tick = market.config.step_price.trim().to_owned();
    if parse_positive_decimal(&price_tick).is_none() {
        return Err(format!(
            "RISEx market {market_id} ({venue_symbol}) has invalid step_price {price_tick:?}"
        ));
    }
    let quantity_step = market.config.step_size.trim().to_owned();
    if parse_positive_decimal(&quantity_step).is_none() {
        return Err(format!(
            "RISEx market {market_id} ({venue_symbol}) has invalid step_size {quantity_step:?}"
        ));
    }
    let min_order_size = market.config.min_order_size.trim().to_owned();
    if parse_positive_decimal(&min_order_size).is_none() {
        return Err(format!(
            "RISEx market {market_id} ({venue_symbol}) has invalid min_order_size {min_order_size:?}"
        ));
    }
    let base = symbol_part(VENUE, base_raw)?;
    let quote = symbol_part(VENUE, quote_raw)?;
    if base.is_empty() || quote.is_empty() {
        return Err(format!(
            "RISEx market {market_id} ({venue_symbol}) has an empty base or quote"
        ));
    }
    let instrument = format!("{VENUE}.{base}{quote}P");
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument,
        market_id,
        venue_symbol: venue_symbol.to_owned(),
        kind: MarketKind::Perp,
        base,
        quote,
        category: category.to_owned(),
        price_tick,
        quantity_step,
        min_order_size,
        max_leverage: market.config.max_leverage.clone(),
        maintenance_margin_factor: market.config.maintenance_margin_factor.clone(),
        match_price_band: market.config.match_price_band.clone(),
        open_interest_limit: market.config.open_interest_limit.clone(),
        max_position_size: market.max_position_size.clone(),
        launched_at: market
            .launched_at
            .as_deref()
            .and_then(|raw| raw.trim().parse::<u64>().ok()),
    })
}

/// Resolve the requested native market IDs against a `/v1/markets` response,
/// preserving request order and refusing duplicates.
pub fn resolve_markets_from_listing(
    requested: &[u64],
    response: &MarketsResponse,
) -> Result<Vec<MarketDefinition>, String> {
    if requested.is_empty() {
        return Err("no RISEx markets configured".to_string());
    }
    let mut distinct = DistinctNames::new(VENUE);
    let mut seen = std::collections::BTreeSet::new();
    let mut out = Vec::with_capacity(requested.len());
    for &market_id in requested {
        if !seen.insert(market_id) {
            return Err(format!("RISEx market_id {market_id} is listed twice"));
        }
        let market = response
            .data
            .markets
            .iter()
            .find(|market| market.market_id.trim().parse::<u64>().ok() == Some(market_id))
            .ok_or_else(|| format!("RISEx lists no perpetual market {market_id}"))?;
        let def = definition_from_market(market)?;
        distinct.insert(&def.instrument, def.market_id)?;
        out.push(def);
    }
    Ok(out)
}

/// Fetch `GET {rest_url}/v1/markets` and resolve the requested native IDs.
pub async fn resolve_markets(
    http: &reqwest::Client,
    rest_url: &str,
    market_ids: &[u64],
) -> Result<Vec<MarketDefinition>, String> {
    let url = format!("{}/v1/markets", rest_url.trim_end_matches('/'));
    let response: MarketsResponse = get_json(http, VENUE, &url).await?;
    resolve_markets_from_listing(market_ids, &response)
}

/// Fetch and resolve one market.
pub async fn resolve_market(
    http: &reqwest::Client,
    rest_url: &str,
    market_id: u64,
) -> Result<MarketDefinition, String> {
    let mut defs = resolve_markets(http, rest_url, &[market_id]).await?;
    Ok(defs.remove(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn market(raw: &str) -> MarketInfo {
        serde_json::from_str(raw).unwrap()
    }

    fn response(rows: &[MarketInfo]) -> MarketsResponse {
        MarketsResponse {
            data: MarketsData {
                markets: rows.to_vec(),
                spot_markets: Vec::new(),
            },
        }
    }

    const BTC: &str = r#"{
        "market_id":"1",
        "config":{"name":"BTC/USDC","quote":"0xe436820b","step_size":"0.000001",
                   "step_price":"0.1","maintenance_margin_factor":"83.333333333333333333",
                   "max_leverage":"50","min_order_size":"0.00015","unlocked":true,
                   "open_interest_limit":"750","match_price_band":"0.02"},
        "base_asset_symbol":"BTC/USDC","quote_asset_symbol":"USDC",
        "max_position_size":"100000000","active":true,"category":"crypto",
        "launched_at":"1774951448"
    }"#;

    fn btc_like(id: &str, name: &str, category: &str) -> String {
        format!(
            r#"{{"market_id":"{id}","config":{{"name":"{name}","step_size":"1",
                "step_price":"0.00001","min_order_size":"20","unlocked":true}},
                "quote_asset_symbol":"USDC","active":true,"category":"{category}"}}"#
        )
    }

    #[test]
    fn pins_canonical_names() {
        assert_eq!(instrument_id_for("BTC", "USDC").unwrap(), "RISEX.BTCUSDCP");
        assert_eq!(
            instrument_id_for("1000PEPE", "USDC").unwrap(),
            "RISEX.1000PEPEUSDCP"
        );
        assert_eq!(instrument_id_for("XBT", "USDC").unwrap(), "RISEX.XBTUSDCP");
        // Config is authoritative: this is the resolved pair, not a rename
        // map. A future BRK.B-style name would drop the dot here.
        assert_eq!(
            instrument_id_for("BRK.B", "USDC").unwrap(),
            "RISEX.BRKBUSDCP"
        );
    }

    #[test]
    fn resolves_native_market_id_to_definition() {
        let def = definition_from_market(&market(BTC)).unwrap();
        assert_eq!(def.schema_version, DEFINITION_SCHEMA_VERSION);
        assert_eq!(def.instrument, "RISEX.BTCUSDCP");
        assert_eq!(def.symbol(), "BTCUSDCP");
        assert_eq!(def.market_id, 1);
        assert_eq!(def.market_dir(), "1");
        assert_eq!(def.kind, MarketKind::Perp);
        assert_eq!(def.base, "BTC");
        assert_eq!(def.quote, "USDC");
        assert_eq!(def.category, "crypto");
        assert_eq!(def.price_tick, "0.1");
        assert_eq!(def.quantity_step, "0.000001");
        assert_eq!(def.min_order_size, "0.00015");
        assert_eq!(def.max_leverage.as_deref(), Some("50"));
        assert_eq!(
            def.maintenance_margin_factor.as_deref(),
            Some("83.333333333333333333")
        );
        assert_eq!(def.match_price_band.as_deref(), Some("0.02"));
        assert_eq!(def.open_interest_limit.as_deref(), Some("750"));
        assert_eq!(def.max_position_size.as_deref(), Some("100000000"));
        assert_eq!(def.launched_at, Some(1_774_951_448));
        let json = serde_json::to_string(&def).unwrap();
        assert_eq!(
            serde_json::from_str::<MarketDefinition>(&json).unwrap(),
            def
        );
    }

    #[test]
    fn rejects_spot_inactive_locked_wrong_quote_uncategorized_and_bad_grids() {
        // Spot ID range 0x8000 | index.
        let spot = btc_like("32769", "ETH/USDC", "crypto");
        let err = definition_from_market(&market(&spot)).unwrap_err();
        assert!(err.contains("spot ID"), "{err}");

        let mut row = market(BTC);
        row.active = false;
        let err = definition_from_market(&row).unwrap_err();
        assert!(err.contains("inactive"), "{err}");

        let mut row = market(BTC);
        row.config.unlocked = false;
        let err = definition_from_market(&row).unwrap_err();
        assert!(err.contains("locked"), "{err}");

        let mut row = market(BTC);
        row.quote_asset_symbol = Some("USDT".into());
        assert!(definition_from_market(&row).is_err());

        let mut row = market(BTC);
        row.category = Some(String::new());
        assert!(definition_from_market(&row).is_err());

        let mut row = market(BTC);
        row.config.step_price = "0".into();
        assert!(definition_from_market(&row).is_err());

        let mut row = market(BTC);
        row.config.step_size = "-1".into();
        assert!(definition_from_market(&row).is_err());

        let mut row = market(BTC);
        row.config.min_order_size = "NaN".into();
        assert!(definition_from_market(&row).is_err());

        let mut row = market(BTC);
        row.config.name = "BTCUSDC".into();
        assert!(definition_from_market(&row).is_err());
    }

    #[test]
    fn resolves_requested_ids_and_rejects_unknown_duplicate_and_name_collisions() {
        let doge_new = market(&btc_like("14", "DOGE/USDC", "crypto"));
        let doge_deprecated = market(&format!(
            r#"{{"market_id":"13","config":{{"name":"DOGE/USDC [deprecated-1]",
                "step_size":"0.01","step_price":"0.0001","min_order_size":"100",
                "unlocked":true}},"quote_asset_symbol":"USDC","active":false,
                "category":""}}"#
        ));
        let listings = response(&[market(BTC), doge_new, doge_deprecated]);
        let defs = resolve_markets_from_listing(&[1, 14], &listings).unwrap();
        assert_eq!(
            defs.iter()
                .map(|d| d.instrument.as_str())
                .collect::<Vec<_>>(),
            ["RISEX.BTCUSDCP", "RISEX.DOGEUSDCP"]
        );
        assert!(resolve_markets_from_listing(&[99], &listings).is_err());
        assert!(resolve_markets_from_listing(&[1, 1], &listings).is_err());
        // Both active rows would share a canonical name; refuse rather than
        // suffixing one.
        let collide = market(&btc_like("15", "BTC/USDC", "crypto"));
        let listings = response(&[market(BTC), collide]);
        let err = resolve_markets_from_listing(&[1, 15], &listings).unwrap_err();
        assert!(err.contains("would both be RISEX.BTCUSDCP"), "{err}");
    }

    /// The live listing still names the requested markets as the validation
    /// probe observed. Run with `cargo test -p monte-venues -- --ignored risex_live_api`.
    #[tokio::test]
    #[ignore = "calls the live RISEx API"]
    async fn risex_live_api_names_markets_as_pinned() {
        let defs = resolve_markets(&reqwest::Client::new(), DEFAULT_REST_URL, &[1, 5, 23, 46])
            .await
            .unwrap();
        assert_eq!(
            defs.iter()
                .map(|d| d.instrument.as_str())
                .collect::<Vec<_>>(),
            [
                "RISEX.BTCUSDCP",
                "RISEX.HYPEUSDCP",
                "RISEX.PUMPUSDCP",
                "RISEX.XMRUSDCP"
            ]
        );
        for def in defs {
            assert_eq!(def.quote, QUOTE_ASSET);
            assert_eq!(def.kind, MarketKind::Perp);
            assert!(!def.price_tick.is_empty());
            assert!(!def.quantity_step.is_empty());
            assert!(!def.min_order_size.is_empty());
        }
    }
}
