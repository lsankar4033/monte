//! Phemex market definitions: spot `s*USDT` pairs and USD-M linear perpetuals,
//! resolved from `GET /public/products`, and the instrument ID every
//! installation gives them.
//!
//! A host names markets as `{"category": "spot", "symbol": "sBTCUSDT"}` or
//! `{"category": "perp", "symbol": "BTCUSDT"}`. The naming rule is:
//! - Spot: `PHEMEX.<BASE><QUOTE>`, so `sBTCUSDT` is `PHEMEX.BTCUSDT`.
//! - Linear perpetual: `PHEMEX.<BASE><QUOTE>P`, so `BTCUSDT` is
//!   `PHEMEX.BTCUSDTP`.
//!
//! Phemex quotes scaled integer (`Ep`) and real-value (`Rp`) representations.
//! Spot book/trade wire quantities are raw integers scaled by the base
//! currency's `valueScale` and prices by the product's `priceScale`; linear
//! perpetuals use `priceRp`/`sizeRq` real-value strings in base and quote
//! units. Both categories therefore size in base units, and neither needs a
//! contract multiplier.

use crate::market_rest::{
    DistinctNames, get_json, normalize_optional_positive, parse_positive_decimal, validate_symbol,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The instrument ID prefix.
pub const VENUE: &str = "PHEMEX";
pub const DEFAULT_REST_URL: &str = "https://api.phemex.com";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Phemex market category: spot or USD-M linear perpetual.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    Spot,
    Perp,
}

impl Category {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::Perp => "perp",
        }
    }

    /// Phemex's WebSocket channel family for this category.
    pub fn book_method(self) -> &'static str {
        match self {
            Self::Spot => "orderbook.subscribe",
            Self::Perp => "orderbook_p.subscribe",
        }
    }

    pub fn trade_method(self) -> &'static str {
        match self {
            Self::Spot => "trade.subscribe",
            Self::Perp => "trade_p.subscribe",
        }
    }
}

/// Whether a Phemex instrument symbol sizes in contracts. Neither category
/// does: spot and linear perpetual sizes are base units.
pub fn sizes_in_contracts(_symbol: &str) -> bool {
    false
}

/// A market as a host lists it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketId {
    pub category: Category,
    /// Native Phemex symbol: `sBTCUSDT` on spot, `BTCUSDT` on linear perp.
    pub symbol: String,
}

/// Everything needed to read one Phemex market's recording, as
/// `GET /public/products` described it when the market was resolved.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `PHEMEX.<BASE><QUOTE>` (spot) or `PHEMEX.<BASE><QUOTE>P` (perp).
    pub instrument: String,
    pub category: Category,
    /// Native Phemex symbol, e.g. `sBTCUSDT` or `BTCUSDT`.
    pub symbol: String,
    pub base: String,
    pub quote: String,
    /// Price tick in quote units, as a decimal string.
    pub tick_size: String,
    /// Base-quantity step, as a decimal string.
    pub qty_step: String,
    /// Divisor for spot `priceEp` (`10^priceScale`). `None` on perpetuals,
    /// whose wire prices are real-value strings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price_scale: Option<u32>,
    /// Divisor for spot `priceEp`/`qty` base-currency raw values
    /// (`10^valueScale`). `None` on perpetuals, whose wire sizes are
    /// real-value strings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_scale: Option<u32>,
    /// Minimum quote notional, when reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_notional: Option<String>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the dot.
    pub fn instrument_symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }

    /// Spot and linear perpetuals both report sizes in base units.
    pub fn quantity_multiplier(&self) -> Result<f64, String> {
        Ok(1.0)
    }

    /// Convert a raw spot price in `priceEp` to quote units.
    pub fn price_from_ep(&self, raw: i64) -> f64 {
        scale_by(self.price_scale.unwrap_or(0), raw)
    }

    /// Convert a raw spot base quantity in `baseQtyEv` units to base units.
    pub fn size_from_ev(&self, raw: i64) -> f64 {
        scale_by(self.value_scale.unwrap_or(0), raw)
    }
}

fn scale_by(scale: u32, raw: i64) -> f64 {
    raw as f64 / 10f64.powi(scale.min(18) as i32)
}

/// The instrument ID the naming rule gives a market.
pub fn instrument_id(category: Category, base: &str, quote: &str) -> Result<String, String> {
    validate_symbol("Phemex base", base)?;
    validate_symbol("Phemex quote", quote)?;
    Ok(match category {
        Category::Spot => format!("{VENUE}.{base}{quote}"),
        Category::Perp => format!("{VENUE}.{base}{quote}P"),
    })
}

/// One entry of `/public/products.products` (spot and classic contracts).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpotProduct {
    pub symbol: String,
    #[serde(rename = "type")]
    pub product_type: String,
    // `/public/products.products` mixes spot rows with classic inverse
    // perpetuals that have no base currency. Keep those rows deserializable
    // so `resolve_spot` can reject them by product type; a genuinely
    // malformed spot row still fails the positive-scale checks below.
    #[serde(default)]
    pub base_currency: String,
    #[serde(default)]
    pub quote_currency: String,
    #[serde(default)]
    pub price_scale: u32,
    #[serde(default)]
    pub price_precision: u32,
    #[serde(default)]
    pub quote_tick_size: Option<String>,
    #[serde(default)]
    pub base_tick_size: Option<String>,
    #[serde(default)]
    pub min_order_value: Option<String>,
    #[serde(default)]
    pub status: String,
}

/// One entry of `/public/products.perpProductsV2` (USD-M linear perps).
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PerpProduct {
    pub symbol: String,
    #[serde(rename = "type")]
    pub product_type: String,
    #[serde(default)]
    pub base_currency: String,
    #[serde(default)]
    pub quote_currency: String,
    #[serde(default)]
    pub settle_currency: String,
    #[serde(default)]
    pub tick_size: String,
    #[serde(default)]
    pub qty_step_size: String,
    #[serde(default)]
    pub min_order_value_rv: Option<String>,
    #[serde(default)]
    pub status: String,
}

/// One entry of `/public/products.currencies`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Currency {
    pub currency: String,
    pub value_scale: u32,
    pub status: String,
}

/// Envelope returned by `GET /public/products`.
#[derive(Clone, Debug, Deserialize)]
pub struct ProductsResponse {
    pub code: i64,
    #[serde(default)]
    pub msg: Option<String>,
    pub data: ProductsData,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ProductsData {
    #[serde(default)]
    pub currencies: Vec<Currency>,
    #[serde(default)]
    pub products: Vec<SpotProduct>,
    #[serde(default, rename = "perpProductsV2")]
    pub perp_products_v2: Vec<PerpProduct>,
}

/// Resolve spot markets from a `/public/products` listing plus its currency
/// scales, preserving `markets` order.
pub fn resolve_spot(
    markets: &[MarketId],
    listed: &[SpotProduct],
    currencies: &[Currency],
) -> Result<Vec<MarketDefinition>, String> {
    let by_symbol: BTreeMap<&str, &SpotProduct> = listed
        .iter()
        .map(|item| (item.symbol.as_str(), item))
        .collect();
    let by_currency: BTreeMap<&str, &Currency> = currencies
        .iter()
        .map(|item| (item.currency.as_str(), item))
        .collect();
    let mut names = DistinctNames::new("Phemex spot");
    let mut definitions = Vec::with_capacity(markets.len());
    for market in markets {
        if market.category != Category::Spot {
            return Err(format!(
                "expected Phemex spot market, got {:?} {}",
                market.category, market.symbol
            ));
        }
        let Some(info) = by_symbol.get(market.symbol.as_str()) else {
            return Err(format!("Phemex spot does not list {}", market.symbol));
        };
        if info.product_type != "Spot" {
            return Err(format!(
                "Phemex {} has product type {:?}, not Spot",
                market.symbol, info.product_type
            ));
        }
        if info.status != "Listed" {
            return Err(format!(
                "Phemex spot {} is {}, not Listed",
                market.symbol, info.status
            ));
        }
        if info.quote_currency != "USDT" {
            return Err(format!(
                "Phemex spot {} is {}-quoted; only s*USDT spot is supported",
                market.symbol, info.quote_currency
            ));
        }
        if !market.symbol.starts_with('s') {
            return Err(format!(
                "Phemex spot symbol {:?} must be the native s<BASE><QUOTE> form",
                market.symbol
            ));
        }
        let expected_suffix = format!("{}{}", info.base_currency, info.quote_currency);
        if market.symbol.strip_prefix('s') != Some(expected_suffix.as_str()) {
            return Err(format!(
                "Phemex spot {} lists base/quote {}/{}, which does not match its symbol",
                market.symbol, info.base_currency, info.quote_currency
            ));
        }
        let Some(currency) = by_currency.get(info.base_currency.as_str()) else {
            return Err(format!(
                "Phemex spot {} base currency {} is absent from /public/products currencies",
                market.symbol, info.base_currency
            ));
        };
        if currency.status != "Listed" {
            return Err(format!(
                "Phemex currency {} is {}, not Listed",
                currency.currency, currency.status
            ));
        }
        if info.base_currency.is_empty() || info.quote_currency.is_empty() {
            return Err(format!(
                "Phemex spot {} has an empty base or quote currency",
                market.symbol
            ));
        }
        if info.price_scale > 18 || currency.value_scale > 18 {
            return Err(format!(
                "Phemex spot {} has unsupported priceScale={} valueScale={}",
                market.symbol, info.price_scale, currency.value_scale
            ));
        }
        let tick_size = info
            .quote_tick_size
            .as_deref()
            .and_then(|raw| raw.split_whitespace().next())
            .filter(|raw| parse_positive_decimal(raw).is_some())
            .map(str::to_string)
            .or_else(|| {
                // quoteTickSize is authoritative where present; fall back to
                // the quote currency's usual price precision.
                Some(format!(
                    "{:.precision$}",
                    10f64.powi(-(info.price_precision as i32)),
                    precision = info.price_precision as usize
                ))
            })
            .ok_or_else(|| format!("Phemex spot {} has invalid tick size", market.symbol))?;
        let qty_step = info
            .base_tick_size
            .as_deref()
            .and_then(|raw| raw.split_whitespace().next())
            .filter(|raw| parse_positive_decimal(raw).is_some())
            .map(str::to_string)
            .unwrap_or_else(|| {
                format!(
                    "{:.precision$}",
                    10f64.powi(-(currency.value_scale as i32)),
                    precision = currency.value_scale as usize
                )
            });
        let instrument = instrument_id(Category::Spot, &info.base_currency, &info.quote_currency)?;
        names.insert(&instrument, &market.symbol)?;
        definitions.push(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument,
            category: Category::Spot,
            symbol: info.symbol.clone(),
            base: info.base_currency.clone(),
            quote: info.quote_currency.clone(),
            tick_size,
            qty_step,
            price_scale: Some(info.price_scale),
            value_scale: Some(currency.value_scale),
            min_notional: info
                .min_order_value
                .as_deref()
                .and_then(|raw| raw.split_whitespace().next())
                .and_then(|raw| normalize_optional_positive(Some(raw))),
        });
    }
    Ok(definitions)
}

/// Resolve USD-M linear perpetuals from a `/public/products` listing,
/// preserving `markets` order.
pub fn resolve_perp(
    markets: &[MarketId],
    listed: &[PerpProduct],
) -> Result<Vec<MarketDefinition>, String> {
    let by_symbol: BTreeMap<&str, &PerpProduct> = listed
        .iter()
        .map(|item| (item.symbol.as_str(), item))
        .collect();
    let mut names = DistinctNames::new("Phemex perp");
    let mut definitions = Vec::with_capacity(markets.len());
    for market in markets {
        if market.category != Category::Perp {
            return Err(format!(
                "expected Phemex perp market, got {:?} {}",
                market.category, market.symbol
            ));
        }
        let Some(info) = by_symbol.get(market.symbol.as_str()) else {
            return Err(format!("Phemex linear perps do not list {}", market.symbol));
        };
        if info.product_type != "PerpetualV2" {
            return Err(format!(
                "Phemex {} has product type {:?}, not PerpetualV2",
                market.symbol, info.product_type
            ));
        }
        if info.status != "Listed" {
            return Err(format!(
                "Phemex perp {} is {}, not Listed",
                market.symbol, info.status
            ));
        }
        if info.quote_currency != "USDT" && info.quote_currency != "USDC" {
            return Err(format!(
                "Phemex perp {} is {}-quoted; only USD-M linear perps are supported",
                market.symbol, info.quote_currency
            ));
        }
        if info.settle_currency != info.quote_currency {
            return Err(format!(
                "Phemex perp {} settles in {}, not its quote {}",
                market.symbol, info.settle_currency, info.quote_currency
            ));
        }
        if parse_positive_decimal(&info.tick_size).is_none() {
            return Err(format!(
                "Phemex perp {} has invalid tickSize {:?}",
                market.symbol, info.tick_size
            ));
        }
        if parse_positive_decimal(&info.qty_step_size).is_none() {
            return Err(format!(
                "Phemex perp {} has invalid qtyStepSize {:?}",
                market.symbol, info.qty_step_size
            ));
        }
        let instrument = instrument_id(Category::Perp, &info.base_currency, &info.quote_currency)?;
        names.insert(&instrument, &market.symbol)?;
        definitions.push(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument,
            category: Category::Perp,
            symbol: info.symbol.clone(),
            base: info.base_currency.clone(),
            quote: info.quote_currency.clone(),
            tick_size: info.tick_size.trim().to_string(),
            qty_step: info.qty_step_size.trim().to_string(),
            price_scale: None,
            value_scale: None,
            min_notional: info
                .min_order_value_rv
                .as_deref()
                .and_then(|raw| normalize_optional_positive(Some(raw))),
        });
    }
    Ok(definitions)
}

/// Fetch `/public/products` and resolve every market in `markets`, preserving
/// order.
pub async fn fetch_definitions(
    client: &reqwest::Client,
    rest_url: &str,
    markets: &[MarketId],
) -> Result<Vec<MarketDefinition>, String> {
    let url = format!("{}/public/products", rest_url.trim_end_matches('/'));
    let response: ProductsResponse = get_json(client, "Phemex products", &url).await?;
    if response.code != 0 {
        return Err(format!(
            "Phemex /public/products returned code {}: {}",
            response.code,
            response.msg.as_deref().unwrap_or("unknown error")
        ));
    }
    let spot_ids: Vec<MarketId> = markets
        .iter()
        .filter(|m| m.category == Category::Spot)
        .cloned()
        .collect();
    let perp_ids: Vec<MarketId> = markets
        .iter()
        .filter(|m| m.category == Category::Perp)
        .cloned()
        .collect();
    let mut spot_defs = if spot_ids.is_empty() {
        Vec::new()
    } else {
        resolve_spot(
            &spot_ids,
            &response.data.products,
            &response.data.currencies,
        )?
    };
    let mut perp_defs = if perp_ids.is_empty() {
        Vec::new()
    } else {
        resolve_perp(&perp_ids, &response.data.perp_products_v2)?
    };
    let mut spot_iter = spot_defs.drain(..);
    let mut perp_iter = perp_defs.drain(..);
    let mut ordered = Vec::with_capacity(markets.len());
    for market in markets {
        let def = match market.category {
            Category::Spot => spot_iter.next().expect("spot def count matches"),
            Category::Perp => perp_iter.next().expect("perp def count matches"),
        };
        ordered.push(def);
    }
    Ok(ordered)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CURRENCIES: &str = r#"[
      {"currency":"BTC","valueScale":8,"status":"Listed"},
      {"currency":"SHIB","valueScale":2,"status":"Listed"},
      {"currency":"OLD","valueScale":8,"status":"Delisted"}
    ]"#;

    const SPOT: &str = r#"[
      {"symbol":"sBTCUSDT","type":"Spot","baseCurrency":"BTC","quoteCurrency":"USDT",
       "priceScale":8,"pricePrecision":2,"quoteTickSize":"0.01 USDT",
       "baseTickSize":"0.000001 BTC","minOrderValue":"1 USDT","status":"Listed"},
      {"symbol":"sSHIBUSDT","type":"Spot","baseCurrency":"SHIB","quoteCurrency":"USDT",
       "priceScale":8,"pricePrecision":8,"quoteTickSize":"0.00000001 USDT",
       "baseTickSize":"1 SHIB","minOrderValue":"1 USDT","status":"Listed"},
      {"symbol":"sOLDUSDT","type":"Spot","baseCurrency":"OLD","quoteCurrency":"USDT",
       "priceScale":8,"pricePrecision":2,"quoteTickSize":"0.01 USDT",
       "baseTickSize":"1 OLD","minOrderValue":"1 USDT","status":"Listed"},
      {"symbol":"sXRPUSDC","type":"Spot","baseCurrency":"XRP","quoteCurrency":"USDC",
       "priceScale":8,"pricePrecision":4,"quoteTickSize":"0.0001 USDC",
       "baseTickSize":"0.1 XRP","minOrderValue":"1 USDC","status":"Listed"},
      {"symbol":"sDELISTEDUSDT","type":"Spot","baseCurrency":"BTC","quoteCurrency":"USDT",
       "priceScale":8,"pricePrecision":2,"quoteTickSize":"0.01 USDT",
       "baseTickSize":"0.000001 BTC","minOrderValue":"1 USDT","status":"Delisted"}
    ]"#;

    const PERP: &str = r#"[
      {"symbol":"BTCUSDT","type":"PerpetualV2","baseCurrency":"BTC","quoteCurrency":"USDT",
       "settleCurrency":"USDT","tickSize":"0.1","qtyStepSize":"0.001",
       "minOrderValueRv":"1","status":"Listed"},
      {"symbol":"ETHUSDC","type":"PerpetualV2","baseCurrency":"ETH","quoteCurrency":"USDC",
       "settleCurrency":"USDC","tickSize":"0.01","qtyStepSize":"0.01",
       "minOrderValueRv":"1","status":"Listed"},
      {"symbol":"OLDUSDT","type":"PerpetualV2","baseCurrency":"OLD","quoteCurrency":"USDT",
       "settleCurrency":"USDT","tickSize":"0.1","qtyStepSize":"1",
       "minOrderValueRv":"1","status":"Delisted"}
    ]"#;

    #[test]
    fn resolves_spot_with_raw_scaling_and_perp_real_values() {
        let currencies: Vec<Currency> = serde_json::from_str(CURRENCIES).unwrap();
        let listed: Vec<SpotProduct> = serde_json::from_str(SPOT).unwrap();
        let defs = resolve_spot(
            &[
                MarketId {
                    category: Category::Spot,
                    symbol: "sBTCUSDT".into(),
                },
                MarketId {
                    category: Category::Spot,
                    symbol: "sSHIBUSDT".into(),
                },
            ],
            &listed,
            &currencies,
        )
        .unwrap();
        assert_eq!(defs[0].instrument, "PHEMEX.BTCUSDT");
        assert_eq!(defs[0].tick_size, "0.01");
        assert_eq!(defs[0].qty_step, "0.000001");
        assert_eq!(defs[0].min_notional.as_deref(), Some("1"));
        assert_eq!(defs[0].price_scale, Some(8));
        assert_eq!(defs[0].value_scale, Some(8));
        assert_eq!(defs[0].price_from_ep(4_655_013_000_000), 46550.13);
        assert_eq!(defs[0].size_from_ev(5_551_900), 0.055519);
        assert_eq!(defs[0].quantity_multiplier().unwrap(), 1.0);

        assert_eq!(defs[1].instrument, "PHEMEX.SHIBUSDT");
        assert_eq!(defs[1].value_scale, Some(2));
        assert_eq!(defs[1].qty_step, "1");
        assert_eq!(defs[1].size_from_ev(100), 1.0);

        let perp_listed: Vec<PerpProduct> = serde_json::from_str(PERP).unwrap();
        let perps = resolve_perp(
            &[
                MarketId {
                    category: Category::Perp,
                    symbol: "BTCUSDT".into(),
                },
                MarketId {
                    category: Category::Perp,
                    symbol: "ETHUSDC".into(),
                },
            ],
            &perp_listed,
        )
        .unwrap();
        assert_eq!(perps[0].instrument, "PHEMEX.BTCUSDTP");
        assert_eq!(perps[0].tick_size, "0.1");
        assert_eq!(perps[0].qty_step, "0.001");
        assert_eq!(perps[0].price_scale, None);
        assert_eq!(perps[0].value_scale, None);
        assert_eq!(perps[0].quantity_multiplier().unwrap(), 1.0);
        assert_eq!(perps[1].instrument, "PHEMEX.ETHUSDCP");
    }

    #[test]
    fn pins_canonical_names_and_base_units() {
        for (category, base, quote, expected) in [
            (Category::Spot, "BTC", "USDT", "PHEMEX.BTCUSDT"),
            (Category::Spot, "SHIB", "USDT", "PHEMEX.SHIBUSDT"),
            (Category::Perp, "BTC", "USDT", "PHEMEX.BTCUSDTP"),
            (Category::Perp, "ETH", "USDC", "PHEMEX.ETHUSDCP"),
        ] {
            assert_eq!(instrument_id(category, base, quote).unwrap(), expected);
        }
        assert!(!sizes_in_contracts("BTCUSDT"));
        assert!(!sizes_in_contracts("BTCUSDTP"));
    }

    #[test]
    fn refuses_delisted_inverse_and_mismatched_markets() {
        let currencies: Vec<Currency> = serde_json::from_str(CURRENCIES).unwrap();
        let listed: Vec<SpotProduct> = serde_json::from_str(SPOT).unwrap();
        let err = resolve_spot(
            &[MarketId {
                category: Category::Spot,
                symbol: "sDELISTEDUSDT".into(),
            }],
            &listed,
            &currencies,
        )
        .unwrap_err();
        assert!(err.contains("Delisted"), "{err}");
        let err = resolve_spot(
            &[MarketId {
                category: Category::Spot,
                symbol: "sXRPUSDC".into(),
            }],
            &listed,
            &currencies,
        )
        .unwrap_err();
        assert!(err.contains("USDT"), "{err}");
        let err = resolve_spot(
            &[MarketId {
                category: Category::Spot,
                symbol: "sOLDUSDT".into(),
            }],
            &listed,
            &currencies,
        )
        .unwrap_err();
        assert!(err.contains("Delisted"), "{err}");

        let perp_listed: Vec<PerpProduct> = serde_json::from_str(PERP).unwrap();
        let err = resolve_perp(
            &[MarketId {
                category: Category::Perp,
                symbol: "OLDUSDT".into(),
            }],
            &perp_listed,
        )
        .unwrap_err();
        assert!(err.contains("Delisted"), "{err}");
        let err = resolve_perp(
            &[MarketId {
                category: Category::Perp,
                symbol: "NOPEUSDT".into(),
            }],
            &perp_listed,
        )
        .unwrap_err();
        assert!(err.contains("do not list"), "{err}");
    }

    #[test]
    fn definition_round_trips_json() {
        let perp_listed: Vec<PerpProduct> = serde_json::from_str(PERP).unwrap();
        let def = resolve_perp(
            &[MarketId {
                category: Category::Perp,
                symbol: "BTCUSDT".into(),
            }],
            &perp_listed,
        )
        .unwrap()
        .pop()
        .unwrap();
        let json = serde_json::to_string(&def).unwrap();
        let parsed: MarketDefinition = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, def);
    }
}
