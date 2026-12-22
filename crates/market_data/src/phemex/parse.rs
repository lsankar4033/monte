//! Wire parser for Phemex public WebSocket channels.
//!
//! Spot `orderbook.subscribe` / `trade.subscribe` messages carry `Ep`/`Ev`
//! scaled integers; linear `orderbook_p.subscribe` / `trade_p.subscribe`
//! messages carry `Rp`/`Rq` real-value strings. Both use nanosecond
//! timestamps and a per-symbol monotonic `sequence` with no contiguous
//! first/last range guarantee.

use crate::level_events::Level;
use crate::recorder_common::{parse_buy_sell_side, raw_field, raw_str};
use crate::sequenced_obu::{ObuUpdate, ParsedMessage, ParsedTrade};
use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::borrow::Cow;

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(default, borrow, deserialize_with = "raw_field")]
    error: Option<&'a RawValue>,
    #[serde(default)]
    #[allow(dead_code)]
    id: Option<u64>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    result: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    book: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    orderbook_p: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    trades: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    trades_p: Option<&'a RawValue>,
    #[serde(default)]
    sequence: Option<i64>,
    #[serde(default)]
    symbol: Option<String>,
    #[serde(default)]
    timestamp: Option<i64>,
    #[serde(default)]
    mts: Option<i64>,
    #[serde(default)]
    dts: Option<i64>,
    #[serde(default, borrow, deserialize_with = "raw_field")]
    r#type: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct SpotBook {
    #[serde(default)]
    bids: Vec<[i64; 2]>,
    #[serde(default)]
    asks: Vec<[i64; 2]>,
}

#[derive(Deserialize)]
struct RealBook<'a> {
    #[serde(default, borrow)]
    bids: Vec<[Cow<'a, str>; 2]>,
    #[serde(default, borrow)]
    asks: Vec<[Cow<'a, str>; 2]>,
}

#[derive(Deserialize)]
struct SpotTradeRow<'a> {
    timestamp_ns: i64,
    side: Cow<'a, str>,
    price_ep: i64,
    qty_ev: i64,
}

#[derive(Deserialize)]
struct RealTradeRow<'a> {
    timestamp_ns: i64,
    side: Cow<'a, str>,
    #[serde(borrow)]
    price_rp: Cow<'a, str>,
    #[serde(borrow)]
    size_rq: Cow<'a, str>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PhemexScales {
    pub(crate) price_scale: u32,
    pub(crate) value_scale: u32,
}

impl PhemexScales {
    fn price(&self, raw: i64) -> f64 {
        raw as f64 / 10f64.powi(self.price_scale.min(18) as i32)
    }

    fn size(&self, raw: i64) -> f64 {
        raw as f64 / 10f64.powi(self.value_scale.min(18) as i32)
    }
}

/// Parse one Phemex frame. The parser is configured per category because the
/// wire units differ: spot needs the resolved market's scales, while perp
/// messages already carry real-value strings.
#[cfg(test)]
pub(crate) fn parse_message(text: &str) -> Result<ParsedMessage> {
    parse_message_with(text, |_| None)
}

#[cfg(test)]
pub(crate) fn parse_message_with_scales(
    text: &str,
    scales: Option<&PhemexScales>,
) -> Result<ParsedMessage> {
    parse_message_with(text, |_| scales.cloned())
}

/// Single-pass parse. `scales_for` is consulted only for spot payloads, once
/// the symbol is known.
pub(crate) fn parse_message_with(
    text: &str,
    scales_for: impl Fn(&str) -> Option<PhemexScales>,
) -> Result<ParsedMessage> {
    let env: Envelope<'_> = serde_json::from_str(text).context("invalid Phemex websocket JSON")?;

    if let Some(error) = env.error.filter(|e| e.get().trim() != "null") {
        return Ok(ParsedMessage::Error(error.get().to_string()));
    }
    if let Some(result) = env.result {
        let kind = raw_str(result);
        if kind.as_deref() == Some("pong") || result.get().contains("status") {
            return Ok(ParsedMessage::Control);
        }
    }
    if env.book.is_none()
        && env.orderbook_p.is_none()
        && env.trades.is_none()
        && env.trades_p.is_none()
    {
        // Subscribe acknowledgements and heartbeat replies.
        return Ok(ParsedMessage::Control);
    }

    let kind = env.r#type.and_then(raw_str);
    let full = match kind.as_deref() {
        Some("snapshot") => true,
        Some("incremental") => false,
        other => bail!("unsupported Phemex message type {other:?}"),
    };
    let sequence = env
        .sequence
        .ok_or_else(|| anyhow!("Phemex market message missing sequence"))?;
    let symbol = env
        .symbol
        .ok_or_else(|| anyhow!("Phemex market message missing symbol"))?;
    let event_timestamp_ns = match (env.dts, env.mts) {
        (Some(dts), Some(mts)) if dts >= mts => Some(dts),
        (Some(dts), None) => Some(dts),
        _ => None,
    };

    if let Some(book) = env.book {
        let timestamp_ns = env
            .timestamp
            .ok_or_else(|| anyhow!("Phemex spot book for {symbol} missing timestamp"))?;
        let book: SpotBook =
            serde_json::from_str(book.get()).context("invalid Phemex spot orderbook payload")?;
        let scales = scales_for(&symbol).ok_or_else(|| {
            anyhow!("Phemex spot {symbol} book requires its resolved price/value scales")
        })?;
        let bids = book
            .bids
            .into_iter()
            .map(|[price, qty]| Level {
                price: scales.price(price),
                size: scales.size(qty),
            })
            .collect();
        let asks = book
            .asks
            .into_iter()
            .map(|[price, qty]| Level {
                price: scales.price(price),
                size: scales.size(qty),
            })
            .collect();
        return Ok(ParsedMessage::Obu(ObuUpdate {
            pair: symbol,
            depth: 30,
            incremental: true,
            full,
            first_seq: sequence,
            last_seq: sequence,
            timestamp_ns,
            event_timestamp_ns,
            auxiliary_timestamp_ns: None,
            bids,
            asks,
        }));
    }
    if let Some(book) = env.orderbook_p {
        let timestamp_ns = env
            .timestamp
            .or(env.mts)
            .ok_or_else(|| anyhow!("Phemex perp book for {symbol} missing timestamp"))?;
        let book: RealBook<'_> =
            serde_json::from_str(book.get()).context("invalid Phemex perp orderbook_p payload")?;
        let bids = real_levels(book.bids, &symbol)?;
        let asks = real_levels(book.asks, &symbol)?;
        return Ok(ParsedMessage::Obu(ObuUpdate {
            pair: symbol,
            depth: 30,
            incremental: true,
            full,
            first_seq: sequence,
            last_seq: sequence,
            timestamp_ns,
            event_timestamp_ns,
            auxiliary_timestamp_ns: env.mts,
            bids,
            asks,
        }));
    }
    if let Some(trades) = env.trades {
        let trades: Vec<SpotTradeRow<'_>> =
            serde_json::from_str(trades.get()).context("invalid Phemex spot trades payload")?;
        // The subscribe snapshot is 200 historical prints. They are not new
        // live trades and must not be archived as such.
        if full {
            return Ok(ParsedMessage::Control);
        }
        let scales = scales_for(&symbol).ok_or_else(|| {
            anyhow!("Phemex spot {symbol} trade requires its resolved price/value scales")
        })?;
        let parsed = trades
            .into_iter()
            .map(|row| {
                Ok(ParsedTrade {
                    pair: symbol.clone(),
                    side: parse_buy_sell_side("Phemex", &row.side)?,
                    price: scales.price(row.price_ep),
                    size: scales.size(row.qty_ev),
                    trade_id: trade_id(row.timestamp_ns, &row.side, row.price_ep, row.qty_ev),
                    source_sequence: Some(sequence),
                    timestamp_ns: row.timestamp_ns,
                    event_timestamp_ns,
                    auxiliary_timestamp_ns: None,
                    extra: (),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        return Ok(ParsedMessage::Trades(parsed));
    }
    if let Some(trades) = env.trades_p {
        let trades: Vec<RealTradeRow<'_>> =
            serde_json::from_str(trades.get()).context("invalid Phemex perp trades_p payload")?;
        if full {
            return Ok(ParsedMessage::Control);
        }
        let parsed = trades
            .into_iter()
            .map(|row| {
                let price = parse_real(&row.price_rp, "Phemex perp trade price")?;
                let size = parse_real(&row.size_rq, "Phemex perp trade size")?;
                Ok(ParsedTrade {
                    pair: symbol.clone(),
                    side: parse_buy_sell_side("Phemex", &row.side)?,
                    price,
                    size,
                    trade_id: trade_id(row.timestamp_ns, &row.side, &row.price_rp, &row.size_rq),
                    source_sequence: Some(sequence),
                    timestamp_ns: row.timestamp_ns,
                    event_timestamp_ns,
                    auxiliary_timestamp_ns: env.mts,
                    extra: (),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        return Ok(ParsedMessage::Trades(parsed));
    }

    Ok(ParsedMessage::Control)
}

fn real_levels(rows: Vec<[Cow<'_, str>; 2]>, symbol: &str) -> Result<Vec<Level>> {
    rows.into_iter()
        .map(|[price, size]| {
            Ok(Level {
                price: parse_real(&price, &format!("Phemex {symbol} level price"))?,
                size: parse_real(&size, &format!("Phemex {symbol} level size"))?,
            })
        })
        .collect()
}

fn parse_real(raw: &str, label: &str) -> Result<f64> {
    let value: f64 = raw
        .trim()
        .parse()
        .with_context(|| format!("invalid {label} {raw:?}"))?;
    if !value.is_finite() || value < 0.0 {
        bail!("invalid {label} {raw:?}");
    }
    Ok(value)
}

/// Phemex's public trade rows carry no trade ID. Build a stable identifier
/// from the row's own timestamp, side, price and size so replay and live
/// dedupe agree; multiple identical rows share it, matching the venue's
/// ambiguous public prints.
fn trade_id(
    timestamp_ns: i64,
    side: &str,
    price: impl std::fmt::Display,
    size: impl std::fmt::Display,
) -> String {
    format!("{timestamp_ns}:{side}:{price}:{size}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::Side;

    const SCALES: PhemexScales = PhemexScales {
        price_scale: 8,
        value_scale: 8,
    };

    #[test]
    fn parses_control_ack_pong_and_errors() {
        assert_eq!(
            parse_message(r#"{"error":null,"id":1,"result":{"status":"success"}}"#).unwrap(),
            ParsedMessage::Control
        );
        assert_eq!(
            parse_message(r#"{"error":null,"id":2,"result":"pong"}"#).unwrap(),
            ParsedMessage::Control
        );
        let ParsedMessage::Error(err) =
            parse_message(r#"{"error":{"code":6001,"message":"bad symbol"},"id":3}"#).unwrap()
        else {
            panic!("expected error");
        };
        assert!(err.contains("bad symbol"), "{err}");
    }

    #[test]
    fn parses_spot_scaled_book_and_drops_trade_snapshot() {
        let snap = r#"{"book":{"asks":[[4655013000000,5551900]],"bids":[[4654939000000,5779200]]},
            "depth":30,"sequence":41233695629,"symbol":"sBTCUSDT",
            "timestamp":1797972469767344782,"type":"snapshot"}"#;
        let ParsedMessage::Obu(obu) = parse_message_with_scales(snap, Some(&SCALES)).unwrap()
        else {
            panic!("expected obu");
        };
        assert!(obu.full);
        assert!(obu.incremental);
        assert_eq!(obu.pair, "sBTCUSDT");
        assert_eq!(obu.first_seq, 41233695629);
        assert_eq!(obu.last_seq, 41233695629);
        assert_eq!(obu.timestamp_ns, 1797972469767344782);
        assert_eq!(obu.event_timestamp_ns, None);
        assert_eq!(
            obu.bids,
            vec![Level {
                price: 46549.39,
                size: 0.057792
            }]
        );
        assert_eq!(
            obu.asks,
            vec![Level {
                price: 46550.13,
                size: 0.055519
            }]
        );

        let trades = r#"{"sequence":41233289459,"symbol":"sBTCUSDT",
            "trades":[[1797972468805310801,"Sell",4655386000000,6076300]],
            "type":"snapshot"}"#;
        assert_eq!(
            parse_message_with_scales(trades, Some(&SCALES)).unwrap(),
            ParsedMessage::Control
        );

        let live = r#"{"sequence":41233695984,"symbol":"sBTCUSDT",
            "trades":[[1797972472676199057,"Sell",4655532000000,4705900]],
            "type":"incremental"}"#;
        let ParsedMessage::Trades(rows) = parse_message_with_scales(live, Some(&SCALES)).unwrap()
        else {
            panic!("expected trades");
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].side, Side::Sell);
        assert_eq!(rows[0].price, 46555.32);
        assert_eq!(rows[0].size, 0.047059);
        assert_eq!(rows[0].timestamp_ns, 1797972472676199057);
        assert_eq!(rows[0].source_sequence, Some(41233695984));
        assert_eq!(
            rows[0].trade_id,
            "1797972472676199057:Sell:4655532000000:4705900"
        );
    }

    #[test]
    fn parses_real_value_perp_book_and_trades() {
        let snap = r#"{"depth":30,"dts":1797972469835600826,
            "mts":1797972469829088383,"orderbook_p":{"asks":[["46538.4","0.345"]],
            "bids":[["46538.2","0.154"]]},"sequence":74385183657,
            "symbol":"BTCUSDT","timestamp":1797972469826220597,"type":"snapshot"}"#;
        let ParsedMessage::Obu(obu) = parse_message(snap).unwrap() else {
            panic!("expected obu");
        };
        assert!(obu.full);
        assert_eq!(obu.timestamp_ns, 1797972469826220597);
        assert_eq!(obu.event_timestamp_ns, Some(1797972469835600826));
        assert_eq!(
            obu.bids,
            vec![Level {
                price: 46538.2,
                size: 0.154
            }]
        );
        assert_eq!(
            obu.asks,
            vec![Level {
                price: 46538.4,
                size: 0.345
            }]
        );

        let trades = r#"{"dts":1797972472251341083,"mts":1797972472250204200,
            "sequence":74385186375,"symbol":"BTCUSDT",
            "trades_p":[[1797972472232793378,"Buy","46543.6","0.125"]],
            "type":"incremental"}"#;
        let ParsedMessage::Trades(rows) = parse_message(trades).unwrap() else {
            panic!("expected trades");
        };
        assert_eq!(rows[0].side, Side::Buy);
        assert_eq!(rows[0].price, 46543.6);
        assert_eq!(rows[0].size, 0.125);
        assert_eq!(rows[0].timestamp_ns, 1797972472232793378);
        assert_eq!(rows[0].event_timestamp_ns, Some(1797972472251341083));
        assert_eq!(rows[0].trade_id, "1797972472232793378:Buy:46543.6:0.125");
    }
}
