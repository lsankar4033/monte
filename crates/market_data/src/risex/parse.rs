//! Normalization of RISEx wire frames into archive/live event inputs.

use super::wire::{self, ParsedFrame, WsBookFrame, WsBookLevel, WsTradeFrame};
use crate::recorder_common::parse_decimal_f64;
use anyhow::{Context, Result, bail, ensure};
use monte_core::Side;
use serde::Deserialize;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BookLevel {
    pub price: f64,
    pub size: f64,
    pub order_count: u32,
    /// Exact `price * 1e18` from the wire string, for the full-book checksum.
    pub price_scaled: u128,
    /// Exact `size * 1e18` from the wire string, for the full-book checksum.
    pub size_scaled: u128,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BookSnapshot {
    pub market_id: u64,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub level_count: Option<u32>,
    pub block_number: u64,
    pub log_index: u64,
    pub worker_timestamp_ns: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BookUpdate {
    pub market_id: u64,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
    pub checksum: u32,
    pub block_number: u64,
    pub log_index: u64,
    pub worker_timestamp_ns: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TradeUpdate {
    pub market_id: u64,
    pub trade_id: String,
    pub maker_order_id: String,
    pub taker_order_id: String,
    pub maker: String,
    pub taker: String,
    pub maker_side: Side,
    pub price: f64,
    pub size: f64,
    pub fee_maker: f64,
    pub fee_taker: f64,
    pub fee_liquidation: f64,
    pub tx_hash: Option<String>,
    pub block_number: u64,
    pub log_index: u64,
    pub worker_timestamp_ns: Option<i64>,
}

impl TradeUpdate {
    /// The aggressor is the taker, opposite the resting maker.
    pub fn aggressor_side(&self) -> Side {
        match self.maker_side {
            Side::Buy => Side::Sell,
            Side::Sell => Side::Buy,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Control {
    Pong,
    Other,
}

#[derive(Clone, Debug)]
pub struct Ack {
    pub status: String,
    pub channel: Option<String>,
    pub message: Option<String>,
    pub market_ids: Option<Vec<u64>>,
}

#[derive(Clone, Debug)]
pub enum ParsedMessage {
    Control(Control),
    Ack(Ack),
    BookSnapshot(BookSnapshot),
    BookUpdate(BookUpdate),
    Trade(TradeUpdate),
}

pub fn parse_worker_timestamp_ns(raw: &str) -> Result<i64> {
    let value: i64 = raw
        .trim()
        .parse()
        .with_context(|| format!("invalid RISEx worker_timestamp {raw:?}"))?;
    ensure!(
        value > 0,
        "RISEx worker_timestamp must be positive, got {value}"
    );
    Ok(value)
}

fn levels(raw: &[WsBookLevel<'_>], field: &str) -> Result<Vec<BookLevel>> {
    let mut levels = Vec::with_capacity(raw.len());
    for level in raw {
        let price = parse_decimal_f64("RISEx", level.price.as_ref(), field)?;
        let size = parse_decimal_f64("RISEx", level.quantity.as_ref(), field)?;
        ensure!(
            price.is_finite() && price > 0.0,
            "RISEx {field} price must be positive, got {price}"
        );
        ensure!(
            size.is_finite() && size >= 0.0,
            "RISEx {field} size must be non-negative, got {size}"
        );
        levels.push(BookLevel {
            price,
            size,
            order_count: level.order_count,
            price_scaled: super::book::parse_scaled_1e18(level.price.as_ref())?,
            size_scaled: super::book::parse_scaled_1e18(level.quantity.as_ref())?,
        });
    }
    Ok(levels)
}

fn parse_book(
    frame: WsBookFrame<'_>,
) -> Result<(
    u64,
    Vec<BookLevel>,
    Vec<BookLevel>,
    Option<u32>,
    u64,
    u64,
    Option<i64>,
)> {
    ensure!(
        frame.market_id == frame.data.market_id,
        "RISEx outer market_id {} != data.market_id {}",
        frame.market_id,
        frame.data.market_id
    );
    let bids = levels(&frame.data.bids, "bid")?;
    let asks = levels(&frame.data.asks, "ask")?;
    let worker_timestamp_ns = frame
        .worker_timestamp
        .as_deref()
        .map(parse_worker_timestamp_ns)
        .transpose()?;
    Ok((
        frame.market_id,
        bids,
        asks,
        frame.level_count,
        frame.block_number,
        frame.log_index,
        worker_timestamp_ns,
    ))
}

pub fn parse_message(text: &str, _received_ns: i64) -> Result<ParsedMessage> {
    match wire::route_frame(text)? {
        ParsedFrame::Control => Ok(ParsedMessage::Control(Control::Other)),
        ParsedFrame::Ack(ack) => Ok(ParsedMessage::Ack(Ack {
            status: ack.status.as_deref().unwrap_or("").to_owned(),
            channel: ack.channel.map(|s| s.0.into_owned()),
            message: ack.message.map(|s| s.0.into_owned()),
            market_ids: ack.data.market_ids,
        })),
        ParsedFrame::BookSnapshot(frame) => {
            let (market_id, bids, asks, level_count, block_number, log_index, worker_timestamp_ns) =
                parse_book(frame)?;
            if let Some(expected) = level_count {
                ensure!(
                    expected as usize == bids.len() + asks.len(),
                    "RISEx snapshot level_count {expected} != {} bids + {} asks",
                    bids.len(),
                    asks.len()
                );
            }
            Ok(ParsedMessage::BookSnapshot(BookSnapshot {
                market_id,
                bids,
                asks,
                level_count,
                block_number,
                log_index,
                worker_timestamp_ns,
            }))
        }
        ParsedFrame::BookUpdate(frame) => {
            // Re-parse only the update-specific checksum; `parse_book` handles
            // the shared fields.
            let checksum = serde_json::from_str::<UpdateChecksum<'_>>(text)?.checksum;
            let (market_id, bids, asks, _, block_number, log_index, worker_timestamp_ns) =
                parse_book(frame)?;
            Ok(ParsedMessage::BookUpdate(BookUpdate {
                market_id,
                bids,
                asks,
                checksum,
                block_number,
                log_index,
                worker_timestamp_ns,
            }))
        }
        ParsedFrame::Trade(frame) => Ok(ParsedMessage::Trade(parse_trade(frame)?)),
    }
}

#[derive(Deserialize)]
struct UpdateChecksum<'a> {
    #[allow(dead_code)]
    #[serde(borrow)]
    channel: Option<crate::recorder_common::WsStr<'a>>,
    checksum: u32,
}

fn parse_trade(frame: WsTradeFrame<'_>) -> Result<TradeUpdate> {
    let maker_side = match frame.data.maker_side {
        0 => Side::Buy,
        1 => Side::Sell,
        other => bail!("RISEx trade maker_side {other} is neither 0 nor 1"),
    };
    let price = parse_decimal_f64("RISEx", frame.data.price.as_ref(), "trade price")?;
    let size = parse_decimal_f64("RISEx", frame.data.size.as_ref(), "trade size")?;
    ensure!(
        price.is_finite() && price > 0.0,
        "RISEx trade price must be positive, got {price}"
    );
    ensure!(
        size.is_finite() && size > 0.0,
        "RISEx trade size must be positive, got {size}"
    );
    let fee = |raw: &crate::recorder_common::WsStr<'_>, field: &str| {
        parse_decimal_f64("RISEx", raw.as_ref(), field)
    };
    Ok(TradeUpdate {
        market_id: frame.market_id,
        trade_id: frame.data.id.0.into_owned(),
        maker_order_id: frame.data.maker_order_id.0.into_owned(),
        taker_order_id: frame.data.taker_order_id.0.into_owned(),
        maker: frame.data.maker.0.into_owned(),
        taker: frame.data.taker.0.into_owned(),
        maker_side,
        price,
        size,
        fee_maker: fee(&frame.data.fee_maker, "fee_maker")?,
        fee_taker: fee(&frame.data.fee_taker, "fee_taker")?,
        fee_liquidation: fee(&frame.data.fee_liquidation, "fee_liquidation")?,
        tx_hash: frame.tx_hash.map(|value| value.0.into_owned()),
        block_number: frame.block_number,
        log_index: frame.log_index,
        worker_timestamp_ns: frame
            .worker_timestamp
            .as_deref()
            .map(parse_worker_timestamp_ns)
            .transpose()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::risex::wire::route_frame;

    #[test]
    fn parses_snapshot_update_and_trade() {
        let snapshot = r#"{"method":"snapshot","channel":"orderbook","type":"snapshot","market_id":"1","data":{"market_id":1,"bids":[{"price":"63218.5","quantity":"1.317053","order_count":1}],"asks":[{"price":"63220","quantity":"0.5","order_count":2}]},"level_count":2,"block_number":19328296,"log_index":0,"worker_timestamp":"1786934053513837410"}"#;
        match parse_message(snapshot, 1).unwrap() {
            ParsedMessage::BookSnapshot(book) => {
                assert_eq!(book.market_id, 1);
                assert_eq!(book.bids[0].price, 63218.5);
                assert_eq!(book.asks[0].order_count, 2);
                assert_eq!(book.worker_timestamp_ns, Some(1_786_934_053_513_837_410));
            }
            other => panic!("expected snapshot, got {other:?}"),
        }

        let update = r#"{"channel":"orderbook","type":"update","market_id":"1","data":{"market_id":1,"bids":[{"price":"62913.8","quantity":"6.006075","order_count":1}],"asks":[{"price":"63257.6","quantity":"0","order_count":0}]},"checksum":3608920187,"block_number":19328296,"log_index":614,"worker_timestamp":"1786934053513837410"}"#;
        match parse_message(update, 2).unwrap() {
            ParsedMessage::BookUpdate(book) => {
                assert_eq!(book.checksum, 3_608_920_187);
                assert_eq!(book.bids.len(), 1);
                assert_eq!(book.asks[0].size, 0.0);
            }
            other => panic!("expected update, got {other:?}"),
        }

        let trade = r#"{"channel":"trades","type":"update","market_id":"18","data":{"id":"m-t","maker_order_id":"m","taker_order_id":"t","maker":"0xaa","taker":"0xbb","maker_side":1,"price":"65.6998","size":"0.2","fee_maker":"-0.001","fee_taker":"0.002","fee_liquidation":"0"},"tx_hash":"0xdead","block_number":19328384,"log_index":156,"worker_timestamp":"1786934140123456789"}"#;
        match parse_message(trade, 3).unwrap() {
            ParsedMessage::Trade(trade) => {
                assert_eq!(trade.maker_side, Side::Sell);
                assert_eq!(trade.aggressor_side(), Side::Buy);
                assert_eq!(trade.fee_maker, -0.001);
                assert_eq!(trade.tx_hash.as_deref(), Some("0xdead"));
            }
            other => panic!("expected trade, got {other:?}"),
        }
    }

    #[test]
    fn rejects_mismatched_level_count_and_bad_maker_side() {
        let snapshot = r#"{"method":"snapshot","channel":"orderbook","type":"snapshot","market_id":"1","data":{"market_id":1,"bids":[{"price":"1","quantity":"1","order_count":1}],"asks":[]},"level_count":2,"block_number":1,"log_index":0}"#;
        assert!(parse_message(snapshot, 0).is_err());
        let trade = r#"{"channel":"trades","type":"update","market_id":"1","data":{"id":"i","maker_order_id":"m","taker_order_id":"t","maker":"a","taker":"b","maker_side":2,"price":"1","size":"1","fee_maker":"0","fee_taker":"0","fee_liquidation":"0"},"block_number":1,"log_index":1}"#;
        assert!(parse_message(trade, 0).is_err());
        let mismatch = r#"{"method":"snapshot","channel":"orderbook","type":"snapshot","market_id":"2","data":{"market_id":1,"bids":[],"asks":[]},"block_number":1,"log_index":0}"#;
        assert!(parse_message(mismatch, 0).is_err());
    }

    #[test]
    fn route_frame_is_borrowed_and_control_safe() {
        let frame = r#"{"channel":"trades","type":"update","market_id":"18","data":{"id":"m-t","maker_order_id":"m","taker_order_id":"t","maker":"0xaa","taker":"0xbb","maker_side":0,"price":"1","size":"2","fee_maker":"0","fee_taker":"0","fee_liquidation":"0"},"block_number":1,"log_index":2}"#;
        if let ParsedFrame::Trade(frame) = route_frame(frame).unwrap() {
            assert_eq!(frame.data.maker_side, 0);
        } else {
            panic!("trade route");
        }
    }
}
