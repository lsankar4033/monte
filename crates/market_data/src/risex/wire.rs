//! Typed, allocation-lean RISEx websocket wire structs.
//!
//! Hot frames are deserialized in one pass with borrowed strings. The route
//! only reads the envelope's control fields; book and trade bodies are parsed
//! directly into their typed shape, never through a `serde_json::Value` DOM.

use crate::recorder_common::WsStr;
use anyhow::{Context, Result};
use serde::Deserialize;

impl std::fmt::Debug for WsStr<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_tuple("WsStr").field(&self.0).finish()
    }
}

fn u64_from_string_or_number<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw<'a> {
        Number(u64),
        String(&'a str),
    }
    match Raw::deserialize(deserializer)? {
        Raw::Number(value) => Ok(value),
        Raw::String(value) => value.parse::<u64>().map_err(serde::de::Error::custom),
    }
}

/// Envelope control fields used to route a frame without building its body.
#[derive(Debug, Deserialize)]
pub(crate) struct WsEnvelope<'a> {
    #[serde(default, borrow)]
    pub method: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    pub channel: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    pub r#type: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    pub status: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    #[allow(dead_code)]
    pub message: Option<WsStr<'a>>,
}

/// The subscribe ack's data. `market_ids` is absent on errors and on
/// all-market subscriptions.
#[derive(Debug, Deserialize)]
pub(crate) struct WsAck<'a> {
    #[serde(default, borrow)]
    pub channel: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    pub status: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    #[allow(dead_code)]
    pub message: Option<WsStr<'a>>,
    #[serde(default)]
    pub data: WsAckData,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct WsAckData {
    #[serde(default)]
    pub market_ids: Option<Vec<u64>>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsBookLevel<'a> {
    #[serde(borrow)]
    pub price: WsStr<'a>,
    #[serde(borrow)]
    pub quantity: WsStr<'a>,
    pub order_count: u32,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsBookData<'a> {
    #[serde(deserialize_with = "u64_from_string_or_number")]
    pub market_id: u64,
    #[serde(default, borrow)]
    pub bids: Vec<WsBookLevel<'a>>,
    #[serde(default, borrow)]
    pub asks: Vec<WsBookLevel<'a>>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsBookFrame<'a> {
    #[serde(deserialize_with = "u64_from_string_or_number")]
    pub market_id: u64,
    #[serde(borrow)]
    pub data: WsBookData<'a>,
    #[serde(default)]
    pub level_count: Option<u32>,
    #[serde(default)]
    pub block_number: u64,
    #[serde(default)]
    pub log_index: u64,
    #[serde(default, borrow)]
    pub worker_timestamp: Option<WsStr<'a>>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsTradeData<'a> {
    #[serde(borrow)]
    pub id: WsStr<'a>,
    #[serde(borrow)]
    pub maker_order_id: WsStr<'a>,
    #[serde(borrow)]
    pub taker_order_id: WsStr<'a>,
    #[serde(borrow)]
    pub maker: WsStr<'a>,
    #[serde(borrow)]
    pub taker: WsStr<'a>,
    pub maker_side: u8,
    #[serde(borrow)]
    pub price: WsStr<'a>,
    #[serde(borrow)]
    pub size: WsStr<'a>,
    #[serde(borrow)]
    pub fee_maker: WsStr<'a>,
    #[serde(borrow)]
    pub fee_taker: WsStr<'a>,
    #[serde(borrow)]
    pub fee_liquidation: WsStr<'a>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WsTradeFrame<'a> {
    #[serde(deserialize_with = "u64_from_string_or_number")]
    pub market_id: u64,
    #[serde(borrow)]
    pub data: WsTradeData<'a>,
    #[serde(default, borrow)]
    pub tx_hash: Option<WsStr<'a>>,
    #[serde(default)]
    pub block_number: u64,
    #[serde(default)]
    pub log_index: u64,
    #[serde(default, borrow)]
    pub worker_timestamp: Option<WsStr<'a>>,
}

/// A frame routed to its typed body, still borrowing the input text.
#[derive(Debug)]
pub(crate) enum ParsedFrame<'a> {
    Control,
    Ack(WsAck<'a>),
    BookSnapshot(WsBookFrame<'a>),
    BookUpdate(WsBookFrame<'a>),
    Trade(WsTradeFrame<'a>),
}

pub(crate) fn route_frame(text: &str) -> Result<ParsedFrame<'_>> {
    let envelope: WsEnvelope<'_> =
        serde_json::from_str(text).with_context(|| format!("bad RISEx frame: {text}"))?;
    if envelope.status.is_some() {
        let ack: WsAck<'_> = serde_json::from_str(text)
            .with_context(|| format!("bad RISEx subscribe ack: {text}"))?;
        return Ok(ParsedFrame::Ack(ack));
    }
    let method = envelope.method.as_deref().map(|s| s.as_ref()).unwrap_or("");
    let channel = envelope
        .channel
        .as_deref()
        .map(|s| s.as_ref())
        .unwrap_or("");
    let kind = envelope.r#type.as_deref().map(|s| s.as_ref()).unwrap_or("");
    match (method, channel, kind) {
        (_, "orderbook", "snapshot") => Ok(ParsedFrame::BookSnapshot(
            serde_json::from_str(text).context("bad RISEx orderbook snapshot")?,
        )),
        (_, "orderbook", "update") => Ok(ParsedFrame::BookUpdate(
            serde_json::from_str(text).context("bad RISEx orderbook update")?,
        )),
        (_, "trades", "update") => Ok(ParsedFrame::Trade(
            serde_json::from_str(text).context("bad RISEx trade update")?,
        )),
        // Pong, subscription replies without status, and future control
        // traffic do not carry market data.
        _ => Ok(ParsedFrame::Control),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_snapshot_update_trade_and_control() {
        let snapshot = r#"{"method":"snapshot","channel":"orderbook","type":"snapshot","market_id":"1","data":{"market_id":1,"bids":[{"price":"1.5","quantity":"2","order_count":3}],"asks":[]},"level_count":1,"block_number":9,"log_index":0,"worker_timestamp":"123"}"#;
        match route_frame(snapshot).unwrap() {
            ParsedFrame::BookSnapshot(frame) => {
                assert_eq!(frame.market_id, 1);
                assert_eq!(frame.data.market_id, 1);
                assert_eq!(&*frame.data.bids[0].price, "1.5");
                assert_eq!(frame.data.bids[0].order_count, 3);
                assert_eq!(frame.level_count, Some(1));
            }
            other => panic!("expected snapshot, got {other:?}"),
        }

        let update = r#"{"channel":"orderbook","type":"update","market_id":"1","data":{"market_id":1,"bids":[],"asks":[]},"checksum":7,"block_number":10,"log_index":1,"worker_timestamp":"124"}"#;
        assert!(matches!(
            route_frame(update).unwrap(),
            ParsedFrame::BookUpdate(_)
        ));

        let trade = r#"{"channel":"trades","type":"update","market_id":"18","data":{"id":"m-t","maker_order_id":"m","taker_order_id":"t","maker":"0xaa","taker":"0xbb","maker_side":1,"price":"65.1","size":"0.2","fee_maker":"-0.1","fee_taker":"0.2","fee_liquidation":"0"},"tx_hash":"0xdead","block_number":11,"log_index":2,"worker_timestamp":"125"}"#;
        match route_frame(trade).unwrap() {
            ParsedFrame::Trade(frame) => {
                assert_eq!(frame.market_id, 18);
                assert_eq!(frame.data.maker_side, 1);
                assert_eq!(&*frame.data.id, "m-t");
            }
            other => panic!("expected trade, got {other:?}"),
        }

        let ack = r#"{"type":"subscribed","method":"subscribe","status":"success","channel":"orderbook","data":{"market_ids":[1,44]}}"#;
        match route_frame(ack).unwrap() {
            ParsedFrame::Ack(ack) => {
                assert_eq!(ack.status.as_deref().map(AsRef::as_ref), Some("success"));
                assert_eq!(ack.data.market_ids, Some(vec![1, 44]));
            }
            other => panic!("expected ack, got {other:?}"),
        }
        assert!(matches!(
            route_frame(r#"{"method":"pong"}"#).unwrap(),
            ParsedFrame::Control
        ));
        assert!(route_frame("not json").is_err());
    }

    #[test]
    fn accepts_market_id_as_number_or_string() {
        let both = [
            r#"{"channel":"orderbook","type":"snapshot","market_id":"1","data":{"market_id":1,"bids":[],"asks":[]}}"#,
            r#"{"channel":"orderbook","type":"snapshot","market_id":1,"data":{"market_id":"1","bids":[],"asks":[]}}"#,
        ];
        for text in both {
            assert!(matches!(
                route_frame(text).unwrap(),
                ParsedFrame::BookSnapshot(_)
            ));
        }
        ensure_not_reachable_market_id();
    }

    fn ensure_not_reachable_market_id() {
        let err = serde_json::from_str::<WsBookFrame<'_>>(
            r#"{"market_id":"x","data":{"market_id":1,"bids":[],"asks":[]}}"#,
        );
        assert!(err.is_err());
        let err = serde_json::from_str::<WsBookFrame<'_>>(
            r#"{"market_id":1,"data":{"market_id":"x","bids":[],"asks":[]}}"#,
        );
        assert!(err.is_err());
    }
}
