//! Borrowed, single-pass BULK websocket wire types.
//!
//! BULK sends numeric prices/sizes (not strings), so book levels decode
//! straight into `f64`s. Text fields borrow from the frame; only the fields
//! the archive keeps become owned, inside the writer thread.

use crate::recorder_common::WsStr;
use serde::Deserialize;
use serde_json::value::RawValue;

#[derive(Deserialize)]
pub(super) struct WsEnvelope<'a> {
    #[serde(rename = "type", borrow)]
    pub(super) kind: WsStr<'a>,
    /// Decoded once the type says what it holds.
    #[serde(default, borrow)]
    pub(super) data: Option<&'a RawValue>,
}

impl WsEnvelope<'_> {
    /// The data's text, `null` when absent.
    pub(super) fn data(&self) -> &str {
        self.data.map_or("null", RawValue::get)
    }
}

#[derive(Deserialize)]
pub(super) struct WsBookMessage<'a> {
    #[serde(borrow)]
    pub(super) book: WsBook<'a>,
}

#[derive(Deserialize)]
pub(super) struct WsBook<'a> {
    #[serde(rename = "updateType", default, borrow)]
    pub(super) _update_type: Option<WsStr<'a>>,
    #[serde(borrow)]
    pub(super) symbol: WsStr<'a>,
    pub(super) levels: [Vec<WsLevel>; 2],
    /// Unix nanoseconds.
    pub(super) timestamp: i64,
}

#[derive(Clone, Copy, Debug, Deserialize)]
pub(super) struct WsLevel {
    pub(super) px: f64,
    pub(super) sz: f64,
    /// Real order count on `l2Snapshot`; always 0 on `l2Delta`. Kept on
    /// the wire type for fidelity/debugging; replay archives price and
    /// size only, like the shared level archive.
    #[serde(default)]
    #[allow(dead_code)]
    pub(super) n: i64,
}

#[derive(Deserialize)]
pub(super) struct WsTradesMessage<'a> {
    #[serde(borrow)]
    pub(super) trades: Vec<WsTrade<'a>>,
}

#[derive(Deserialize)]
pub(super) struct WsTrade<'a> {
    #[serde(rename = "s", borrow)]
    pub(super) symbol: WsStr<'a>,
    pub(super) px: f64,
    pub(super) sz: f64,
    /// Unix milliseconds.
    pub(super) time: i64,
    /// `true` means the taker bought: the aggressor side.
    pub(super) side: bool,
    #[serde(default, borrow)]
    pub(super) maker: Option<WsStr<'a>>,
    #[serde(default, borrow)]
    pub(super) taker: Option<WsStr<'a>>,
    #[serde(default)]
    pub(super) maker_fee: Option<f64>,
    #[serde(default)]
    pub(super) taker_fee: Option<f64>,
    #[serde(default)]
    pub(super) reason_code: Option<i64>,
    #[serde(default, borrow)]
    pub(super) reason: Option<WsStr<'a>>,
}

/// A subscription response: the topics the venue accepted. Unknown symbols
/// are acknowledged too and then never publish, so this is registration
/// only.
#[derive(Deserialize)]
pub(super) struct WsSubscriptionResponse<'a> {
    #[serde(default, borrow)]
    #[allow(dead_code)]
    pub(super) topics: Vec<WsStr<'a>>,
}
