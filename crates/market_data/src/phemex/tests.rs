use super::*;
use crate::recorder_common::{AvroCodecChoice, now_timestamp_ns};
use crate::replay::HistoricalMarketDataReader;
use crate::sequenced_obu::{CategoryApp, MarketConfig, ObuConfig};
use apache_avro::{Reader, Schema, types::Value};
use futures_util::{SinkExt, StreamExt, future::try_join_all};
use monte_core::{InstrumentId, Side};
use monte_engine::{MarketDataUpdate, MarketDataUpdatePayload, PublicTradeUpdate, SnapshotUpdate};
use monte_venues::phemex::{Category, MarketDefinition};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

fn temp_dir(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "monte-phemex-test-{name}-{}-{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn find_avro_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(entries) = fs::read_dir(&cur) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("avro") {
                out.push(path);
            }
        }
    }
    out.sort();
    out
}

fn test_market(category: Category, pair: &str, instrument_symbol: &str) -> MarketConfig {
    let instrument = format!("PHEMEX.{instrument_symbol}");
    let (base, quote, price_scale, value_scale) = match category {
        Category::Spot => ("BTC", "USDT", Some(8), Some(8)),
        Category::Perp => ("BTC", "USDT", None, None),
    };
    let def = MarketDefinition {
        schema_version: 1,
        instrument: instrument.clone(),
        category,
        symbol: pair.to_string(),
        base: base.to_string(),
        quote: quote.to_string(),
        tick_size: if category == Category::Spot {
            "0.01".to_string()
        } else {
            "0.1".to_string()
        },
        qty_step: if category == Category::Spot {
            "0.000001".to_string()
        } else {
            "0.001".to_string()
        },
        price_scale,
        value_scale,
        min_notional: Some("1".to_string()),
    };
    MarketConfig {
        category: category.as_str(),
        pair: pair.to_string(),
        instrument_symbol: instrument_symbol.to_string(),
        instrument,
        definition_json: serde_json::to_string(&def).unwrap(),
    }
}

fn test_schema() -> &'static Schema {
    Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/phemex_market_event.avsc")).unwrap(),
    ))
}

fn test_config(
    data_dir: PathBuf,
    spot_url: String,
    perp_url: String,
    category: Option<&'static str>,
    markets: Vec<MarketConfig>,
) -> ObuConfig {
    install_spot_scales(&markets);
    ObuConfig {
        data_dir,
        spot_ws_url: spot_url.clone(),
        perp_ws_url: perp_url,
        obu_depth: "30".to_string(),
        fast_obu_depth: None,
        run_seconds: Some(Duration::from_millis(300)),
        segment_duration: Some(Duration::from_secs(900)),
        initial_lookback: Duration::from_secs(60),
        avro_codec: AvroCodecChoice::Zstandard { level: 3 },
        category,
        markets,
    }
}

#[tokio::test]
async fn records_spot_and_perp_and_replays_base_units() {
    let root = temp_dir("spot-and-perp");
    let data_dir = root.join("phemex");
    let now_ns = now_timestamp_ns().unwrap();
    let spot_market = test_market(Category::Spot, "sBTCUSDT", "BTCUSDT");
    let perp_market = test_market(Category::Perp, "BTCUSDT", "BTCUSDTP");

    let spot_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let spot_url = format!("ws://{}", spot_listener.local_addr().unwrap());
    let spot_server = tokio::spawn(async move {
        let (stream, _) = spot_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        // book + trade subscriptions
        let _ = ws.next().await.unwrap().unwrap();
        let _ = ws.next().await.unwrap().unwrap();
        ws.send(Message::Text(
            String::from_utf8(br#"{"error":null,"id":1,"result":{"status":"success"}}"#.to_vec())
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();

        let snap = json!({
            "book": {"asks": [[5000100000000_i64, 150000000_i64]],
                     "bids": [[5000000000000_i64, 200000000_i64]]},
            "depth": 30,
            "sequence": 100_i64,
            "symbol": "sBTCUSDT",
            "timestamp": now_ns + 1_000_000,
            "type": "snapshot"
        });
        ws.send(Message::Text(snap.to_string().into()))
            .await
            .unwrap();

        // Historical trade snapshot: must not be archived.
        let trade_snap = json!({
            "sequence": 90_i64,
            "symbol": "sBTCUSDT",
            "trades": [[now_ns - 10_000_000_000_i64, "Buy", 4999900000000_i64, 1_i64]],
            "type": "snapshot"
        });
        ws.send(Message::Text(trade_snap.to_string().into()))
            .await
            .unwrap();

        let delta = json!({
            "book": {"asks": [], "bids": [[5000050000000_i64, 50000000_i64]]},
            "depth": 30,
            "sequence": 250_i64,
            "symbol": "sBTCUSDT",
            "timestamp": now_ns + 11_000_000,
            "type": "incremental"
        });
        ws.send(Message::Text(delta.to_string().into()))
            .await
            .unwrap();

        let trade = json!({
            "sequence": 260_i64,
            "symbol": "sBTCUSDT",
            "trades": [[now_ns + 21_000_000, "Buy", 5000100000000_i64, 25000000_i64]],
            "type": "incremental"
        });
        ws.send(Message::Text(trade.to_string().into()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
    });

    let perp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let perp_url = format!("ws://{}", perp_listener.local_addr().unwrap());
    let perp_server = tokio::spawn(async move {
        let (stream, _) = perp_listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let _ = ws.next().await.unwrap().unwrap();
        let _ = ws.next().await.unwrap().unwrap();

        let snap = json!({
            "depth": 30,
            "dts": now_ns + 9_000_000,
            "mts": now_ns + 5_000_000,
            "orderbook_p": {"asks": [["50001.0", "1.5"]],
                             "bids": [["50000.0", "2.0"]]},
            "sequence": 100_i64,
            "symbol": "BTCUSDT",
            "timestamp": now_ns + 1_000_000,
            "type": "snapshot"
        });
        ws.send(Message::Text(snap.to_string().into()))
            .await
            .unwrap();

        // Same monotonic-sequence jump Phemex produces for other-symbol
        // events: this must apply, not trigger a resubscribe.
        let delta = json!({
            "depth": 30,
            "dts": now_ns + 16_000_000,
            "mts": now_ns + 15_000_000,
            "orderbook_p": {"asks": [], "bids": [["50000.5", "0.5"]]},
            "sequence": 421_i64,
            "symbol": "BTCUSDT",
            "timestamp": now_ns + 11_000_000,
            "type": "incremental"
        });
        ws.send(Message::Text(delta.to_string().into()))
            .await
            .unwrap();

        let trade = json!({
            "dts": now_ns + 26_000_000,
            "mts": now_ns + 25_000_000,
            "sequence": 430_i64,
            "symbol": "BTCUSDT",
            "trades_p": [[now_ns + 21_000_000, "Sell", "50000.0", "0.25"]],
            "type": "incremental"
        });
        ws.send(Message::Text(trade.to_string().into()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
    });

    let config = test_config(
        data_dir.clone(),
        spot_url,
        perp_url,
        None,
        vec![spot_market, perp_market],
    );
    let apps = CategoryApp::<PhemexVenue>::from_config(config, test_schema()).unwrap();
    assert_eq!(apps.len(), 2);
    try_join_all(apps.into_iter().map(CategoryApp::run))
        .await
        .unwrap();
    spot_server.await.unwrap();
    perp_server.await.unwrap();

    // Spot: snapshot, delta, live trade (historical trade snapshot dropped).
    let spot_files = find_avro_files(&data_dir.join("spot"));
    assert_eq!(spot_files.len(), 1);
    let reader = Reader::new(File::open(&spot_files[0]).unwrap()).unwrap();
    let header_def = std::str::from_utf8(
        reader
            .user_metadata()
            .get("market_definition")
            .expect("market_definition header"),
    )
    .unwrap();
    let parsed_def: MarketDefinition = serde_json::from_str(header_def).unwrap();
    assert_eq!(parsed_def.instrument, "PHEMEX.BTCUSDT");
    let rows: Vec<Value> = reader.map(|r| r.unwrap()).collect();
    assert_eq!(rows.len(), 3);
    let trade_rows = rows
        .iter()
        .filter(|row| {
            matches!(row, Value::Record(fields) if fields.iter().any(|(name, value)| {
                name == "eventType" && matches!(value, Value::Enum(3, _))
            }))
        })
        .count();
    assert_eq!(trade_rows, 1);

    // Perp: snapshot, delta, live trade.
    let perp_files = find_avro_files(&data_dir.join("perp"));
    assert_eq!(perp_files.len(), 1);
    let rows: Vec<Value> = Reader::new(File::open(&perp_files[0]).unwrap())
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(rows.len(), 3);
    let event_ts: Vec<Option<i64>> = rows
        .iter()
        .map(|row| match row {
            Value::Record(fields) => fields
                .iter()
                .find(|(name, _)| name == "eventTimestampNs")
                .map(|(_, val)| match val {
                    Value::Union(1, boxed) => match boxed.as_ref() {
                        Value::Long(ns) => Some(*ns),
                        other => panic!("unexpected eventTimestampNs: {other:?}"),
                    },
                    Value::Union(0, _) => None,
                    other => panic!("unexpected eventTimestampNs: {other:?}"),
                })
                .expect("eventTimestampNs field"),
            other => panic!("expected record, got {other:?}"),
        })
        .collect();
    assert_eq!(
        event_ts,
        vec![
            Some(now_ns + 9_000_000),
            Some(now_ns + 16_000_000),
            Some(now_ns + 26_000_000),
        ]
    );
    // Phemex's additional `mts` clock is preserved on perp rows.
    let mts: Vec<Option<i64>> = rows
        .iter()
        .map(|row| match row {
            Value::Record(fields) => fields
                .iter()
                .find(|(name, _)| name == "matchingTimestampNs")
                .map(|(_, val)| match val {
                    Value::Union(1, boxed) => match boxed.as_ref() {
                        Value::Long(ns) => Some(*ns),
                        other => panic!("unexpected matchingTimestampNs: {other:?}"),
                    },
                    Value::Union(0, _) => None,
                    other => panic!("unexpected matchingTimestampNs: {other:?}"),
                })
                .expect("matchingTimestampNs field"),
            other => panic!("expected record, got {other:?}"),
        })
        .collect();
    assert_eq!(
        mts,
        vec![
            Some(now_ns + 5_000_000),
            Some(now_ns + 15_000_000),
            Some(now_ns + 25_000_000),
        ]
    );

    let reader = HistoricalMarketDataReader::new(Some(root.clone())).unwrap();
    let end_ns = now_timestamp_ns().unwrap() + 1_000_000_000;
    let spot_packets = reader
        .load_packets(
            &InstrumentId::from("PHEMEX.BTCUSDT"),
            (now_ns - 1_000_000_000) as u64,
            end_ns as u64,
        )
        .unwrap();
    let updates: Vec<&MarketDataUpdate> = spot_packets.iter().flat_map(|p| p.updates()).collect();
    assert_eq!(updates.len(), 3, "expected snapshot, delta, and one trade");
    assert!(updates.iter().any(|u| matches!(
        &u.payload,
        MarketDataUpdatePayload::Snapshot(SnapshotUpdate::BookSnapshot(snap))
            if (snap.bids[0].price - 50000.0).abs() < 1e-9
                && (snap.bids[0].quantity() - 2.0).abs() < 1e-9
                && (snap.asks[0].price - 50001.0).abs() < 1e-9
                && (snap.asks[0].quantity() - 1.5).abs() < 1e-9
    )));
    assert!(updates.iter().any(|u| matches!(
        &u.payload,
        MarketDataUpdatePayload::Level(monte_engine::LevelUpdate::MultiLevelBookUpdate(batch))
            if (batch.updates[0].price - 50000.5).abs() < 1e-9
                && (batch.updates[0].qty_after - 0.5).abs() < 1e-9
    )));
    assert!(updates.iter().any(|u| matches!(
        &u.payload,
        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t))
            if t.side == Side::Buy && (t.size - 0.25).abs() < 1e-9
    )));

    let perp_packets = reader
        .load_packets(
            &InstrumentId::from("PHEMEX.BTCUSDTP"),
            (now_ns - 1_000_000_000) as u64,
            end_ns as u64,
        )
        .unwrap();
    let updates: Vec<&MarketDataUpdate> = perp_packets.iter().flat_map(|p| p.updates()).collect();
    assert_eq!(updates.len(), 3);
    assert!(updates.iter().any(|u| matches!(
        &u.payload,
        MarketDataUpdatePayload::PublicTrade(PublicTradeUpdate::TradeUpdate(t))
            if t.side == Side::Sell
                && (t.size - 0.25).abs() < 1e-9
                && u.header.venue_timestamp_ns == Some((now_ns + 21_000_000) as u64)
    )));

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn decreasing_sequence_invalidates_book_and_resubscribes() {
    let root = temp_dir("seq-decrease");
    let data_dir = root.join("phemex");
    let now_ns = now_timestamp_ns().unwrap();
    let spot_market = test_market(Category::Spot, "sBTCUSDT", "BTCUSDT");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let _ = ws.next().await.unwrap().unwrap();
        let _ = ws.next().await.unwrap().unwrap();
        for round in 0..3_i64 {
            let base = (round + 1) * 100;
            let snap = json!({
                "book": {"asks": [[5000100000000_i64, 1_000_000_i64]],
                         "bids": [[5000000000000_i64, 1_000_000_i64]]},
                "depth": 30,
                "sequence": base,
                "symbol": "sBTCUSDT",
                "timestamp": now_ns + round * 10_000_000,
                "type": "snapshot"
            });
            ws.send(Message::Text(snap.to_string().into()))
                .await
                .unwrap();
            let decreased = json!({
                "book": {"asks": [], "bids": [[5000050000000_i64, 1_000_000_i64]]},
                "depth": 30,
                "sequence": base - 1,
                "symbol": "sBTCUSDT",
                "timestamp": now_ns + round * 10_000_000 + 1_000_000,
                "type": "incremental"
            });
            ws.send(Message::Text(decreased.to_string().into()))
                .await
                .unwrap();
            if round < 2 {
                let unsub = ws.next().await.unwrap().unwrap();
                let resub = ws.next().await.unwrap().unwrap();
                assert!(unsub.to_text().unwrap().contains("orderbook.unsubscribe"));
                assert!(resub.to_text().unwrap().contains("orderbook.subscribe"));
            }
        }
    });

    let config = test_config(
        data_dir,
        ws_url.clone(),
        ws_url,
        Some("spot"),
        vec![spot_market],
    );
    let mut apps = CategoryApp::<PhemexVenue>::from_config(config, test_schema()).unwrap();
    let err = apps.pop().unwrap().run().await.unwrap_err();
    assert!(
        err.to_string().contains("3 consecutive sequence gaps"),
        "unexpected error: {err:#}"
    );
    server.await.unwrap();

    let spot_files = find_avro_files(&root.join("phemex").join("spot"));
    assert_eq!(spot_files.len(), 1);
    let empty_snapshots = Reader::new(File::open(&spot_files[0]).unwrap())
        .unwrap()
        .map(|r| r.unwrap())
        .filter(|row| match row {
            Value::Record(fields) => fields.iter().any(|(name, val)| {
                name == "payload"
                    && matches!(
                        val,
                        Value::Union(0, boxed) if matches!(
                            boxed.as_ref(),
                            Value::Record(p)
                                if p.iter().any(|(k, v)| k == "bids" && matches!(v, Value::Array(a) if a.is_empty()))
                                && p.iter().any(|(k, v)| k == "asks" && matches!(v, Value::Array(a) if a.is_empty()))
                        )
                    )
            }),
            _ => false,
        })
        .count();
    assert_eq!(empty_snapshots, 2);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn exits_with_error_on_websocket_close_frame() {
    let root = temp_dir("ws-close");
    let data_dir = root.join("phemex");
    let spot_market = test_market(Category::Spot, "sBTCUSDT", "BTCUSDT");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let _ = ws.next().await.unwrap().unwrap();
        let _ = ws.next().await.unwrap().unwrap();
        ws.send(Message::Close(None)).await.unwrap();
    });

    let config = test_config(
        data_dir,
        ws_url.clone(),
        ws_url,
        Some("spot"),
        vec![spot_market],
    );
    let mut apps = CategoryApp::<PhemexVenue>::from_config(config, test_schema()).unwrap();
    let err = apps.pop().unwrap().run().await.unwrap_err();
    assert!(
        err.to_string().contains("closed by the venue"),
        "unexpected error: {err:#}"
    );
    server.await.unwrap();
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn config_from_env_filters_category_and_validates_depth() {
    use crate::test_env::{serve_json, with_recorder_env};

    let rt = tokio::runtime::Runtime::new().unwrap();
    let rest_url = rt.block_on(serve_json(|_target, _| {
        (
            200,
            json!({
                "code": 0,
                "msg": "",
                "data": {
                    "currencies": [
                        {"currency":"BTC","valueScale":8,"status":"Listed"}
                    ],
                    "products": [{
                        "symbol":"sBTCUSDT","type":"Spot","baseCurrency":"BTC",
                        "quoteCurrency":"USDT","priceScale":8,"pricePrecision":2,
                        "quoteTickSize":"0.01 USDT","baseTickSize":"0.000001 BTC",
                        "minOrderValue":"1 USDT","status":"Listed"
                    }],
                    "perpProductsV2": [{
                        "symbol":"BTCUSDT","type":"PerpetualV2","baseCurrency":"BTC",
                        "quoteCurrency":"USDT","settleCurrency":"USDT",
                        "tickSize":"0.1","qtyStepSize":"0.001",
                        "minOrderValueRv":"1","status":"Listed"
                    }]
                }
            }),
        )
    }));
    let entries = [
        json!({"category": "spot", "symbol": "sBTCUSDT"}),
        json!({"category": "perp", "symbol": "BTCUSDT"}),
    ];

    with_recorder_env(
        "phemex_cfg_spot",
        &entries,
        &[
            ("PHEMEX_REST_URL", Some(rest_url.as_str())),
            ("PHEMEX_CATEGORY", Some("spot")),
            ("PHEMEX_OBU_DEPTH", None),
        ],
        |_| {
            let cfg = rt.block_on(config::load_config()).unwrap();
            assert_eq!(cfg.category, Some("spot"));
            assert_eq!(cfg.markets.len(), 1);
            assert_eq!(cfg.markets[0].instrument, "PHEMEX.BTCUSDT");
        },
    );

    with_recorder_env(
        "phemex_cfg_bad_depth",
        &entries,
        &[
            ("PHEMEX_REST_URL", Some(rest_url.as_str())),
            ("PHEMEX_CATEGORY", Some("perp")),
            ("PHEMEX_OBU_DEPTH", Some("50")),
        ],
        |_| {
            let err = rt.block_on(config::load_config()).unwrap_err();
            assert!(err.to_string().contains("PHEMEX_OBU_DEPTH"), "{err:#}");
        },
    );

    // All listed categories resolve, proving base-unit handling needs no
    // contract metadata.
    with_recorder_env(
        "phemex_cfg_all",
        &entries,
        &[
            ("PHEMEX_REST_URL", Some(rest_url.as_str())),
            ("PHEMEX_CATEGORY", None),
            ("PHEMEX_OBU_DEPTH", None),
        ],
        |_| {
            let cfg = rt.block_on(config::load_config()).unwrap();
            assert_eq!(cfg.markets.len(), 2);
        },
    );
}
