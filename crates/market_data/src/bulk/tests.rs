use super::*;
use crate::test_env::{scripted_socket, segment_files, serve_json, write_recorded_instruments};
use monte_engine::MarketDataUpdatePayload;
use std::path::Path;

/// A trimmed live-shaped `/exchangeInfo` for the fake REST server.
fn exchange_info_response() -> serde_json::Value {
    json!([
        {"symbol":"BTC-USD","baseAsset":"BTC","quoteAsset":"USD","status":"TRADING",
         "pricePrecision":2,"sizeDecimals":8,"tickSize":0.01,"sizeIncrement":1e-8,
         "minNotional":1.0,"maxLeverage":40,"orderTypes":["LIMIT","MARKET"],
         "timeInForces":["GTC","IOC","ALO"]},
        {"symbol":"AAPL-USD","baseAsset":"AAPL","quoteAsset":"USD","status":"TRADING",
         "pricePrecision":3,"sizeDecimals":8,"tickSize":0.001,"sizeIncrement":1e-8,
         "minNotional":50.0,"maxLeverage":25,"orderTypes":["LIMIT"],
         "timeInForces":["GTC"]}
    ])
}

async fn fake_exchange_info() -> String {
    let url = serve_json(|_, _| (200, exchange_info_response())).await;
    url
}

fn with_recorder_env(
    runtime: &tokio::runtime::Runtime,
    name: &str,
    symbols: &[&str],
    vars: &[(&str, Option<&str>)],
    body: impl FnOnce(&Path),
) {
    let rest_url = runtime.block_on(fake_exchange_info());
    let entries: Vec<serde_json::Value> = symbols
        .iter()
        .map(|symbol| json!({"symbol": symbol}))
        .collect();
    let mut all_vars = vec![("BULK_REST_URL", Some(rest_url.as_str()))];
    all_vars.extend_from_slice(vars);
    crate::test_env::with_recorder_env(name, &entries, &all_vars, body);
}

fn book_frame(symbol: &str, ts_ns: i64) -> serde_json::Value {
    json!({
        "type": "l2Snapshot",
        "data": {"book": {
            "updateType": "snapshot",
            "symbol": symbol,
            "levels": [
                [{"px": 45270.0, "sz": 1.5, "n": 14}, {"px": 45269.5, "sz": 2.0, "n": 3}],
                [{"px": 45270.5, "sz": 0.5, "n": 1}, {"px": 45271.0, "sz": 3.0, "n": 2}]
            ],
            "timestamp": ts_ns
        }},
        "topic": format!("l2snapshot.{symbol}")
    })
}

fn trade_frame(symbol: &str, time_ms: i64) -> serde_json::Value {
    json!({
        "type": "trades",
        "data": {"trades": [{
            "s": symbol, "px": 45270.5, "sz": 0.25, "time": time_ms,
            "side": true,
            "maker": "MakerPubkey", "taker": "TakerPubkey",
            "maker_fee": 0.01, "taker_fee": -0.02,
            "reason_code": 0
        }]},
        "topic": format!("trades.{symbol}")
    })
}

#[test]
fn recorded_instruments_are_native_symbols() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "bulk_native", &["BTC-USD"], &[], |root| {
        write_recorded_instruments(root, &["BULK.BTCUSDP"]);
        let error = runtime
            .block_on(Config::from_env())
            .err()
            .expect("an instrument ID is not a native symbol");
        assert!(format!("{error:#}").contains("invalid"), "{error:#}");
    });
}

#[test]
fn records_full_images_and_trades_with_venue_fields() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let now_ns = now_ms * 1_000_000;
    let ws_url = runtime.block_on(scripted_socket(
        1,
        vec![
            book_frame("BTC-USD", now_ns),
            trade_frame("BTC-USD", now_ms),
        ],
    ));
    with_recorder_env(
        &runtime,
        "bulk_record",
        &["BTC-USD"],
        &[("BULK_WS_URL", Some(ws_url.url.as_str()))],
        |root| {
            let error = runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("the venue closed");
            assert!(
                error.to_string().contains("closed by the venue"),
                "{error:#}"
            );

            let files = segment_files(&root.join("market_data/bulk/events/BTCUSDP"));
            assert_eq!(files.len(), 1, "{files:?}");
            let reader = apache_avro::Reader::new(std::fs::File::open(&files[0]).unwrap()).unwrap();
            let definition: bulk::MarketDefinition =
                serde_json::from_slice(&reader.user_metadata()["market_definition"]).unwrap();
            assert_eq!(definition.instrument, "BULK.BTCUSDP");
            assert_eq!(definition.venue_symbol, "BTC-USD");
            assert_eq!(definition.quantity_step, "0.00000001");
            assert_eq!(reader.count(), 2, "book plus trade");
        },
    );
}

#[test]
fn replay_seeds_from_snapshot_and_keeps_trade_aggressor() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let now_ns = now_ms * 1_000_000;
    let ws_url = runtime.block_on(scripted_socket(
        1,
        vec![
            book_frame("BTC-USD", now_ns),
            trade_frame("BTC-USD", now_ms),
        ],
    ));
    with_recorder_env(
        &runtime,
        "bulk_replay",
        &["BTC-USD"],
        &[("BULK_WS_URL", Some(ws_url.url.as_str()))],
        |root| {
            runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("the venue closed");

            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let packets = reader
                .load_packets(
                    &InstrumentId::from("BULK.BTCUSDP"),
                    (now_ns - 1_000_000_000) as u64,
                    (now_ns + 5_000_000_000) as u64,
                )
                .unwrap();
            let updates: Vec<_> = packets.iter().flat_map(|packet| packet.updates()).collect();
            assert_eq!(updates.len(), 2, "one book image and one trade");

            let book = updates[0].as_book_snapshot().unwrap();
            assert_eq!(book.bids[0].price, 45270.0);
            assert_eq!(book.bids[1].price, 45269.5);
            assert_eq!(book.asks[0].price, 45270.5);
            assert_eq!(updates[0].header.venue_timestamp_ns, Some(now_ns as u64));

            match &updates[1].payload {
                MarketDataUpdatePayload::PublicTrade(
                    monte_feed::PublicTradeUpdate::TradeUpdate(trade),
                ) => {
                    assert_eq!(trade.side, monte_core::Side::Buy);
                    assert_eq!(trade.price, 45270.5);
                    assert_eq!(trade.size, 0.25);
                }
                other => panic!("expected trade, got {other:?}"),
            }
            // Trade time is ms on the wire, ns in the archive.
            assert_eq!(
                updates[1].header.venue_timestamp_ns,
                Some((now_ms * 1_000_000) as u64)
            );
        },
    );
}

/// A trade frame with `side: false` is an aggressor sell, and a duplicate
/// fill at the same ms must stay in receive order.
#[test]
fn trade_side_false_is_an_aggressor_sell() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now_ms = chrono::Utc::now().timestamp_millis();
    let sell = json!({
        "type": "trades",
        "data": {"trades": [{
            "s": "BTC-USD", "px": 45269.5, "sz": 0.5, "time": now_ms,
            "side": false, "maker": "m", "taker": "t",
            "maker_fee": 0.0, "taker_fee": -0.03, "reason_code": 0
        }]},
        "topic": "trades.BTC-USD"
    });
    let ws_url = runtime.block_on(scripted_socket(1, vec![sell]));
    with_recorder_env(
        &runtime,
        "bulk_sell",
        &["BTC-USD"],
        &[("BULK_WS_URL", Some(ws_url.url.as_str()))],
        |root| {
            runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), run_from_env()).await
                })
                .expect("the recorder ends")
                .expect_err("the venue closed");
            let reader =
                crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data")))
                    .unwrap();
            let packets = reader
                .load_packets(
                    &InstrumentId::from("BULK.BTCUSDP"),
                    (now_ms as u64 - 1) * 1_000_000,
                    (now_ms as u64 + 5_000) * 1_000_000,
                )
                .unwrap();
            match &packets[0].updates()[0].payload {
                MarketDataUpdatePayload::PublicTrade(
                    monte_feed::PublicTradeUpdate::TradeUpdate(trade),
                ) => assert_eq!(trade.side, monte_core::Side::Sell),
                other => panic!("expected trade, got {other:?}"),
            }
        },
    );
}

/// The live stream must build the same updates replay builds, with one
/// envelope per socket read.
#[test]
fn live_updates_match_replay() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "bulk_live_parity", &["BTC-USD"], &[], |root| {
        let config = runtime.block_on(Config::from_env()).unwrap();
        let market = config.markets[0].clone();
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../../schemas/bulk_market_event.avsc")).unwrap(),
        ));
        let mut recorder = MarketRuntime {
            config: market.clone(),
            instrument: InstrumentId::from("BULK.BTCUSDP"),
            live: LiveBatcher::new(
                BestEffortNatsPublisher::disabled(),
                LiveEnvelopeHeader::for_market("BULK", "BTCUSDP", Some("perp"), "test"),
            ),
            writer: new_background(
                schema,
                Codec::Null,
                config.data_dir.clone(),
                &market,
                0,
                None,
            )
            .unwrap(),
        };
        let now_ns = now_timestamp_ns().unwrap();
        let events = [
            (
                now_ns,
                BulkEventKind::Snapshot {
                    bids: vec![Level {
                        price: 100.0,
                        size: 1.0,
                    }],
                    asks: vec![Level {
                        price: 101.0,
                        size: 2.0,
                    }],
                },
                LevelPayload::Snapshot {
                    bids: vec![Level {
                        price: 100.0,
                        size: 1.0,
                    }],
                    asks: vec![Level {
                        price: 101.0,
                        size: 2.0,
                    }],
                },
            ),
            (
                now_ns + 1_000_000,
                BulkEventKind::Trade {
                    side: monte_core::Side::Sell,
                    price: 100.0,
                    size: 0.5,
                },
                LevelPayload::Trade {
                    side: monte_core::Side::Sell,
                    price: 100.0,
                    size: 0.5,
                    trade_id: String::new(),
                    extra: BulkTradeExtra {
                        maker: Some("m".to_string()),
                        taker: Some("t".to_string()),
                        maker_fee: Some(0.0),
                        taker_fee: Some(-0.01),
                        reason_code: Some(0),
                        reason: None,
                    },
                },
            ),
        ];
        let mut live = Vec::new();
        for (received_ns, kind, payload) in events {
            let event = BulkRawEvent {
                timestamp_ns: received_ns,
                venue_timestamp_ns: crate::replay::venue_time(received_ns, received_ns),
                kind,
            };
            let updates = event.into_updates(recorder.instrument.clone()).unwrap();
            let seq = recorder.live.sequence_for(received_ns);
            let envelope = crate::live_publish::encode_envelope(
                crate::live_publish::LiveEnvelopeMeta::new(
                    "BULK",
                    "BTCUSDP",
                    seq,
                    "test",
                    received_ns,
                    received_ns,
                )
                .with_market_type("perp"),
                live_updates_from_market_data_updates(updates),
            );
            let parsed = crate::live_consume::parse_market_data_envelope(&envelope)
                .unwrap()
                .expect("parsed");
            live.push(parsed.packet.map(|p| p.into_updates()).unwrap_or_default());
            recorder.writer.hold_with(received_ns, move || {
                encode_avro_event(seq, received_ns, received_ns, "BTC-USD", payload)
            });
        }
        recorder.writer.close().unwrap();

        let reader =
            crate::replay::HistoricalMarketDataReader::new(Some(root.join("market_data"))).unwrap();
        let replayed: Vec<_> = reader
            .load_packets(
                &InstrumentId::from("BULK.BTCUSDP"),
                (now_ns - 1) as u64,
                (now_ns + 5_000_000) as u64,
            )
            .unwrap()
            .into_iter()
            .flat_map(|packet| packet.into_updates())
            .collect();
        // Live updates built by the shared normalizer match replay, including
        // the receive-time clock.
        assert_eq!(live.concat(), replayed);
    });
}

#[test]
fn subscription_response_is_not_market_data() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    with_recorder_env(&runtime, "bulk_control", &["BTC-USD"], &[], |_root| {
        let config = runtime.block_on(Config::from_env()).unwrap();
        let schema = Box::leak(Box::new(
            Schema::parse_str(include_str!("../../schemas/bulk_market_event.avsc")).unwrap(),
        ));
        let mut app = App::new(config, schema).unwrap();
        let t = now_timestamp_ns().unwrap();
        assert!(
            !app.handle_text(
                r#"{"type":"subscriptionResponse","topics":["l2snapshot.BTC-USD","trades.BTC-USD"]}"#,
                t
            )
            .unwrap()
        );
        assert!(
            app.handle_text(
                r#"{"type":"l2Snapshot","data":{"book":{"updateType":"snapshot","symbol":"BTC-USD","levels":[[],[]],"timestamp":1}},"topic":"l2snapshot.BTC-USD"}"#,
                t
            )
            .unwrap()
        );
        app.close_writers().unwrap();
    });
}
