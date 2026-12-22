//! RISEx recorder configuration and startup resolution.

use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{
    AvroCodecChoice, env_var_any, market_data_root_env, parse_segment_duration_env, rest_client,
    run_seconds_env,
};
use anyhow::{Context, Result, anyhow, ensure};
use monte_venues::risex::{self, MarketDefinition};
use serde::Deserialize;
use std::path::PathBuf;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedMarket {
    market_id: u64,
}
use tokio::time::Duration;

#[derive(Clone, Debug)]
pub struct Config {
    pub data_dir: PathBuf,
    pub ws_url: String,
    pub run_seconds: Option<Duration>,
    pub segment_duration: Option<Duration>,
    pub avro_codec: AvroCodecChoice,
    pub markets: Vec<MarketConfig>,
}

#[derive(Clone, Debug)]
pub struct MarketConfig {
    pub market_id: u64,
    /// Full canonical instrument, `RISEX.BTCUSDCP`.
    pub instrument: String,
    /// `BTCUSDCP`.
    pub instrument_symbol: String,
    /// `BTC/USDC`.
    pub venue_symbol: String,
    /// Native ID directory name.
    pub market_dir: String,
    pub definition_json: String,
}

impl Config {
    pub fn market_ids(&self) -> Vec<u64> {
        self.markets.iter().map(|market| market.market_id).collect()
    }

    /// Resolve every market in `MARKET_DATA_RECORDED_INSTRUMENTS` from
    /// `GET /v1/markets`. Re-run on config-file changes for hot-add.
    pub async fn from_env() -> Result<Self> {
        crate::avro_files::require_segment_spool()?;
        let data_dir = market_data_root_env().join("risex");
        let ws_url = env_var_any(&["RISEX_WS_URL", "WS_URL"])
            .unwrap_or_else(|| risex::DEFAULT_WS_URL.to_string());
        let rest_url = env_var_any(&["RISEX_REST_URL", "RISEX_API_URL"])
            .unwrap_or_else(|| risex::DEFAULT_REST_URL.to_string());
        let run_seconds = run_seconds_env()?;
        let segment_duration = parse_segment_duration_env()?;
        let avro_codec = AvroCodecChoice::from_env()?;

        let market_ids = load_recorded::<RecordedMarket>()?
            .into_iter()
            .map(|entry| entry.market_id)
            .collect::<Vec<_>>();
        ensure!(
            !market_ids.is_empty(),
            "RISEx recorded instruments must contain at least one market_id"
        );
        let http = rest_client("the RISEx REST client")?;
        let definitions = risex::resolve_markets(&http, &rest_url, &market_ids)
            .await
            .map_err(|error| anyhow!(error))
            .with_context(|| format!("failed to resolve RISEx markets from {rest_url}"))?;
        let markets = definitions
            .into_iter()
            .map(MarketConfig::new)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            data_dir,
            ws_url,
            run_seconds,
            segment_duration,
            avro_codec,
            markets,
        })
    }
}

impl MarketConfig {
    pub fn new(definition: MarketDefinition) -> Result<Self> {
        Ok(Self {
            market_id: definition.market_id,
            instrument: definition.instrument.clone(),
            instrument_symbol: definition.symbol().to_owned(),
            venue_symbol: definition.venue_symbol.clone(),
            market_dir: definition.market_dir(),
            definition_json: serde_json::to_string(&definition)
                .context("failed to serialize RISEx MarketDefinition")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recorded_market_requires_only_market_id() {
        let parsed: Result<Vec<RecordedMarket>, _> =
            serde_json::from_str(r#"[{"market_id":1},{"market_id":44}]"#)
                .map_err(anyhow::Error::from);
        let parsed = parsed.unwrap();
        assert_eq!(
            parsed.iter().map(|m| m.market_id).collect::<Vec<_>>(),
            [1, 44]
        );
        assert!(serde_json::from_str::<RecordedMarket>(r#"{"symbol":"BTC"}"#).is_err());
        assert!(
            serde_json::from_str::<RecordedMarket>(r#"{"market_id":1,"symbol":"BTC"}"#).is_err()
        );
    }
}
