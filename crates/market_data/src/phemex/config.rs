//! Configuration and startup resolution for the Phemex market-data recorder.

use crate::recorded_instruments::load_recorded;
use crate::recorder_common::{env_var_any, rest_client};
use crate::sequenced_obu::{CommonObuEnv, MarketConfig, ObuConfig};
use anyhow::{Context, Result, anyhow, bail};
use monte_venues::phemex::{self, Category, MarketId};

pub(crate) const PHEMEX_DATA_DIR_NAME: &str = "phemex";
pub(crate) const DEFAULT_WS_URL: &str = "wss://ws.phemex.com";
pub(crate) const DEFAULT_OBU_DEPTH: &str = "30";

pub(crate) fn parse_category(value: &str) -> Result<Category> {
    match value.trim().to_ascii_lowercase().as_str() {
        "spot" => Ok(Category::Spot),
        "perp" | "perps" | "perpetual" | "perpetuals" | "futures" | "linear" | "usdm" | "usdt" => {
            Ok(Category::Perp)
        }
        other => bail!("unsupported Phemex category {other}"),
    }
}

pub(crate) async fn load_config() -> Result<ObuConfig> {
    let common = CommonObuEnv::from_env(
        PHEMEX_DATA_DIR_NAME,
        &["PHEMEX_SPOT_WS_URL", "PHEMEX_WS_URL"],
        DEFAULT_WS_URL,
        &["PHEMEX_PERP_WS_URL", "PHEMEX_WS_URL"],
        DEFAULT_WS_URL,
        "PHEMEX_REST_URL",
        phemex::DEFAULT_REST_URL,
    )?;
    let obu_depth = match env_var_any(&["PHEMEX_OBU_DEPTH"]) {
        Some(raw) => {
            let depth = raw.trim();
            if depth != "30" {
                bail!(
                    "unsupported PHEMEX_OBU_DEPTH={depth:?}; only 30-level/20 ms books are supported"
                );
            }
            depth.to_string()
        }
        None => DEFAULT_OBU_DEPTH.to_string(),
    };
    let category = env_var_any(&["PHEMEX_CATEGORY"])
        .map(|value| parse_category(&value))
        .transpose()?;

    let mut recorded: Vec<MarketId> = load_recorded()?;
    if let Some(selected) = category {
        recorded.retain(|market| market.category == selected);
    }
    if recorded.is_empty() {
        bail!("the recorded instruments list no Phemex market");
    }
    let client = rest_client("Phemex")?;
    let definitions = phemex::fetch_definitions(&client, &common.rest_url, &recorded)
        .await
        .map_err(|err| anyhow!("{err}"))
        .with_context(|| format!("failed to resolve Phemex markets from {}", common.rest_url))?;
    // Phemex spot and linear perpetual sizes are both base units, so no
    // contract multiplier check applies.

    let markets = definitions
        .into_iter()
        .map(|def| {
            let definition_json =
                serde_json::to_string(&def).context("failed to serialize Phemex definition")?;
            let instrument_symbol = def.instrument_symbol().to_string();
            Ok(MarketConfig {
                category: def.category.as_str(),
                pair: def.symbol,
                instrument_symbol,
                instrument: def.instrument,
                definition_json,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    // Hot-add runs this loader again, so the scale registry follows the new
    // market set without a separate shared-runtime hook.
    super::install_spot_scales(&markets);

    Ok(common.into_config(obu_depth, None, category.map(Category::as_str), markets))
}
