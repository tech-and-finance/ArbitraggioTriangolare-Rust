//! Application configuration loader.
//!
//! Reads from a TOML file (default `config.toml`). Secrets (API keys, Telegram
//! token) are NEVER in the TOML — they live in env vars and are merged here.

use crate::error::{AppError, AppResult};
use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub trading: TradingConfig,
    pub network: NetworkConfig,
    pub runtime: RuntimeConfig,
    pub telegram: TelegramConfig,

    /// Populated from env vars at load time, NOT from TOML.
    #[serde(skip)]
    pub secrets: Secrets,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TradingConfig {
    /// Master switch — never auto-trade unless this is true AND user OK.
    #[serde(default)]
    pub auto_trade_enabled: bool,

    /// Use Binance Spot Testnet (testnet.binance.vision) instead of mainnet.
    #[serde(default = "default_true")]
    pub dry_run_mode: bool,

    /// Budget per single 3-leg trade simulation (USDT).
    #[serde(default = "default_simulation_budget")]
    pub simulation_budget_usdt: u64,

    /// Minimum profit threshold for opportunity notification/trade (basis points = 1/100 of 1%).
    /// Example: 5 bps = 0.05% net profit.
    #[serde(default = "default_min_profit_bps")]
    pub min_profit_bps: u32,

    /// Trading fee per leg (basis points × 100, since fees are typically <1%).
    /// Example: 7500 = 0.075% (BNB-discounted).
    #[serde(default = "default_trading_fee_bps_x100")]
    pub trading_fee_bps_x100: u32,

    /// Safety buffer applied to order book qty before simulating (basis points).
    /// Example: 8000 = 80% (use at most 80% of top-of-book qty).
    #[serde(default = "default_buffer_bps")]
    pub buffer_bps: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NetworkConfig {
    /// Binance WebSocket combined stream base URL.
    #[serde(default = "default_ws_url")]
    pub ws_url: String,

    /// Binance REST base URL.
    #[serde(default = "default_rest_url")]
    pub rest_url: String,

    /// WebSocket reconnection: initial delay seconds.
    #[serde(default = "default_reconnect_initial")]
    pub reconnect_initial_secs: u32,

    /// WebSocket reconnection: max delay seconds (exponential backoff cap).
    #[serde(default = "default_reconnect_max")]
    pub reconnect_max_secs: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RuntimeConfig {
    /// CPU id to pin Producer (WS reader) thread.
    #[serde(default = "default_producer_core")]
    pub producer_core: usize,

    /// CPU id to pin Consumer (analysis + order) thread.
    #[serde(default = "default_consumer_core")]
    pub consumer_core: usize,

    /// SPSC ring buffer capacity (events between Producer and Consumer).
    #[serde(default = "default_ring_capacity")]
    pub ring_capacity: usize,

    /// Drop sample rate for backpressure WARN logs (1/N events).
    #[serde(default = "default_backpressure_log_sample")]
    pub backpressure_log_sample: u64,

    /// Max age of a price snapshot before considered stale (milliseconds).
    #[serde(default = "default_staleness_ms")]
    pub price_staleness_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TelegramConfig {
    /// Send notifications? Token + chat_id come from env vars.
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// Min interval between notifications for the same triangle (seconds).
    /// Avoids notification flood when an opp persists for many WS ticks.
    #[serde(default = "default_cooldown")]
    pub cooldown_secs: u32,
}

#[derive(Debug, Clone, Default)]
pub struct Secrets {
    pub binance_api_key: String,
    pub binance_secret_key: String,
    pub telegram_bot_token: String,
    pub telegram_chat_id: String,
}

// --- defaults (must be functions for serde) ---
fn default_true() -> bool {
    true
}
fn default_simulation_budget() -> u64 {
    22
}
fn default_min_profit_bps() -> u32 {
    5
}
fn default_trading_fee_bps_x100() -> u32 {
    7500
}
fn default_buffer_bps() -> u32 {
    8000
}
fn default_ws_url() -> String {
    "wss://stream.binance.com:9443/stream".into()
}
fn default_rest_url() -> String {
    "https://api.binance.com".into()
}
fn default_reconnect_initial() -> u32 {
    5
}
fn default_reconnect_max() -> u32 {
    60
}
fn default_producer_core() -> usize {
    1
}
fn default_consumer_core() -> usize {
    2
}
fn default_ring_capacity() -> usize {
    // 65536 = ~50s of buffering at peak burst (1300 symbols × 50 update/sec
    // = 65000 events/s worst case during volatility spike). Gemini Module 6
    // HIGH fix: "1024 was pericolosamente basso, scartare trigger durante
    // volatilità = perdere le migliori opportunità. Memoria costa meno dello
    // slippage."
    65536
}
fn default_backpressure_log_sample() -> u64 {
    100
}
fn default_staleness_ms() -> u64 {
    60_000
}
fn default_cooldown() -> u32 {
    60
}

impl Config {
    /// Load config from TOML file + merge env-var secrets.
    pub fn load<P: AsRef<Path>>(path: P) -> AppResult<Self> {
        let raw = std::fs::read_to_string(path.as_ref())
            .map_err(|e| AppError::Config(format!("read config file: {}", e)))?;

        let mut cfg: Config = toml::from_str(&raw)
            .map_err(|e| AppError::Config(format!("parse TOML: {}", e)))?;

        cfg.secrets = Secrets {
            binance_api_key: std::env::var("BINANCE_API_KEY").unwrap_or_default(),
            binance_secret_key: std::env::var("BINANCE_SECRET_KEY").unwrap_or_default(),
            telegram_bot_token: std::env::var("TELEGRAM_BOT_TOKEN").unwrap_or_default(),
            telegram_chat_id: std::env::var("TELEGRAM_CHAT_ID").unwrap_or_default(),
        };

        cfg.validate()?;
        Ok(cfg)
    }

    /// Sanity check: refuse impossible configurations.
    fn validate(&self) -> AppResult<()> {
        if self.trading.auto_trade_enabled && self.secrets.binance_api_key.is_empty() {
            return Err(AppError::Config(
                "auto_trade_enabled=true but BINANCE_API_KEY env var is empty".into(),
            ));
        }
        if self.trading.auto_trade_enabled && self.secrets.binance_secret_key.is_empty() {
            return Err(AppError::Config(
                "auto_trade_enabled=true but BINANCE_SECRET_KEY env var is empty".into(),
            ));
        }
        if self.runtime.producer_core == self.runtime.consumer_core {
            return Err(AppError::Config(
                "producer_core and consumer_core must differ".into(),
            ));
        }
        if self.runtime.ring_capacity == 0 || (self.runtime.ring_capacity & (self.runtime.ring_capacity - 1)) != 0 {
            return Err(AppError::Config(
                "ring_capacity must be a non-zero power of two".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_toml() -> &'static str {
        r#"
[trading]
auto_trade_enabled = false
dry_run_mode = true

[network]

[runtime]

[telegram]
enabled = false
"#
    }

    #[test]
    fn parses_minimal_config_with_defaults() {
        let cfg: Config = toml::from_str(minimal_toml()).expect("minimal TOML must parse");
        assert!(!cfg.trading.auto_trade_enabled);
        assert!(cfg.trading.dry_run_mode);
        assert_eq!(cfg.trading.simulation_budget_usdt, 22);
        assert_eq!(cfg.trading.min_profit_bps, 5);
        assert_eq!(cfg.runtime.producer_core, 1);
        assert_eq!(cfg.runtime.consumer_core, 2);
        assert_eq!(cfg.runtime.ring_capacity, 65536);
    }

    #[test]
    fn rejects_equal_cpu_cores() {
        let toml_str = r#"
[trading]
[network]
[runtime]
producer_core = 1
consumer_core = 1
[telegram]
"#;
        let mut cfg: Config = toml::from_str(toml_str).expect("toml parse");
        cfg.secrets = Secrets::default();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn rejects_non_power_of_two_ring_capacity() {
        let toml_str = r#"
[trading]
[network]
[runtime]
ring_capacity = 1000
[telegram]
"#;
        let mut cfg: Config = toml::from_str(toml_str).expect("toml parse");
        cfg.secrets = Secrets::default();
        assert!(cfg.validate().is_err());
    }
}
