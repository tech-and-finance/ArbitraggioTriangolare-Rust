//! Error types per l'applicativo.
//!
//! Pattern: `thiserror` per errori specifici di modulo (qui), `anyhow::Result`
//! per i boundary del binary in `main`. Mai `unwrap()` o `expect()` fuori dai test.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("Config error: {0}")]
    Config(String),

    #[error("Parse error: {0}")]
    Parse(String),

    #[error("WebSocket error: {0}")]
    WebSocket(String),

    #[error("Order error: {0}")]
    Order(String),

    #[error("Decimal arithmetic overflow")]
    Overflow,

    #[error("Insufficient liquidity")]
    InsufficientLiquidity,

    #[error("Below minimum quantity")]
    BelowMinQty,

    #[error("Below minimum notional")]
    BelowMinNotional,

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Reqwest error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("TOML error: {0}")]
    Toml(#[from] toml::de::Error),
}

pub type AppResult<T> = std::result::Result<T, AppError>;
