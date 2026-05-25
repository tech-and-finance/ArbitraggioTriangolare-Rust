//! Parser per `/api/v3/exchangeInfo` Binance.
//!
//! Schema completo Binance ha decine di campi — qui deserializziamo solo
//! quelli che ci servono per il triangular arb: `symbol`, `baseAsset`,
//! `quoteAsset`, `status`, e i filtri `LOT_SIZE` / `NOTIONAL` (o `MIN_NOTIONAL`
//! legacy) / `PRICE_FILTER`. Tutto il resto è droppato via `#[serde(...)]`.
//!
//! Setup-only path (boot once), non hot path → `serde_json` standard, NON
//! `simd-json` (che richiede mut buffer e zero-alloc, qui sprecato).

use crate::error::{AppError, AppResult};
use crate::fixed8::Fixed8;
use serde::Deserialize;
use std::str::FromStr;

#[derive(Debug, Clone, Deserialize)]
pub struct ExchangeInfo {
    pub symbols: Vec<RawSymbol>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RawSymbol {
    pub symbol: String,
    #[serde(rename = "baseAsset")]
    pub base_asset: String,
    #[serde(rename = "quoteAsset")]
    pub quote_asset: String,
    pub status: String,

    #[serde(rename = "isSpotTradingAllowed", default)]
    pub is_spot_trading_allowed: bool,

    pub filters: Vec<RawFilter>,
}

/// Untagged enum per disambiguare `filterType` → struct concrete.
/// Tutti i filtri inutilizzati vanno in `Other` per non rompere il parse.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "filterType")]
pub enum RawFilter {
    #[serde(rename = "LOT_SIZE")]
    LotSize {
        #[serde(rename = "minQty")]
        min_qty: String,
        #[serde(rename = "maxQty")]
        max_qty: String,
        #[serde(rename = "stepSize")]
        step_size: String,
    },
    #[serde(rename = "NOTIONAL")]
    Notional {
        #[serde(rename = "minNotional")]
        min_notional: String,
        #[serde(rename = "applyMinToMarket", default)]
        apply_min_to_market: bool,
    },
    /// Legacy filter name (pre-2022). Treated identical to `Notional` w.r.t. minNotional.
    #[serde(rename = "MIN_NOTIONAL")]
    MinNotional {
        #[serde(rename = "minNotional")]
        min_notional: String,
        #[serde(rename = "applyToMarket", default)]
        apply_to_market: bool,
    },
    #[serde(rename = "PRICE_FILTER")]
    PriceFilter {
        #[serde(rename = "minPrice")]
        min_price: String,
        #[serde(rename = "maxPrice")]
        max_price: String,
        #[serde(rename = "tickSize")]
        tick_size: String,
    },
    #[serde(other)]
    Other,
}

/// Compact filter triple after extraction. All fields parsed into Fixed8.
#[derive(Debug, Clone, Copy)]
pub struct ParsedFilters {
    pub min_qty: Fixed8,
    pub step_size: Fixed8,
    pub min_notional: Fixed8,
    pub tick_size: Fixed8,
}

impl RawSymbol {
    /// Returns `true` iff this symbol is in `TRADING` status AND spot-allowed.
    pub fn is_active_spot(&self) -> bool {
        self.status == "TRADING" && self.is_spot_trading_allowed
    }

    /// Extract LOT_SIZE + NOTIONAL/MIN_NOTIONAL + PRICE_FILTER into a single
    /// `ParsedFilters`. Returns Err if any required filter is missing or unparseable.
    pub fn parse_filters(&self) -> AppResult<ParsedFilters> {
        let mut min_qty: Option<Fixed8> = None;
        let mut step_size: Option<Fixed8> = None;
        let mut min_notional: Option<Fixed8> = None;
        let mut tick_size: Option<Fixed8> = None;

        for f in &self.filters {
            match f {
                RawFilter::LotSize {
                    min_qty: mq,
                    step_size: ss,
                    ..
                } => {
                    min_qty = Some(Fixed8::from_str(mq)?);
                    step_size = Some(Fixed8::from_str(ss)?);
                }
                RawFilter::Notional { min_notional: mn, .. }
                | RawFilter::MinNotional { min_notional: mn, .. } => {
                    min_notional = Some(Fixed8::from_str(mn)?);
                }
                RawFilter::PriceFilter { tick_size: ts, .. } => {
                    tick_size = Some(Fixed8::from_str(ts)?);
                }
                RawFilter::Other => {}
            }
        }

        Ok(ParsedFilters {
            min_qty: min_qty
                .ok_or_else(|| AppError::Parse(format!("{}: missing LOT_SIZE.minQty", self.symbol)))?,
            step_size: step_size
                .ok_or_else(|| AppError::Parse(format!("{}: missing LOT_SIZE.stepSize", self.symbol)))?,
            min_notional: min_notional.ok_or_else(|| {
                AppError::Parse(format!("{}: missing NOTIONAL/MIN_NOTIONAL.minNotional", self.symbol))
            })?,
            tick_size: tick_size
                .ok_or_else(|| AppError::Parse(format!("{}: missing PRICE_FILTER.tickSize", self.symbol)))?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Realistic shape of a Binance `/api/v3/exchangeInfo` symbol entry.
    /// Trimmed to fields we care about.
    fn fixture_btcusdt() -> &'static str {
        r#"{
            "symbol": "BTCUSDT",
            "status": "TRADING",
            "baseAsset": "BTC",
            "baseAssetPrecision": 8,
            "quoteAsset": "USDT",
            "quotePrecision": 8,
            "isSpotTradingAllowed": true,
            "filters": [
                {
                    "filterType": "PRICE_FILTER",
                    "minPrice": "0.01000000",
                    "maxPrice": "1000000.00000000",
                    "tickSize": "0.01000000"
                },
                {
                    "filterType": "LOT_SIZE",
                    "minQty": "0.00001000",
                    "maxQty": "9000.00000000",
                    "stepSize": "0.00001000"
                },
                {
                    "filterType": "NOTIONAL",
                    "minNotional": "5.00000000",
                    "applyMinToMarket": true
                },
                {
                    "filterType": "MAX_NUM_ORDERS",
                    "maxNumOrders": 200
                }
            ]
        }"#
    }

    fn fixture_legacy_min_notional() -> &'static str {
        r#"{
            "symbol": "ETHBTC",
            "status": "TRADING",
            "baseAsset": "ETH",
            "quoteAsset": "BTC",
            "isSpotTradingAllowed": true,
            "filters": [
                {
                    "filterType": "PRICE_FILTER",
                    "minPrice": "0.00001000",
                    "maxPrice": "1000.00000000",
                    "tickSize": "0.00001000"
                },
                {
                    "filterType": "LOT_SIZE",
                    "minQty": "0.00010000",
                    "maxQty": "100000.00000000",
                    "stepSize": "0.00010000"
                },
                {
                    "filterType": "MIN_NOTIONAL",
                    "minNotional": "0.00010000",
                    "applyToMarket": true
                }
            ]
        }"#
    }

    fn fixture_halted() -> &'static str {
        r#"{
            "symbol": "OLDCOINUSDT",
            "status": "HALT",
            "baseAsset": "OLDCOIN",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": false,
            "filters": []
        }"#
    }

    #[test]
    fn parses_btcusdt_with_notional_filter() {
        let raw: RawSymbol = serde_json::from_str(fixture_btcusdt()).unwrap();
        assert_eq!(raw.symbol, "BTCUSDT");
        assert_eq!(raw.base_asset, "BTC");
        assert_eq!(raw.quote_asset, "USDT");
        assert!(raw.is_active_spot());

        let f = raw.parse_filters().unwrap();
        assert_eq!(f.min_qty, Fixed8::from_str("0.00001").unwrap());
        assert_eq!(f.step_size, Fixed8::from_str("0.00001").unwrap());
        assert_eq!(f.min_notional, Fixed8::from_str("5").unwrap());
        assert_eq!(f.tick_size, Fixed8::from_str("0.01").unwrap());
    }

    #[test]
    fn parses_legacy_min_notional_filter() {
        let raw: RawSymbol = serde_json::from_str(fixture_legacy_min_notional()).unwrap();
        let f = raw.parse_filters().unwrap();
        assert_eq!(f.min_notional, Fixed8::from_str("0.0001").unwrap());
    }

    #[test]
    fn rejects_halted_symbol() {
        let raw: RawSymbol = serde_json::from_str(fixture_halted()).unwrap();
        assert!(!raw.is_active_spot());
    }

    #[test]
    fn fails_when_lot_size_missing() {
        let json = r#"{
            "symbol": "BAD",
            "status": "TRADING",
            "baseAsset": "BAD",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": true,
            "filters": [
                {"filterType": "PRICE_FILTER", "minPrice": "0.01", "maxPrice": "100", "tickSize": "0.01"},
                {"filterType": "NOTIONAL", "minNotional": "5"}
            ]
        }"#;
        let raw: RawSymbol = serde_json::from_str(json).unwrap();
        assert!(raw.parse_filters().is_err());
    }

    #[test]
    fn parses_full_exchange_info_envelope() {
        let json = format!(
            r#"{{"timezone":"UTC","serverTime":1715180400000,"symbols":[{},{}]}}"#,
            fixture_btcusdt(),
            fixture_legacy_min_notional()
        );
        let info: ExchangeInfo = serde_json::from_str(&json).unwrap();
        assert_eq!(info.symbols.len(), 2);
        assert_eq!(info.symbols[0].symbol, "BTCUSDT");
        assert_eq!(info.symbols[1].symbol, "ETHBTC");
    }

    #[test]
    fn unknown_filter_type_does_not_break_parse() {
        let json = r#"{
            "symbol": "X",
            "status": "TRADING",
            "baseAsset": "X",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": true,
            "filters": [
                {"filterType": "FUTURE_SOMETHING", "weirdField": "foo"},
                {"filterType": "LOT_SIZE", "minQty": "0.1", "maxQty": "100", "stepSize": "0.1"},
                {"filterType": "NOTIONAL", "minNotional": "1"},
                {"filterType": "PRICE_FILTER", "minPrice": "0.01", "maxPrice": "100", "tickSize": "0.01"}
            ]
        }"#;
        let raw: RawSymbol = serde_json::from_str(json).unwrap();
        assert!(raw.parse_filters().is_ok());
    }
}
