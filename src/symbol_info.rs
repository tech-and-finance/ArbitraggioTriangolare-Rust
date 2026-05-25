//! Compact `SymbolInfo` struct + builder from Binance exchangeInfo.
//!
//! At boot we fetch exchangeInfo, filter active spot symbols, intern asset names
//! into a `Vec<&str>` indexed by `AssetId(u32)`, and build a `Vec<SymbolInfo>`
//! indexed by `SymbolId(u32)`. After boot, hot path uses ONLY `u32` ids — no
//! string lookups, no HashMap, no allocation.

use crate::error::AppResult;
use crate::exchange_info::{ExchangeInfo, ParsedFilters};
use crate::fixed8::Fixed8;
use std::collections::HashMap;

/// Index into `SymbolUniverse::assets`. Asset = "BTC", "USDT", "NOT", etc.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct AssetId(pub u32);

/// Index into `SymbolUniverse::symbols`. Symbol = trading pair "BTCUSDT".
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct SymbolId(pub u32);

/// One trading pair, 100% u32-indexed for cache-friendly hot path access.
#[derive(Debug, Clone, Copy)]
pub struct SymbolInfo {
    pub symbol_id: SymbolId,
    pub base: AssetId,
    pub quote: AssetId,
    pub min_qty: Fixed8,
    pub step_size: Fixed8,
    pub min_notional: Fixed8,
    pub tick_size: Fixed8,
}

/// Boot-time-built universe of all active spot symbols + asset name interning.
///
/// All hot-path code references `AssetId` and `SymbolId`, never strings. The
/// `name_to_*` maps are present only for boot/diagnostics/logging.
#[derive(Debug, Clone)]
pub struct SymbolUniverse {
    /// `assets[id.0 as usize]` → asset name, e.g. "BTC".
    pub assets: Vec<String>,
    /// `symbols[id.0 as usize]` → SymbolInfo.
    pub symbols: Vec<SymbolInfo>,

    /// String → id (used only at boot + ad-hoc diagnostics).
    pub asset_name_to_id: HashMap<String, AssetId>,
    pub symbol_name_to_id: HashMap<String, SymbolId>,
}

impl SymbolUniverse {
    /// Build universe from a raw `ExchangeInfo`. Filters out non-trading symbols
    /// and symbols whose filters are invalid.
    ///
    /// Returns: universe + `(skipped_inactive, skipped_invalid_filters)` counts.
    pub fn from_exchange_info(info: &ExchangeInfo) -> (Self, usize, usize) {
        let mut universe = SymbolUniverse {
            assets: Vec::new(),
            symbols: Vec::new(),
            asset_name_to_id: HashMap::new(),
            symbol_name_to_id: HashMap::new(),
        };

        let mut skipped_inactive = 0usize;
        let mut skipped_invalid = 0usize;

        for raw in &info.symbols {
            if !raw.is_active_spot() {
                skipped_inactive += 1;
                continue;
            }
            let parsed: ParsedFilters = match raw.parse_filters() {
                Ok(p) => p,
                Err(_e) => {
                    skipped_invalid += 1;
                    continue;
                }
            };

            let base_id = universe.intern_asset(&raw.base_asset);
            let quote_id = universe.intern_asset(&raw.quote_asset);
            let symbol_id = SymbolId(universe.symbols.len() as u32);

            universe.symbols.push(SymbolInfo {
                symbol_id,
                base: base_id,
                quote: quote_id,
                min_qty: parsed.min_qty,
                step_size: parsed.step_size,
                min_notional: parsed.min_notional,
                tick_size: parsed.tick_size,
            });
            universe
                .symbol_name_to_id
                .insert(raw.symbol.clone(), symbol_id);
        }

        (universe, skipped_inactive, skipped_invalid)
    }

    fn intern_asset(&mut self, name: &str) -> AssetId {
        if let Some(&id) = self.asset_name_to_id.get(name) {
            return id;
        }
        let id = AssetId(self.assets.len() as u32);
        self.assets.push(name.to_string());
        self.asset_name_to_id.insert(name.to_string(), id);
        id
    }

    /// Convenience: look up `SymbolInfo` by string symbol (boot/diagnostics).
    pub fn lookup_symbol(&self, name: &str) -> Option<&SymbolInfo> {
        self.symbol_name_to_id
            .get(name)
            .map(|id| &self.symbols[id.0 as usize])
    }

    /// Diagnostic counters.
    pub fn asset_count(&self) -> usize {
        self.assets.len()
    }
    pub fn symbol_count(&self) -> usize {
        self.symbols.len()
    }

    /// Linear scan for (base, quote) pair. O(N), call only from non-hot paths
    /// (boot, emergency liquidation). Returns None if no listed pair.
    pub fn find_pair(&self, base: AssetId, quote: AssetId) -> Option<SymbolId> {
        self.symbols
            .iter()
            .find(|s| s.base == base && s.quote == quote)
            .map(|s| s.symbol_id)
    }
}

/// Build the lookup `existing_pairs[base][quote] -> SymbolId` used during
/// triangle index construction. O(N) build, O(1) lookup.
pub fn build_existing_pairs(universe: &SymbolUniverse) -> HashMap<(AssetId, AssetId), SymbolId> {
    let mut map = HashMap::with_capacity(universe.symbols.len());
    for s in &universe.symbols {
        map.insert((s.base, s.quote), s.symbol_id);
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange_info::ExchangeInfo;

    fn fixture_three_pairs() -> ExchangeInfo {
        // BTCUSDT, ETHUSDT, ETHBTC — all TRADING + spot-allowed.
        let json = r#"{
            "timezone":"UTC","serverTime":1,"symbols":[
                {
                    "symbol":"BTCUSDT","status":"TRADING","baseAsset":"BTC","quoteAsset":"USDT",
                    "isSpotTradingAllowed":true,
                    "filters":[
                        {"filterType":"PRICE_FILTER","minPrice":"0.01","maxPrice":"1000000","tickSize":"0.01"},
                        {"filterType":"LOT_SIZE","minQty":"0.00001","maxQty":"9000","stepSize":"0.00001"},
                        {"filterType":"NOTIONAL","minNotional":"5"}
                    ]
                },
                {
                    "symbol":"ETHUSDT","status":"TRADING","baseAsset":"ETH","quoteAsset":"USDT",
                    "isSpotTradingAllowed":true,
                    "filters":[
                        {"filterType":"PRICE_FILTER","minPrice":"0.01","maxPrice":"1000000","tickSize":"0.01"},
                        {"filterType":"LOT_SIZE","minQty":"0.0001","maxQty":"100000","stepSize":"0.0001"},
                        {"filterType":"NOTIONAL","minNotional":"5"}
                    ]
                },
                {
                    "symbol":"ETHBTC","status":"TRADING","baseAsset":"ETH","quoteAsset":"BTC",
                    "isSpotTradingAllowed":true,
                    "filters":[
                        {"filterType":"PRICE_FILTER","minPrice":"0.00001","maxPrice":"1000","tickSize":"0.00001"},
                        {"filterType":"LOT_SIZE","minQty":"0.0001","maxQty":"100000","stepSize":"0.0001"},
                        {"filterType":"MIN_NOTIONAL","minNotional":"0.0001"}
                    ]
                },
                {
                    "symbol":"BADHALT","status":"HALT","baseAsset":"BAD","quoteAsset":"USDT",
                    "isSpotTradingAllowed":false,
                    "filters":[]
                }
            ]
        }"#;
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn builds_universe_skipping_inactive() {
        let info = fixture_three_pairs();
        let (uni, skipped_inactive, skipped_invalid) = SymbolUniverse::from_exchange_info(&info);
        assert_eq!(uni.symbol_count(), 3);
        assert_eq!(uni.asset_count(), 3); // BTC, USDT, ETH
        assert_eq!(skipped_inactive, 1);
        assert_eq!(skipped_invalid, 0);

        let usdt = uni.asset_name_to_id["USDT"];
        let btc = uni.asset_name_to_id["BTC"];
        let eth = uni.asset_name_to_id["ETH"];

        let btcusdt = uni.lookup_symbol("BTCUSDT").unwrap();
        assert_eq!(btcusdt.base, btc);
        assert_eq!(btcusdt.quote, usdt);
    }

    #[test]
    fn build_existing_pairs_indexes_correctly() {
        let info = fixture_three_pairs();
        let (uni, _, _) = SymbolUniverse::from_exchange_info(&info);
        let pairs = build_existing_pairs(&uni);

        let btc = uni.asset_name_to_id["BTC"];
        let usdt = uni.asset_name_to_id["USDT"];
        let eth = uni.asset_name_to_id["ETH"];

        assert!(pairs.contains_key(&(btc, usdt))); // BTCUSDT
        assert!(pairs.contains_key(&(eth, usdt))); // ETHUSDT
        assert!(pairs.contains_key(&(eth, btc))); // ETHBTC
        // Inverse pairs do NOT exist as listed symbols (we'd buy by inverting price)
        assert!(!pairs.contains_key(&(usdt, btc)));
    }
}
