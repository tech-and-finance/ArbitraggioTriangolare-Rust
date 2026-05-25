//! Triangle index — pre-computed at boot, indexed by `SymbolId` for cache-friendly
//! O(1) lookup during hot-path event_loop dispatch.
//!
//! ## Triangle definition
//!
//! A 3-leg arbitrage cycle starting and ending at `start_asset`:
//!   start_asset → asset_b → asset_c → start_asset
//!
//! Three trading pairs must exist on Binance (in either direction):
//!   pair_ab : (start, b) or (b, start)
//!   pair_bc : (b, c) or (c, b)
//!   pair_ca : (c, start) or (start, c)
//!
//! The bot's "buy/sell direction" per leg depends on which side of each pair
//! the trader is on. This is computed downstream during `simulate_trade`;
//! the triangle index only records the 3 `SymbolId`s.
//!
//! ## Storage
//!
//! - `Vec<Triangle>` flat — indexed by `TriangleId(u32)` for cache locality.
//! - `Vec<Vec<TriangleId>>` per-symbol → list of triangles touching that symbol.
//!   When a WS bookTicker update for a symbol arrives, hot path looks up
//!   `triangles_by_symbol[symbol_id.0]` to find affected triangles to re-evaluate.

use crate::symbol_info::{AssetId, SymbolId, SymbolUniverse};
use std::collections::HashMap;

/// Index into `TriangleIndex::triangles`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct TriangleId(pub u32);

/// Side of a single leg trade. Pre-computed at boot — hot path NEVER does
/// `if symbol.base == current_asset` runtime check.
///
/// On Binance every spot pair is listed in ONE direction (e.g. `BTCUSDT`
/// exists, `USDTBTC` doesn't). To trade in the inverse direction you BUY
/// instead of SELL.
///
/// - `Sell`: trading from Base → Quote (e.g. BTC → USDT on `BTCUSDT`).
///   Use bid price (= sell at the highest someone will pay).
/// - `Buy`:  trading from Quote → Base (e.g. USDT → BTC on `BTCUSDT`).
///   Use ask price (= buy at the lowest someone will sell).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Side {
    Buy,
    Sell,
}

/// One leg of a 3-leg triangle: which pair to trade + which side.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TriangleLeg {
    pub symbol_id: SymbolId,
    pub side: Side,
}

/// 3-leg cycle in execution order: start → b → c → start.
/// Each leg pre-computed with `Side` to eliminate any runtime branching
/// during hot-path evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Triangle {
    pub start: AssetId,
    pub b: AssetId,
    pub c: AssetId,
    pub leg_a: TriangleLeg, // start → b
    pub leg_b: TriangleLeg, // b → c
    pub leg_c: TriangleLeg, // c → start
}

#[derive(Debug, Clone)]
pub struct TriangleIndex {
    /// Flat array of all triangles. Indexed by TriangleId.
    pub triangles: Vec<Triangle>,
    /// `triangles_by_symbol[symbol_id.0 as usize]` → triangle ids that include this symbol.
    /// Populated for ALL symbols in the universe (empty Vec if none).
    pub triangles_by_symbol: Vec<Vec<TriangleId>>,
    /// Distinct start-assets across all triangles (e.g. {USDT, USDC, BTC, ETH}).
    pub start_assets: Vec<AssetId>,
}

impl TriangleIndex {
    /// Build the full triangle index given a `SymbolUniverse` and the set of
    /// `start_assets` (AssetIds of currencies from which we want to start cycles,
    /// typically stablecoins + majors).
    ///
    /// Algorithm: for each ordered triple `(start, b, c)` of distinct assets,
    /// emit a triangle iff all 3 required pairs exist on Binance (in either
    /// direction). De-duplicates: each unordered triangle `{start, b, c}` is
    /// counted at most once per start_asset (i.e. `start→b→c→start` and
    /// `start→c→b→start` are 2 distinct triangles — as the Python reference
    /// does, since the rates and direction differ).
    pub fn build(
        universe: &SymbolUniverse,
        existing_pairs: &HashMap<(AssetId, AssetId), SymbolId>,
        start_assets: Vec<AssetId>,
    ) -> Self {
        let asset_count = universe.asset_count();
        let symbol_count = universe.symbol_count();

        // Resolve a direction `from → to`:
        //  - if (from, to) listed: we're SELLING base for quote at this pair → Sell
        //  - if (to, from) listed: we're BUYING base with quote at this pair → Buy
        //  - else: pair doesn't exist
        // On Binance the HashMap is keyed by (base, quote), so:
        //  pair_for(base, quote) finds the Sell-direction record.
        let leg_for = |from: AssetId, to: AssetId| -> Option<TriangleLeg> {
            if let Some(&sid) = existing_pairs.get(&(from, to)) {
                Some(TriangleLeg {
                    symbol_id: sid,
                    side: Side::Sell,
                })
            } else if let Some(&sid) = existing_pairs.get(&(to, from)) {
                Some(TriangleLeg {
                    symbol_id: sid,
                    side: Side::Buy,
                })
            } else {
                None
            }
        };

        let mut triangles: Vec<Triangle> = Vec::new();

        // TODO(Modulo 13): per high-asset-count exchanges (theoretical >5000 assets)
        // build adjacency list `Vec<Vec<(AssetId, SymbolId)>>` and iterate only
        // over actual neighbors. Boot time would drop from O(S·A²) to O(S·d²)
        // where d ≈ 15 (avg degree). Currently O(8·600²) ≈ 100ms is acceptable.
        for &start in &start_assets {
            for b_idx in 0..asset_count as u32 {
                let b = AssetId(b_idx);
                if b == start {
                    continue;
                }
                let leg_a = match leg_for(start, b) {
                    Some(l) => l,
                    None => continue,
                };
                for c_idx in 0..asset_count as u32 {
                    let c = AssetId(c_idx);
                    if c == start || c == b {
                        continue;
                    }
                    let leg_b = match leg_for(b, c) {
                        Some(l) => l,
                        None => continue,
                    };
                    let leg_c = match leg_for(c, start) {
                        Some(l) => l,
                        None => continue,
                    };
                    triangles.push(Triangle {
                        start,
                        b,
                        c,
                        leg_a,
                        leg_b,
                        leg_c,
                    });
                }
            }
        }

        // Per-symbol fanout for hot-path event_loop dispatch.
        // TODO(Modulo 13): convert to flat CSR (Compressed Sparse Row) layout
        // for hot-path cache friendliness:
        //   all_ids: Vec<TriangleId>     // all triangle ids contiguous
        //   offsets: Vec<u32>             // offsets[symbol] = start in all_ids
        //   counts:  Vec<u32>             // counts[symbol] = # triangles
        // Eliminates pointer-chasing per WS update.
        let mut triangles_by_symbol: Vec<Vec<TriangleId>> = vec![Vec::new(); symbol_count];
        for (idx, t) in triangles.iter().enumerate() {
            let tid = TriangleId(idx as u32);
            triangles_by_symbol[t.leg_a.symbol_id.0 as usize].push(tid);
            triangles_by_symbol[t.leg_b.symbol_id.0 as usize].push(tid);
            triangles_by_symbol[t.leg_c.symbol_id.0 as usize].push(tid);
        }

        TriangleIndex {
            triangles,
            triangles_by_symbol,
            start_assets,
        }
    }

    pub fn triangle_count(&self) -> usize {
        self.triangles.len()
    }

    pub fn triangles_for_symbol(&self, symbol_id: SymbolId) -> &[TriangleId] {
        &self.triangles_by_symbol[symbol_id.0 as usize]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exchange_info::ExchangeInfo;
    use crate::symbol_info::{build_existing_pairs, SymbolUniverse};

    fn build_universe_with_pairs(pairs: &[(&str, &str, &str)]) -> SymbolUniverse {
        // Build a fake ExchangeInfo with the given (symbol, base, quote) tuples.
        let symbols_json: Vec<String> = pairs
            .iter()
            .map(|(sym, base, quote)| {
                format!(
                    r#"{{"symbol":"{}","status":"TRADING","baseAsset":"{}","quoteAsset":"{}",
                       "isSpotTradingAllowed":true,
                       "filters":[
                           {{"filterType":"PRICE_FILTER","minPrice":"0.01","maxPrice":"1000000","tickSize":"0.01"}},
                           {{"filterType":"LOT_SIZE","minQty":"0.00001","maxQty":"9000","stepSize":"0.00001"}},
                           {{"filterType":"NOTIONAL","minNotional":"5"}}
                       ]
                    }}"#,
                    sym, base, quote
                )
            })
            .collect();
        let json = format!(
            r#"{{"timezone":"UTC","serverTime":1,"symbols":[{}]}}"#,
            symbols_json.join(",")
        );
        let info: ExchangeInfo = serde_json::from_str(&json).unwrap();
        let (universe, _, _) = SymbolUniverse::from_exchange_info(&info);
        universe
    }

    #[test]
    fn single_triangle_btc_eth_usdt() {
        // BTCUSDT, ETHUSDT, ETHBTC → cycle USDT→BTC→ETH→USDT (and reverse)
        let universe = build_universe_with_pairs(&[
            ("BTCUSDT", "BTC", "USDT"),
            ("ETHUSDT", "ETH", "USDT"),
            ("ETHBTC", "ETH", "BTC"),
        ]);
        let pairs = build_existing_pairs(&universe);

        let usdt = universe.asset_name_to_id["USDT"];
        let btc = universe.asset_name_to_id["BTC"];
        let eth = universe.asset_name_to_id["ETH"];
        let index = TriangleIndex::build(&universe, &pairs, vec![usdt]);

        // USDT→BTC→ETH→USDT  AND  USDT→ETH→BTC→USDT  → 2 triangles
        assert_eq!(index.triangle_count(), 2);
        let starts: Vec<_> = index.triangles.iter().map(|t| t.start).collect();
        assert!(starts.iter().all(|&s| s == usdt));
        let middles: Vec<_> = index.triangles.iter().map(|t| (t.b, t.c)).collect();
        assert!(middles.contains(&(btc, eth)));
        assert!(middles.contains(&(eth, btc)));
    }

    #[test]
    fn no_triangle_when_pair_missing() {
        // ETH lacks any quote-pair to USDT → no triangle starting from USDT through ETH.
        let universe = build_universe_with_pairs(&[
            ("BTCUSDT", "BTC", "USDT"),
            ("ETHBTC", "ETH", "BTC"),
        ]);
        let pairs = build_existing_pairs(&universe);
        let usdt = universe.asset_name_to_id["USDT"];
        let index = TriangleIndex::build(&universe, &pairs, vec![usdt]);
        assert_eq!(index.triangle_count(), 0);
    }

    #[test]
    fn triangles_by_symbol_correctly_populated() {
        let universe = build_universe_with_pairs(&[
            ("BTCUSDT", "BTC", "USDT"),
            ("ETHUSDT", "ETH", "USDT"),
            ("ETHBTC", "ETH", "BTC"),
        ]);
        let pairs = build_existing_pairs(&universe);
        let usdt = universe.asset_name_to_id["USDT"];
        let index = TriangleIndex::build(&universe, &pairs, vec![usdt]);

        // Each of the 3 symbols should appear in 2 triangles
        // (since each triangle uses all 3 symbols, and there are 2 triangles).
        let btcusdt = universe.lookup_symbol("BTCUSDT").unwrap().symbol_id;
        let ethusdt = universe.lookup_symbol("ETHUSDT").unwrap().symbol_id;
        let ethbtc = universe.lookup_symbol("ETHBTC").unwrap().symbol_id;
        assert_eq!(index.triangles_for_symbol(btcusdt).len(), 2);
        assert_eq!(index.triangles_for_symbol(ethusdt).len(), 2);
        assert_eq!(index.triangles_for_symbol(ethbtc).len(), 2);
    }

    #[test]
    fn side_detection_correct_for_btc_eth_usdt_cycle() {
        // CRITICAL: validates the BUY/SELL pre-computation. Without this,
        // hot path would need a runtime branch per leg.
        let universe = build_universe_with_pairs(&[
            ("BTCUSDT", "BTC", "USDT"), // base=BTC quote=USDT
            ("ETHUSDT", "ETH", "USDT"),
            ("ETHBTC", "ETH", "BTC"), // base=ETH quote=BTC
        ]);
        let pairs = build_existing_pairs(&universe);
        let usdt = universe.asset_name_to_id["USDT"];
        let btc = universe.asset_name_to_id["BTC"];
        let eth = universe.asset_name_to_id["ETH"];
        let index = TriangleIndex::build(&universe, &pairs, vec![usdt]);

        // Cycle USDT→BTC→ETH→USDT:
        //   leg_a (USDT→BTC) on BTCUSDT (base=BTC, quote=USDT) → buying BTC
        //         with USDT → Side::Buy
        //   leg_b (BTC→ETH) on ETHBTC (base=ETH, quote=BTC) → buying ETH
        //         with BTC → Side::Buy
        //   leg_c (ETH→USDT) on ETHUSDT (base=ETH, quote=USDT) → selling ETH
        //         for USDT → Side::Sell
        let cycle_btc_first = index
            .triangles
            .iter()
            .find(|t| t.start == usdt && t.b == btc && t.c == eth)
            .expect("USDT→BTC→ETH→USDT must be in the index");
        assert_eq!(cycle_btc_first.leg_a.side, Side::Buy, "USDT→BTC = Buy on BTCUSDT");
        assert_eq!(cycle_btc_first.leg_b.side, Side::Buy, "BTC→ETH = Buy on ETHBTC");
        assert_eq!(cycle_btc_first.leg_c.side, Side::Sell, "ETH→USDT = Sell on ETHUSDT");

        // Reverse cycle USDT→ETH→BTC→USDT:
        //   leg_a (USDT→ETH) on ETHUSDT → Buy
        //   leg_b (ETH→BTC) on ETHBTC (base=ETH, quote=BTC) → SELL ETH for BTC
        //   leg_c (BTC→USDT) on BTCUSDT → SELL BTC for USDT
        let cycle_eth_first = index
            .triangles
            .iter()
            .find(|t| t.start == usdt && t.b == eth && t.c == btc)
            .expect("USDT→ETH→BTC→USDT must be in the index");
        assert_eq!(cycle_eth_first.leg_a.side, Side::Buy);
        assert_eq!(cycle_eth_first.leg_b.side, Side::Sell);
        assert_eq!(cycle_eth_first.leg_c.side, Side::Sell);
    }

    #[test]
    fn excludes_halted_symbol_from_triangles() {
        // Triangle USDT-ETH-BTC needs ETHBTC; if ETHBTC is HALTED, no triangle.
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
                    "symbol":"ETHBTC","status":"HALT","baseAsset":"ETH","quoteAsset":"BTC",
                    "isSpotTradingAllowed":false,
                    "filters":[]
                }
            ]
        }"#;
        let info: ExchangeInfo = serde_json::from_str(json).unwrap();
        let (uni, _, _) = SymbolUniverse::from_exchange_info(&info);
        let pairs = build_existing_pairs(&uni);
        let usdt = uni.asset_name_to_id["USDT"];
        let index = TriangleIndex::build(&uni, &pairs, vec![usdt]);
        // ETHBTC excluded → no triangle USDT-BTC-ETH-USDT possible (leg_b missing)
        assert_eq!(index.triangle_count(), 0);
    }

    #[test]
    fn case_sensitive_asset_names_distinguish_sol_from_solo() {
        // SOLO is a different asset from SOL. Interning must not confuse them.
        let universe = build_universe_with_pairs(&[
            ("SOLUSDT", "SOL", "USDT"),
            ("SOLOUSDT", "SOLO", "USDT"),
        ]);
        let sol = universe.asset_name_to_id["SOL"];
        let solo = universe.asset_name_to_id["SOLO"];
        assert_ne!(sol, solo, "SOL and SOLO must be distinct AssetIds");
        assert_eq!(universe.assets[sol.0 as usize], "SOL");
        assert_eq!(universe.assets[solo.0 as usize], "SOLO");
    }

    #[test]
    fn triangles_by_symbol_invariant_sum_equals_3x_triangles() {
        // Invariant: every triangle contributes to exactly 3 entries in
        // triangles_by_symbol (one per leg). So sum of lengths = 3 * #triangles.
        let universe = build_universe_with_pairs(&[
            ("BTCUSDT", "BTC", "USDT"),
            ("ETHUSDT", "ETH", "USDT"),
            ("ETHBTC", "ETH", "BTC"),
            ("SOLUSDT", "SOL", "USDT"),
            ("SOLBTC", "SOL", "BTC"),
            ("SOLETH", "SOL", "ETH"),
        ]);
        let pairs = build_existing_pairs(&universe);
        let usdt = universe.asset_name_to_id["USDT"];
        let index = TriangleIndex::build(&universe, &pairs, vec![usdt]);

        let total_fanout: usize = index
            .triangles_by_symbol
            .iter()
            .map(|v| v.len())
            .sum();
        assert_eq!(total_fanout, 3 * index.triangle_count());
    }

    #[test]
    fn multiple_start_assets() {
        // 4 assets, 6 pairs → all permutations of 3 → 6 triangles per start asset
        // start={USDT, BTC} → 12 triangles total (some overlapping conceptually but
        // distinct in execution direction)
        let universe = build_universe_with_pairs(&[
            ("BTCUSDT", "BTC", "USDT"),
            ("ETHUSDT", "ETH", "USDT"),
            ("ETHBTC", "ETH", "BTC"),
            ("SOLUSDT", "SOL", "USDT"),
            ("SOLBTC", "SOL", "BTC"),
            ("SOLETH", "SOL", "ETH"),
        ]);
        let pairs = build_existing_pairs(&universe);
        let usdt = universe.asset_name_to_id["USDT"];
        let btc = universe.asset_name_to_id["BTC"];

        let index_usdt = TriangleIndex::build(&universe, &pairs, vec![usdt]);
        // Permutations of (BTC, ETH, SOL) as (b, c) starting from USDT = 3*2 = 6
        assert_eq!(index_usdt.triangle_count(), 6);

        let index_both = TriangleIndex::build(&universe, &pairs, vec![usdt, btc]);
        // 6 from USDT + 6 from BTC = 12
        assert_eq!(index_both.triangle_count(), 12);
    }
}
