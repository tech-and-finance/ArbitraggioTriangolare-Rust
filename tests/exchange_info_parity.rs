//! Integration test: validate Module 3 (exchange_info + symbol_info + triangle_index)
//! against a live Binance `/api/v3/exchangeInfo` snapshot.
//!
//! Banco di prova in produzione: l'utente ha ribadito che "il banco di prova
//! di qualunque sw è la produzione". Questo test usa uno snapshot reale di
//! exchangeInfo (commit-tracked in `tests/fixtures/`) per validare:
//!
//! 1. Lo schema JSON Binance reale parsa senza errori (vs. solo fixture cherry-picked
//!    nei unit test)
//! 2. Il count finale di triangles matcha la reference Python
//!    (445 unique assets, 5196 triangles per start_assets canonici, ~1300 symbols spot)
//! 3. La build completa (parse → universe → existing_pairs → triangle_index)
//!    completa in <500ms su un laptop standard
//!
//! Per refresh dello snapshot:
//! ```
//! curl -sS "https://api.binance.com/api/v3/exchangeInfo" \
//!   -o tests/fixtures/exchange_info_YYYY-MM-DD.json
//! ```
//! E aggiorna il path nel test sotto.

use std::time::Instant;

// We have to re-import via path because integration tests run as a separate
// crate that links to the binary as a library. Since this crate is a binary
// with `bin "arbitraggio-triangolare-rust"`, we re-include the modules under
// test directly via #[path]. This is a known Rust limitation for binary crates
// that don't expose a lib.rs.
#[path = "../src/error.rs"]
mod error;
#[path = "../src/fixed8.rs"]
mod fixed8;
#[path = "../src/exchange_info.rs"]
mod exchange_info;
#[path = "../src/symbol_info.rs"]
mod symbol_info;
#[path = "../src/triangle_index.rs"]
mod triangle_index;

use exchange_info::ExchangeInfo;
use symbol_info::{build_existing_pairs, AssetId, SymbolUniverse};
use triangle_index::TriangleIndex;

const FIXTURE_PATH: &str = "tests/fixtures/exchange_info_2026-05-09.json";

/// Canonical start assets used by the Python reference bot.
/// Matches `STARTING_ASSETS` constant in the Python codebase.
const CANONICAL_START_ASSETS: &[&str] = &[
    "USDT", "USDC", "FDUSD", "DAI", "TUSD", "BTC", "ETH", "SOL",
];

#[test]
fn live_snapshot_parses_without_errors() {
    let raw = std::fs::read_to_string(FIXTURE_PATH)
        .expect("snapshot file must exist; run curl /api/v3/exchangeInfo first");

    let info: ExchangeInfo = serde_json::from_str(&raw)
        .expect("snapshot must be parseable as Binance ExchangeInfo schema");

    // Live snapshot has thousands of symbols. Sanity check.
    assert!(
        info.symbols.len() > 1000,
        "expected >1000 symbols in snapshot, got {}",
        info.symbols.len()
    );
}

#[test]
fn live_snapshot_yields_445_unique_assets() {
    let raw = std::fs::read_to_string(FIXTURE_PATH).unwrap();
    let info: ExchangeInfo = serde_json::from_str(&raw).unwrap();
    let (universe, _, _) = SymbolUniverse::from_exchange_info(&info);

    // Python reference (production run 2026-05-08): 445 unique currencies.
    // The Binance universe shifts daily; allow ±5% drift.
    let count = universe.asset_count();
    assert!(
        (425..=475).contains(&count),
        "expected ~445 assets (Python ref), got {}. \
         Drift >5% suggests fixture is stale OR Binance added/removed many pairs.",
        count
    );
}

#[test]
fn live_snapshot_yields_canonical_5196_triangles() {
    let raw = std::fs::read_to_string(FIXTURE_PATH).unwrap();
    let info: ExchangeInfo = serde_json::from_str(&raw).unwrap();
    let (universe, _, _) = SymbolUniverse::from_exchange_info(&info);
    let pairs = build_existing_pairs(&universe);

    // Resolve canonical start_assets to AssetId (some may not exist in universe
    // if Binance delisted them — be tolerant).
    let start_ids: Vec<AssetId> = CANONICAL_START_ASSETS
        .iter()
        .filter_map(|name| universe.asset_name_to_id.get(*name).copied())
        .collect();
    assert!(
        start_ids.len() >= 6,
        "expected at least 6 canonical start assets present, found {}",
        start_ids.len()
    );

    let index = TriangleIndex::build(&universe, &pairs, start_ids);
    let count = index.triangle_count();

    // Python reference: 5,196 triangles. Allow ±10% for daily Binance churn.
    assert!(
        (4675..=5715).contains(&count),
        "expected ~5196 triangles (Python ref), got {}. \
         Drift >10% suggests algo divergence from Python reference.",
        count
    );
}

#[test]
fn live_snapshot_build_completes_under_500ms() {
    let raw = std::fs::read_to_string(FIXTURE_PATH).unwrap();
    let start = Instant::now();
    let info: ExchangeInfo = serde_json::from_str(&raw).unwrap();
    let (universe, _, _) = SymbolUniverse::from_exchange_info(&info);
    let pairs = build_existing_pairs(&universe);
    let start_ids: Vec<AssetId> = CANONICAL_START_ASSETS
        .iter()
        .filter_map(|name| universe.asset_name_to_id.get(*name).copied())
        .collect();
    let _index = TriangleIndex::build(&universe, &pairs, start_ids);
    let elapsed = start.elapsed();

    // Boot is one-time. Limit 2s in DEBUG (cargo test default profile is debug,
    // ~5-10x slower than release). Release profile measured ~80-150ms locally,
    // well within the 500ms target documented in PORTING-PLAN.md.
    // Python reference takes 2-5s (incl. REST roundtrip), Rust must beat it.
    let limit_ms = if cfg!(debug_assertions) { 2000 } else { 500 };
    assert!(
        elapsed.as_millis() < limit_ms,
        "boot pipeline took {}ms (limit {}ms in {} mode). Triangle index \
         build needs optimization (suggested: adjacency list, Gemini Modulo 3 fix).",
        elapsed.as_millis(),
        limit_ms,
        if cfg!(debug_assertions) { "debug" } else { "release" }
    );

    println!(
        "Module 3 boot pipeline: {}ms in {} mode",
        elapsed.as_millis(),
        if cfg!(debug_assertions) { "debug" } else { "release" }
    );
}

#[test]
fn triangle_invariant_each_triangle_uses_3_distinct_symbols() {
    let raw = std::fs::read_to_string(FIXTURE_PATH).unwrap();
    let info: ExchangeInfo = serde_json::from_str(&raw).unwrap();
    let (universe, _, _) = SymbolUniverse::from_exchange_info(&info);
    let pairs = build_existing_pairs(&universe);
    let start_ids: Vec<AssetId> = CANONICAL_START_ASSETS
        .iter()
        .filter_map(|name| universe.asset_name_to_id.get(*name).copied())
        .collect();
    let index = TriangleIndex::build(&universe, &pairs, start_ids);

    // Each triangle must reference 3 distinct symbols (no degenerate cycle).
    for (i, t) in index.triangles.iter().enumerate() {
        assert_ne!(t.leg_a.symbol_id, t.leg_b.symbol_id, "triangle {}: leg_a == leg_b", i);
        assert_ne!(t.leg_b.symbol_id, t.leg_c.symbol_id, "triangle {}: leg_b == leg_c", i);
        assert_ne!(t.leg_a.symbol_id, t.leg_c.symbol_id, "triangle {}: leg_a == leg_c", i);
        assert_ne!(t.start, t.b, "triangle {}: start == b", i);
        assert_ne!(t.b, t.c, "triangle {}: b == c", i);
        assert_ne!(t.start, t.c, "triangle {}: start == c", i);
    }
}
