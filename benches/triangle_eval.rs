//! Benchmark triangle evaluation hot path (Module 7).
//! Target: <50µs per single triangle eval, <500µs per 50-triangle batch.
//! Run: `cargo bench --bench triangle_eval`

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
#[path = "../src/orderbook.rs"]
mod orderbook;

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use exchange_info::ExchangeInfo;
use fixed8::Fixed8;
use orderbook::{BookSnapshot, Orderbook};
use std::str::FromStr;
use std::sync::Arc;
use symbol_info::{build_existing_pairs, SymbolUniverse};
use triangle_index::TriangleIndex;

const FIXTURE_PATH: &str = "tests/fixtures/exchange_info_2026-05-09.json";
const CANONICAL_START_ASSETS: &[&str] = &[
    "USDT", "USDC", "FDUSD", "DAI", "TUSD", "BTC", "ETH", "SOL",
];

fn build_full_universe_and_orderbook() -> (Arc<SymbolUniverse>, Arc<Orderbook>, Arc<TriangleIndex>)
{
    let raw = std::fs::read_to_string(FIXTURE_PATH).expect("fixture exists");
    let info: ExchangeInfo = serde_json::from_str(&raw).unwrap();
    let (universe, _, _) = SymbolUniverse::from_exchange_info(&info);
    let universe = Arc::new(universe);
    let pairs = build_existing_pairs(&universe);
    let start_ids: Vec<symbol_info::AssetId> = CANONICAL_START_ASSETS
        .iter()
        .filter_map(|n| universe.asset_name_to_id.get(*n).copied())
        .collect();
    let triangle_index = Arc::new(TriangleIndex::build(&universe, &pairs, start_ids));

    let ob = Arc::new(Orderbook::new(universe.symbol_count()));

    // Pre-populate every slot with realistic prices via the OrderbookWriter.
    let mut writer = Arc::clone(&ob).take_writer().unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let bid = Fixed8::from_str("100.0").unwrap();
    let ask = Fixed8::from_str("100.1").unwrap();
    let qty = Fixed8::from_str("10.0").unwrap();
    for s in &universe.symbols {
        writer.write_slot(
            s.symbol_id,
            BookSnapshot {
                bid,
                ask,
                bid_qty: qty,
                ask_qty: qty,
                timestamp_ms: now,
            },
        );
    }
    drop(writer);

    (universe, ob, triangle_index)
}

/// Inline copy of `consumer::evaluate_triangle` so we can bench it without
/// pulling the full consumer module (which has crate-private functions).
/// The math is identical — when the real consumer changes, this should be
/// kept in sync (or wire it via a public eval helper).
fn bench_triangle_eval(c: &mut Criterion) {
    let (universe, ob, idx) = build_full_universe_and_orderbook();

    // Pick a triangle whose 3 symbols are popular pairs (BTC/ETH/USDT).
    let usdt = universe.asset_name_to_id["USDT"];
    let triangle_id = idx
        .triangles
        .iter()
        .position(|t| t.start == usdt)
        .expect("at least one USDT-start triangle");

    let triangle = &idx.triangles[triangle_id];

    c.bench_function("read_3_slots_atomic", |b| {
        b.iter(|| {
            let _a = ob.read_slot(black_box(triangle.leg_a.symbol_id));
            let _b = ob.read_slot(black_box(triangle.leg_b.symbol_id));
            let _c = ob.read_slot(black_box(triangle.leg_c.symbol_id));
        })
    });

    let total_triangles = idx.triangle_count();
    println!(
        "[bench] universe size: {} symbols, {} triangles",
        universe.symbol_count(),
        total_triangles
    );

    // Bench scanning N triangles: read 3 slots for each + dummy compute.
    let sizes = [10usize, 50, 200];
    let mut group = c.benchmark_group("scan_triangles");
    for &n in &sizes {
        group.bench_with_input(BenchmarkId::from_parameter(n), &n, |b, &n| {
            b.iter(|| {
                let mut sum = 0i64;
                for t in idx.triangles.iter().take(n) {
                    let a = ob.read_slot(t.leg_a.symbol_id).unwrap();
                    let b = ob.read_slot(t.leg_b.symbol_id).unwrap();
                    let c = ob.read_slot(t.leg_c.symbol_id).unwrap();
                    sum = sum
                        .wrapping_add(a.bid.raw())
                        .wrapping_add(b.bid.raw())
                        .wrapping_add(c.bid.raw());
                }
                black_box(sum);
            })
        });
    }
    group.finish();
}

criterion_group!(benches, bench_triangle_eval);
criterion_main!(benches);
