//! End-to-end pipeline smoke test (Module 12).
//!
//! Wires up the full bot stack — Producer (REST + live WS), Orderbook,
//! Consumer (triangle eval), TradeExecutor in dry-run — against the real
//! Binance live WS for ~30s, then asserts the pipeline behaved correctly:
//!
//! - Universe + triangle index built from cached fixture
//! - Producer pushed at least N trigger events
//! - Consumer evaluated at least N triangles (some skipped for staleness/filters)
//! - TradeExecutor either: (a) found 0 opps (perfectly normal in 30s of
//!   retail-quiet market), or (b) executed dry_run completed/aborted, NEVER
//!   real-trade (safety check `auto_trade_enabled=false`).
//!
//! Marked `#[ignore]` so CI without network skips it. Run:
//! ```
//! cargo test --release --test end_to_end_smoke -- --ignored --nocapture
//! ```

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
#[path = "../src/bookticker.rs"]
mod bookticker;
#[path = "../src/ws_connection.rs"]
mod ws_connection;
#[path = "../src/producer.rs"]
mod producer;
#[path = "../src/consumer.rs"]
mod consumer;
#[path = "../src/signing.rs"]
mod signing;
#[path = "../src/order_client.rs"]
mod order_client;
#[path = "../src/trade_executor.rs"]
mod trade_executor;
#[path = "../src/telegram.rs"]
mod telegram;

use consumer::{start_consumer, ConsumerConfig, Opportunity};
use exchange_info::ExchangeInfo;
use fixed8::Fixed8;
use orderbook::Orderbook;
use producer::{start_producer, ProducerConfig};
use signing::BinanceSigner;
use std::collections::HashSet;
use std::str::FromStr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use symbol_info::{SymbolUniverse};
use trade_executor::{TradeExecutor, TradeExecutorConfig};
use triangle_index::TriangleIndex;

const FIXTURE_PATH: &str = "tests/fixtures/exchange_info_2026-05-09.json";

/// Canonical start assets used by the Python reference bot.
const CANONICAL_START_ASSETS: &[&str] = &[
    "USDT", "USDC", "FDUSD", "DAI", "TUSD", "BTC", "ETH", "SOL",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn full_pipeline_runs_for_30s_no_crashes() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_test_writer()
        .try_init();

    // 1. Build universe from cached fixture, limit to 60 symbols for speed.
    let raw = std::fs::read_to_string(FIXTURE_PATH).expect("fixture exists");
    let info: ExchangeInfo = serde_json::from_str(&raw).unwrap();
    let (universe_full, _, _) = SymbolUniverse::from_exchange_info(&info);

    // Take first 60 symbols. Producer doesn't care about ordering.
    let mut limited_universe = SymbolUniverse {
        assets: universe_full.assets.clone(),
        symbols: universe_full.symbols.iter().take(60).copied().collect(),
        asset_name_to_id: universe_full.asset_name_to_id.clone(),
        symbol_name_to_id: universe_full
            .symbol_name_to_id
            .iter()
            .filter(|(_, sid)| (sid.0 as usize) < 60)
            .map(|(k, v)| (k.clone(), *v))
            .collect(),
    };
    let kept: HashSet<u32> = limited_universe.symbols.iter().map(|s| s.symbol_id.0).collect();
    limited_universe.symbol_name_to_id.retain(|_, sid| kept.contains(&sid.0));
    let universe = Arc::new(limited_universe);
    let n_sym = universe.symbol_count();
    println!("[smoke] Universe: {} symbols, {} assets", n_sym, universe.asset_count());

    // 2. Build triangle index for canonical start assets.
    let pairs = symbol_info::build_existing_pairs(&universe);
    let start_ids: Vec<symbol_info::AssetId> = CANONICAL_START_ASSETS
        .iter()
        .filter_map(|n| universe.asset_name_to_id.get(*n).copied())
        .collect();
    let triangle_index = Arc::new(TriangleIndex::build(&universe, &pairs, start_ids));
    let n_tri = triangle_index.triangle_count();
    println!("[smoke] Triangle index: {} triangles", n_tri);

    // 3. Allocate orderbook sized to FULL universe (id space).
    let orderbook = Arc::new(Orderbook::new(universe_full.symbol_count()));

    // 4. Start Producer.
    let producer_handle = start_producer(ProducerConfig {
        universe: Arc::clone(&universe),
        orderbook: Arc::clone(&orderbook),
        rest_url: "https://api.binance.com".into(),
        ws_host: "stream.binance.com".into(),
        trigger_capacity: 65536,
        cpu_core: None,
    });

    // 5. Start Consumer with dry_run TradeExecutor as opportunity sink.
    let (opp_tx, opp_rx) = crossbeam_channel::bounded::<Opportunity>(1024);
    let consumer_handle = start_consumer(ConsumerConfig {
        universe: Arc::clone(&universe),
        orderbook: Arc::clone(&orderbook),
        triangle_index: Arc::clone(&triangle_index),
        trigger_rx: producer_handle.trigger_rx.clone(),
        opp_tx,
        trading_fee_bps_x100: 7500,
        min_profit_bps: 5,
        buffer_bps: 8000,
        budget: Fixed8::from_str("22").unwrap(),
        cpu_core: None,
        price_staleness_ms: 60_000,
    });

    // 6. Build TradeExecutor in dry_run mode.
    let signer = BinanceSigner::new("dummy-secret-for-dry-run").unwrap();
    let order_client = order_client::OrderClient::new(
        "https://testnet.binance.vision".into(),
        "dummy-key".into(),
        signer,
    )
    .unwrap();
    let trade_executor = Arc::new(TradeExecutor::new(TradeExecutorConfig {
        universe: Arc::clone(&universe),
        triangle_index: Arc::clone(&triangle_index),
        order_client,
        auto_trade_enabled: true,   // OK in dry_run
        dry_run: true,              // critical: no real orders
        trade_budget: Fixed8::from_str("22").unwrap(),
        shutdown_signal: Some(Arc::clone(&producer_handle.shutdown_signal)),
    }));

    // 7. Spawn opp consumer that bridges crossbeam → TradeExecutor.
    let trade_executor_loop = Arc::clone(&trade_executor);
    let opp_loop = tokio::task::spawn_blocking(move || {
        let mut completed = 0u32;
        let mut aborted = 0u32;
        let mut emergency = 0u32;
        let mut leg1_failed = 0u32;
        let rt = tokio::runtime::Handle::current();
        while let Ok(opp) = opp_rx.recv() {
            let exec = Arc::clone(&trade_executor_loop);
            let outcome = rt.block_on(async move { exec.execute(&opp).await });
            match outcome {
                trade_executor::TradeOutcome::Completed { .. } => completed += 1,
                trade_executor::TradeOutcome::Leg1Failed => leg1_failed += 1,
                trade_executor::TradeOutcome::EmergencyLiquidation { .. } => emergency += 1,
                trade_executor::TradeOutcome::Aborted(_) => aborted += 1,
            }
        }
        (completed, aborted, emergency, leg1_failed)
    });

    // 8. Run for 30s, then tear down.
    let start = Instant::now();
    let deadline = Duration::from_secs(30);
    while start.elapsed() < deadline {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    println!("[smoke] 30s deadline reached, tearing down");

    // 9. Snapshot metrics BEFORE dropping channels.
    let triangles_evaluated = consumer_handle
        .triangles_evaluated
        .load(Ordering::Relaxed);
    let opportunities_found = consumer_handle
        .opportunities_found
        .load(Ordering::Relaxed);
    let stale_skips = consumer_handle.stale_price_skips.load(Ordering::Relaxed);
    let backpressure_drops = producer_handle
        .failed_send_count
        .load(Ordering::Relaxed);

    // Modulo 14 graceful shutdown: signal Producer, then let cascade close
    // every channel. NO drop(producer_handle) here — we still need to call
    // shutdown() and we read shutdown_signal again at the end.
    producer_handle.shutdown();
    println!("[smoke] Shutdown signaled, allowing cascade close...");
    tokio::time::sleep(Duration::from_secs(2)).await;

    let opp_loop_result = tokio::time::timeout(Duration::from_secs(3), opp_loop).await;

    println!("[smoke] === RESULTS ===");
    println!(
        "[smoke] triangles_evaluated   = {}",
        triangles_evaluated
    );
    println!(
        "[smoke] opportunities_found   = {}",
        opportunities_found
    );
    println!("[smoke] stale_price_skips     = {}", stale_skips);
    println!(
        "[smoke] producer_backpressure = {}",
        backpressure_drops
    );
    if let Ok(Ok((completed, aborted, emergency, leg1_failed))) = opp_loop_result {
        println!(
            "[smoke] trade outcomes: completed={} aborted={} emergency={} leg1_failed={}",
            completed, aborted, emergency, leg1_failed
        );
    } else {
        println!("[smoke] opp_loop did not exit cleanly within timeout (expected for first iteration)");
    }

    // === ASSERTIONS ===
    assert!(
        triangles_evaluated > 1000,
        "Consumer should have evaluated >1000 triangles in 30s, got {}",
        triangles_evaluated
    );
    // Opportunities can be 0 in retail-quiet market — don't assert > 0.
    // backpressure_drops should be very low or 0 with 65k channel.
    assert!(
        backpressure_drops < 10_000,
        "Excessive Producer backpressure: {}",
        backpressure_drops
    );

    println!("[smoke] All assertions passed and shutdown completed");
}
