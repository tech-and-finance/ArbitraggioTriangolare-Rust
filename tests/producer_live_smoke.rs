//! Integration test: spawn the real Producer thread against live Binance.
//!
//! Exercises the full Module 6 pipeline:
//!  - REST resync at boot
//!  - WS connection
//!  - Symbol → SymbolId resolution
//!  - Orderbook write
//!  - Trigger fan-out via crossbeam channel
//!
//! Marked `#[ignore]` so CI without network access doesn't fail.
//! Run with:
//! ```
//! cargo test --release --test producer_live_smoke -- --ignored --nocapture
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

use exchange_info::ExchangeInfo;
use orderbook::Orderbook;
use producer::{start_producer, ProducerConfig};
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use symbol_info::SymbolUniverse;

const FIXTURE_PATH: &str = "tests/fixtures/exchange_info_2026-05-09.json";

#[test]
#[ignore]
fn live_producer_writes_orderbook_via_rest_and_ws() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,producer=debug")),
        )
        .with_test_writer()
        .try_init();

    // 1. Build SymbolUniverse from cached fixture (offline-bootstrap).
    let raw = std::fs::read_to_string(FIXTURE_PATH).expect("fixture exists");
    let info: ExchangeInfo = serde_json::from_str(&raw).unwrap();
    let (universe_full, _, _) = SymbolUniverse::from_exchange_info(&info);

    // To keep this smoke test under 1024-stream cap and finish fast, take only
    // the first ~50 symbols. Producer logic doesn't care about size.
    let mut limited_universe = SymbolUniverse {
        assets: universe_full.assets.clone(),
        symbols: universe_full.symbols.iter().take(50).copied().collect(),
        asset_name_to_id: universe_full.asset_name_to_id.clone(),
        symbol_name_to_id: universe_full
            .symbol_name_to_id
            .iter()
            .filter(|(_, sid)| (sid.0 as usize) < 50)
            .map(|(k, v)| (k.clone(), *v))
            .collect(),
    };
    // Re-key symbol_name_to_id pruned to limited symbols set.
    let kept_ids: HashSet<u32> = limited_universe
        .symbols
        .iter()
        .map(|s| s.symbol_id.0)
        .collect();
    limited_universe.symbol_name_to_id.retain(|_, sid| kept_ids.contains(&sid.0));
    let universe = Arc::new(limited_universe);
    let n_symbols = universe.symbol_count();
    println!("Producer test universe: {} symbols", n_symbols);

    // 2. Allocate orderbook sized to FULL universe (id space) so write_slot
    //    indices remain valid.
    let orderbook = Arc::new(Orderbook::new(universe_full.symbol_count()));

    // 3. Start producer.
    let cfg = ProducerConfig {
        universe: Arc::clone(&universe),
        orderbook: Arc::clone(&orderbook),
        rest_url: "https://api.binance.com".into(),
        ws_host: "stream.binance.com".into(),
        trigger_capacity: 1024,
        cpu_core: None, // no pinning in test
    };
    let handle = start_producer(cfg);

    // 4. Drain triggers for up to 30s. Wait at least 10s before allowing the
    //    early-exit, to ensure the REST resync (~17MB JSON) has completed
    //    BEFORE we check orderbook coverage.
    let start = Instant::now();
    let deadline = Duration::from_secs(30);
    let min_wait = Duration::from_secs(10);
    let mut triggers_seen: HashSet<u32> = HashSet::new();
    let mut total_received = 0usize;

    while start.elapsed() < deadline {
        match handle.trigger_rx.recv_timeout(Duration::from_secs(2)) {
            Ok(sid) => {
                triggers_seen.insert(sid.0);
                total_received += 1;
                if start.elapsed() >= min_wait
                    && triggers_seen.len() >= 10
                    && total_received >= 30
                {
                    break;
                }
            }
            Err(_) => continue,
        }
    }

    let elapsed = start.elapsed();
    println!(
        "Producer received {} triggers ({} distinct symbols) in {}ms",
        total_received,
        triggers_seen.len(),
        elapsed.as_millis()
    );

    // 5. Validate: at least some orderbook slots have been written.
    let mut populated = 0usize;
    for s in &universe.symbols {
        if orderbook.read_slot(s.symbol_id).is_some() {
            populated += 1;
        }
    }
    println!(
        "Orderbook populated: {} / {} symbols",
        populated, n_symbols
    );

    assert!(
        populated >= n_symbols / 2,
        "expected >=50% orderbook coverage from REST resync, got {}/{}",
        populated,
        n_symbols
    );
    assert!(
        total_received >= 10,
        "expected >=10 triggers from WS in 30s, got {}",
        total_received
    );

    // 6. Backpressure counter sanity (test channel is large enough → 0 drops).
    let drops = handle.failed_send_count.load(Ordering::Relaxed);
    println!("Backpressure drops: {}", drops);

    // Drop sender end of trigger channel to signal Producer to exit cleanly.
    drop(handle.trigger_rx);
    // We won't wait for join here — Producer thread tolerates abrupt drop.
    // (Full graceful shutdown will be added in Module 14 deploy automation.)
}
