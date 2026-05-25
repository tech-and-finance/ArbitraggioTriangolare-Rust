//! Integration test: open a real WebSocket to Binance combined-stream and
//! verify the connection layer end-to-end.
//!
//! Production banco di prova: parses real bookTicker frames (not fixtures),
//! validates parser robustness against the actual Binance schema in the wild.
//!
//! Skipped by default unless the test name is requested explicitly:
//! ```
//! cargo test --release --test ws_live_smoke -- --ignored
//! ```
//! (Marked `#[ignore]` so CI without network access doesn't fail.)

#[path = "../src/error.rs"]
mod error;
#[path = "../src/fixed8.rs"]
mod fixed8;
#[path = "../src/bookticker.rs"]
mod bookticker;
#[path = "../src/symbol_info.rs"]
mod symbol_info;
#[path = "../src/exchange_info.rs"]
mod exchange_info;
#[path = "../src/triangle_index.rs"]
mod triangle_index;
#[path = "../src/orderbook.rs"]
mod orderbook;
#[path = "../src/ws_connection.rs"]
mod ws_connection;

use bookticker::BookTickerUpdate;
use crossbeam_channel::{bounded, RecvTimeoutError};
use std::time::{Duration, Instant};
use ws_connection::{make_stream_id, run_websocket_loop};

// Multi-thread runtime is REQUIRED here: `crossbeam_channel::Receiver::recv_timeout`
// is a synchronous blocking call. On a single-thread tokio runtime it would
// block the only worker, starving the WS task spawned via `tokio::spawn`,
// causing 0 frames to be received forever (verified live binary works fine).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore]
async fn live_binance_ws_receives_real_bookticker_frames() {
    // Enable tracing output during this test so we can diagnose silent failures.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,ws_connection=debug")),
        )
        .with_test_writer()
        .try_init();

    // Subscribe to a handful of high-volume pairs; expect frames within seconds.
    let symbols = vec!["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"];
    let streams: Vec<String> = symbols.iter().map(|s| make_stream_id(s)).collect();

    let (tx, rx) = bounded::<BookTickerUpdate>(1024);
    let host = "stream.binance.com";

    // Spawn the WS loop as a background task; it runs until tx is dropped or
    // we abort the handle.
    let handle = tokio::spawn(async move {
        let _ = run_websocket_loop(host, streams, tx).await;
    });

    // Collect frames for up to 30s, abort once we have enough or hit limit.
    const TARGET_FRAMES: usize = 50;
    const DEADLINE_SECS: u64 = 30;

    let start = Instant::now();
    let mut received = Vec::with_capacity(TARGET_FRAMES);
    let deadline = Duration::from_secs(DEADLINE_SECS);

    while received.len() < TARGET_FRAMES && start.elapsed() < deadline {
        match rx.recv_timeout(Duration::from_secs(5)) {
            Ok(upd) => received.push(upd),
            Err(RecvTimeoutError::Timeout) => {
                // Loop and check deadline.
            }
            Err(RecvTimeoutError::Disconnected) => {
                panic!("WS task died before receiving enough frames");
            }
        }
    }

    handle.abort();
    let _ = handle.await;

    let elapsed_ms = start.elapsed().as_millis();
    println!(
        "Received {} frames in {}ms ({:.1} fps)",
        received.len(),
        elapsed_ms,
        received.len() as f64 / (elapsed_ms.max(1) as f64 / 1000.0)
    );

    assert!(
        received.len() >= TARGET_FRAMES,
        "expected >= {} frames in {}s, got {}. Probable causes: \
         WS connection failed, all 5 pairs went silent, or parser rejected real frames.",
        TARGET_FRAMES,
        DEADLINE_SECS,
        received.len()
    );

    // Validate every received frame has plausible fields.
    let valid_symbols: std::collections::HashSet<_> = symbols.iter().cloned().collect();
    for upd in &received {
        assert!(
            valid_symbols.contains(upd.symbol.as_str()),
            "received frame for unsubscribed symbol: {}",
            upd.symbol
        );
        assert!(upd.bid.is_positive(), "non-positive bid: {} on {}", upd.bid, upd.symbol);
        assert!(upd.ask.is_positive(), "non-positive ask: {} on {}", upd.ask, upd.symbol);
        assert!(
            upd.ask >= upd.bid,
            "ask < bid (crossed book) on {}: bid={} ask={}",
            upd.symbol,
            upd.bid,
            upd.ask
        );
        assert!(
            upd.bid_qty.is_positive() && upd.ask_qty.is_positive(),
            "zero qty on {}: bid_qty={} ask_qty={}",
            upd.symbol,
            upd.bid_qty,
            upd.ask_qty
        );
    }

    // Per-symbol monotonic update_id check (sanity).
    let mut last_update_id: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    let mut non_monotonic = 0usize;
    for upd in &received {
        if let Some(&prev) = last_update_id.get(&upd.symbol) {
            if upd.update_id < prev {
                non_monotonic += 1;
            }
        }
        last_update_id.insert(upd.symbol.clone(), upd.update_id);
    }
    assert_eq!(
        non_monotonic, 0,
        "{} non-monotonic update_ids (expected strictly increasing per symbol)",
        non_monotonic
    );

    println!(
        "All {} frames validated: schema OK, prices plausible, update_ids monotonic.",
        received.len()
    );
}
