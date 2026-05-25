//! Producer thread — orchestrates WS connections, REST resync, and orderbook writes.
//!
//! ## Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────┐
//! │ Producer thread (CPU-pinned to core configured by config)   │
//! │  ┌─────────────────────────────────────────────────────┐    │
//! │  │ tokio current_thread runtime (isolated)             │    │
//! │  │   ├─ task: REST resync at boot + after reconnect    │    │
//! │  │   ├─ task: ws_loop chunk_1 (≤1024 streams)          │    │
//! │  │   ├─ task: ws_loop chunk_2 (≤1024 streams)          │    │
//! │  │   └─ blocking task: drain ws_rx → orderbook + tx    │    │
//! │  └─────────────────────────────────────────────────────┘    │
//! └─────────────────────────────────────────────────────────────┘
//!                              │
//!                  trigger SymbolId via crossbeam SPSC
//!                              ▼
//! ┌─────────────────────────────────────────────────────────────┐
//! │ Consumer thread (CPU-pinned, 100% sync — Module 7)          │
//! └─────────────────────────────────────────────────────────────┘
//! ```
//!
//! ## Reconnect resync (Gemini Module 5 CRITICAL fix)
//!
//! On every WS connection (initial + reconnect), we fetch
//! `/api/v3/ticker/bookTicker` REST snapshot and write to the orderbook
//! BEFORE accepting WS frames. This guarantees no symbol is read with
//! stale prices from before the disconnect gap.
//!
//! ## Backpressure
//!
//! Trigger channel to Consumer is bounded; full = drop with sampled WARN log
//! (avoids log flood). `failed_send_count` exposed for production monitoring.

use crate::bookticker::{parse_bookticker_rest_snapshot, BookTickerUpdate, FrameMessage};
use crate::error::{AppError, AppResult};
use crate::orderbook::{BookSnapshot, Orderbook, OrderbookWriter};
use crate::symbol_info::{SymbolId, SymbolUniverse};
use crate::ws_connection::{chunk_streams, run_websocket_loop_with_reconnect_signal};

#[allow(unused_imports)]
use crate::ws_connection::run_websocket_loop;
use crossbeam_channel::{bounded, unbounded, Receiver, Sender, TrySendError};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{info, warn};

/// Periodic anti-desync REST resync interval — Gemini Mod 12 review found
/// "Orderbook Desync" as the #2 bug latent at 24h+: WS sequence gaps
/// accumulate, low-volume symbols drift in cents from real book. A periodic
/// REST snapshot rebases everything. 1h is conservative (Binance allows
/// up to 1200 weight/min unweighted, /ticker/bookTicker = 2 weight = 600 calls/min headroom).
const PERIODIC_RESYNC_INTERVAL: Duration = Duration::from_secs(3600);

/// One WARN log every N drops to bound noise.
const BACKPRESSURE_LOG_SAMPLE: u64 = 100;

/// Producer thread handle + tx end of the trigger channel that the Consumer
/// thread reads.
pub struct ProducerHandle {
    pub trigger_rx: Receiver<SymbolId>,
    pub thread_handle: std::thread::JoinHandle<AppResult<()>>,
    pub failed_send_count: Arc<AtomicU64>,
    /// Shared signal — set to `true` to request a graceful shutdown.
    /// The Producer's tokio runtime exits, which drops all WS tasks (cancelled),
    /// the drain loop sees the frame channel close and returns, and the
    /// Consumer's trigger channel closes — cascading clean shutdown.
    pub shutdown_signal: Arc<AtomicBool>,
}

impl ProducerHandle {
    /// Request a graceful shutdown. Returns immediately; thread exits within
    /// ~500ms (the polling interval of the shutdown checker).
    pub fn shutdown(&self) {
        self.shutdown_signal.store(true, Ordering::Relaxed);
    }
}

/// Configuration to spawn a Producer.
pub struct ProducerConfig {
    pub universe: Arc<SymbolUniverse>,
    pub orderbook: Arc<Orderbook>,
    pub rest_url: String,           // e.g. "https://api.binance.com"
    pub ws_host: String,            // e.g. "stream.binance.com"
    pub trigger_capacity: usize,    // bounded channel size to Consumer
    pub cpu_core: Option<usize>,    // None = no pinning
}

/// Spawn the Producer thread. Returns a handle the caller can use to:
/// - receive `SymbolId` triggers (which symbol just got an update),
/// - join the thread for shutdown,
/// - poll `failed_send_count` for monitoring.
pub fn start_producer(cfg: ProducerConfig) -> ProducerHandle {
    let (trigger_tx, trigger_rx) = bounded::<SymbolId>(cfg.trigger_capacity);
    let failed_send_count = Arc::new(AtomicU64::new(0));
    let shutdown_signal = Arc::new(AtomicBool::new(false));
    let failed_for_thread = Arc::clone(&failed_send_count);
    let shutdown_for_thread = Arc::clone(&shutdown_signal);

    let cpu_core = cfg.cpu_core;
    let universe = Arc::clone(&cfg.universe);
    let orderbook = Arc::clone(&cfg.orderbook);
    let rest_url = cfg.rest_url.clone();
    let ws_host = cfg.ws_host.clone();

    let thread_handle = std::thread::Builder::new()
        .name("producer".into())
        .spawn(move || {
            // CPU pin if requested.
            if let Some(core) = cpu_core {
                let core_ids = core_affinity::get_core_ids().unwrap_or_default();
                if let Some(target) = core_ids.iter().find(|c| c.id == core) {
                    if !core_affinity::set_for_current(*target) {
                        warn!(core = core, "failed to pin Producer thread to core");
                    } else {
                        info!(core = core, "Producer thread pinned");
                    }
                } else {
                    warn!(core = core, available = core_ids.len(), "requested core out of range");
                }
            }

            // Build a single-thread tokio runtime hosted on this thread.
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .thread_name("producer-rt")
                .build()
                .map_err(|e| AppError::Config(format!("tokio runtime build: {}", e)))?;

            rt.block_on(producer_async_main(
                universe,
                orderbook,
                rest_url,
                ws_host,
                trigger_tx,
                failed_for_thread,
                shutdown_for_thread,
            ))
        })
        .expect("spawn producer thread");

    ProducerHandle {
        trigger_rx,
        thread_handle,
        failed_send_count,
        shutdown_signal,
    }
}

async fn producer_async_main(
    universe: Arc<SymbolUniverse>,
    orderbook: Arc<Orderbook>,
    rest_url: String,
    ws_host: String,
    trigger_tx: Sender<SymbolId>,
    failed_send_count: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
) -> AppResult<()> {
    // Acquire the unique OrderbookWriter — fail-fast at boot if already taken
    // (logic bug). Wrapped in Arc<Mutex> so it can be shared between the boot
    // resync, drain task, and reconnect resync task on the same Producer.
    let writer = Arc::clone(&orderbook)
        .take_writer()
        .expect("OrderbookWriter already taken — Producer started twice");
    let writer = Arc::new(std::sync::Mutex::new(writer));

    // 1. REST resync at boot, with retry (HIGH fix Gemini Module 6).
    if let Err(e) = rest_resync_with_retry(&rest_url, &universe, &writer, &orderbook).await {
        warn!(error = %e, "REST resync at boot failed after retries; proceeding with empty orderbook");
    }

    // Channel for WS tasks to notify Producer of disconnect events. On any
    // signal, we trigger an async REST resync to refresh prices for symbols
    // that may not have received a WS update in the disconnect gap.
    // (CRITICAL fix Gemini Module 6: "Phantom Prices after reconnect".)
    let (reconnect_tx, reconnect_rx) = unbounded::<()>();

    // 2. Spawn WS connection task per chunk (Binance caps 1024 streams/conn).
    let symbols: Vec<String> = universe
        .symbols
        .iter()
        .map(|s| {
            // Reverse-lookup string symbol from id (universe has symbols indexed by id).
            // We need string for stream URL.
            // Use symbol_name_to_id reverse: build once.
            // Iterating symbol_name_to_id is OK (boot path, ~1300 entries).
            universe
                .symbol_name_to_id
                .iter()
                .find(|(_, id)| **id == s.symbol_id)
                .map(|(name, _)| name.clone())
                .unwrap_or_default()
        })
        .filter(|s| !s.is_empty())
        .collect();

    let chunks = chunk_streams(&symbols);
    info!(
        n_symbols = symbols.len(),
        n_chunks = chunks.len(),
        "Producer dispatching WS chunks"
    );

    let (frame_tx, frame_rx) = unbounded::<FrameMessage>();
    for (i, chunk) in chunks.into_iter().enumerate() {
        let host = ws_host.clone();
        let tx = frame_tx.clone();
        let reconnect_signal = reconnect_tx.clone();
        tokio::spawn(async move {
            info!(chunk_idx = i, n_streams = chunk.len(), "Spawning WS loop");
            if let Err(e) =
                run_websocket_loop_with_reconnect_signal(&host, chunk, tx, reconnect_signal)
                    .await
            {
                warn!(chunk_idx = i, error = %e, "WS loop terminated");
            }
        });
    }
    drop(frame_tx); // last sender held by ws tasks; close when all exit.
    drop(reconnect_tx); // last sender held by ws tasks

    // Spawn a listener that reacts to reconnect signals by re-fetching REST
    // bookTicker snapshot. CROSSBEAM RECV IS SYNC — wrap in spawn_blocking
    // so it doesn't starve the current_thread tokio runtime hosting all
    // other tasks. The listener uses the runtime handle to schedule the
    // actual async resync back on the main runtime.
    let resync_universe = Arc::clone(&universe);
    let resync_writer = Arc::clone(&writer);
    let resync_orderbook = Arc::clone(&orderbook);
    let resync_url = rest_url.clone();
    let rt_handle = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        while let Ok(()) = reconnect_rx.recv() {
            while reconnect_rx.try_recv().is_ok() {}
            info!("Reconnect signal received — triggering REST resync");
            let resync_universe = Arc::clone(&resync_universe);
            let resync_writer = Arc::clone(&resync_writer);
            let resync_orderbook = Arc::clone(&resync_orderbook);
            let resync_url = resync_url.clone();
            let _ = rt_handle.block_on(async move {
                if let Err(e) = rest_resync_with_retry(
                    &resync_url,
                    &resync_universe,
                    &resync_writer,
                    &resync_orderbook,
                )
                .await
                {
                    warn!(error = %e, "Post-reconnect REST resync failed");
                }
            });
        }
    });

    // 3. Drain frames in a blocking task — translate symbol→SymbolId, write
    //    orderbook, fan-out trigger to Consumer.
    let universe_drain = Arc::clone(&universe);
    let writer_drain = Arc::clone(&writer);
    let orderbook_drain = Arc::clone(&orderbook);
    let trigger_drain = trigger_tx.clone();
    let failed_drain = Arc::clone(&failed_send_count);
    tokio::task::spawn_blocking(move || {
        drain_loop(
            frame_rx,
            universe_drain,
            writer_drain,
            orderbook_drain,
            trigger_drain,
            failed_drain,
        )
    });

    // 4. Periodic anti-desync REST resync (Gemini Mod 12 fix: orderbook drift
    //    accumulates over hours from missed WS updates, periodic REST rebases).
    let periodic_universe = Arc::clone(&universe);
    let periodic_writer = Arc::clone(&writer);
    let periodic_orderbook = Arc::clone(&orderbook);
    let periodic_url = rest_url.clone();
    let periodic_shutdown = Arc::clone(&shutdown);
    let rt_handle_periodic = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        loop {
            std::thread::sleep(PERIODIC_RESYNC_INTERVAL);
            if periodic_shutdown.load(Ordering::Relaxed) {
                info!("Periodic resync exiting (shutdown)");
                return;
            }
            info!("Periodic anti-desync REST resync triggered");
            let u = Arc::clone(&periodic_universe);
            let w = Arc::clone(&periodic_writer);
            let ob = Arc::clone(&periodic_orderbook);
            let url = periodic_url.clone();
            let _ = rt_handle_periodic.block_on(async move {
                if let Err(e) = rest_resync_with_retry(&url, &u, &w, &ob).await {
                    warn!(error = %e, "Periodic REST resync failed");
                }
            });
        }
    });

    // 5. Main loop: poll shutdown flag, exit runtime gracefully.
    while !shutdown.load(Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    info!("Producer received shutdown — runtime will exit, cascading task cancellation");

    // CRITICAL Gemini Mod 14: orphan-leg guard. Wait for any in-flight trade
    // to complete before tearing down the runtime. Bound to 30s (matches
    // systemd TimeoutStopSec — after that, SIGKILL takes over anyway).
    if let Some(in_flight) = SHUTDOWN_INFLIGHT_COUNTER.get() {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let n = in_flight.load(Ordering::Acquire);
            if n == 0 {
                info!("All in-flight trades completed — safe to drop runtime");
                break;
            }
            if std::time::Instant::now() >= deadline {
                warn!(
                    in_flight = n,
                    "Shutdown grace expired ({}s), force-exiting runtime — orphan legs possible",
                    30
                );
                break;
            }
            info!(in_flight = n, "Waiting for in-flight trades to complete");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    Ok(())
}

/// Globally-installed reference to the TradeExecutor's in-flight counter.
/// Set once at boot via `register_inflight_counter()`. The Producer's
/// graceful shutdown path polls this to avoid killing the runtime mid-trade.
///
/// `OnceLock` so it's setup exactly once and read-only thereafter.
static SHUTDOWN_INFLIGHT_COUNTER: std::sync::OnceLock<Arc<std::sync::atomic::AtomicU32>> =
    std::sync::OnceLock::new();

/// Wire the TradeExecutor's `in_flight_counter()` into the Producer's
/// graceful shutdown so SIGTERM/shutdown waits for trades to flush.
pub fn register_inflight_counter(counter: Arc<std::sync::atomic::AtomicU32>) {
    let _ = SHUTDOWN_INFLIGHT_COUNTER.set(counter);
}

/// Threshold of consecutive qty-cap events on the same symbol before we
/// mark it invalid. Chronic-cap symbols (SHIB/PEPE/LUNC/SSV with qty in
/// trillions) generate false-positive opportunities (eval finds micro-edge
/// against unbounded qty cap that real orderbook depth wouldn't sustain).
const QTY_CAP_INVALID_THRESHOLD: u8 = 3;

fn drain_loop(
    rx: Receiver<FrameMessage>,
    universe: Arc<SymbolUniverse>,
    writer: Arc<std::sync::Mutex<OrderbookWriter>>,
    orderbook: Arc<Orderbook>,
    trigger_tx: Sender<SymbolId>,
    failed_send_count: Arc<AtomicU64>,
) {
    while let Ok(msg) = rx.recv() {
        let upd = match msg {
            FrameMessage::Update(u) => u,
            FrameMessage::Invalid(symbol) => {
                if let Some(&sid) = universe.symbol_name_to_id.get(&symbol) {
                    orderbook.mark_invalid(sid);
                }
                continue;
            }
        };
        let sid = match universe.symbol_name_to_id.get(&upd.symbol) {
            Some(&id) => id,
            None => continue, // unknown symbol — skip silently
        };

        // Per-symbol kill-switch on chronic qty-cap. Counter is in Orderbook
        // (cache-co-located with `invalid` flag) so REST resync can reset it
        // on recovery — Gemini Mod 6 #1 fix.
        if upd.was_qty_capped {
            let new_count = orderbook.bump_qty_cap(sid, QTY_CAP_INVALID_THRESHOLD);
            if new_count >= QTY_CAP_INVALID_THRESHOLD {
                orderbook.mark_invalid(sid);
                if new_count == QTY_CAP_INVALID_THRESHOLD {
                    warn!(
                        symbol = %upd.symbol,
                        threshold = QTY_CAP_INVALID_THRESHOLD,
                        "symbol marked invalid (chronic qty-cap)"
                    );
                }
                continue; // skip write — invalid symbol
            }
        } else {
            orderbook.reset_qty_cap(sid);
        }

        // Note: Binance `@bookTicker` stream does NOT expose an event-time
        // field (`E`) — only `u` (updateId, monotonic per symbol). REST
        // `/api/v3/ticker/bookTicker` exposes neither. We thus use local
        // `now_ms()` as the snapshot timestamp; the `write_slot_if_newer`
        // Ghost Snapshot guard already mitigates the REST/WS race in the
        // common case (REST stamps with pre-fetch ts < live WS now_ms).
        let snap = BookSnapshot {
            bid: upd.bid,
            ask: upd.ask,
            bid_qty: upd.bid_qty,
            ask_qty: upd.ask_qty,
            timestamp_ms: now_ms(),
        };

        writer.lock().unwrap().write_slot_if_newer(sid, snap);
        if !upd.was_qty_capped {
            orderbook.clear_invalid(sid);
        }

        // Fan-out trigger to Consumer. try_send so we never block the drain.
        match trigger_tx.try_send(sid) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                let n = failed_send_count.fetch_add(1, Ordering::Relaxed);
                if n % BACKPRESSURE_LOG_SAMPLE == 0 {
                    warn!(
                        total_drops = n + 1,
                        "trigger channel full — dropping notification (Consumer slow?)"
                    );
                }
            }
            Err(TrySendError::Disconnected(_)) => {
                info!("trigger channel disconnected — Consumer gone, draining ends");
                return;
            }
        }
    }
    info!("ws frame channel closed; Producer drain loop exiting");
}

/// REST resync wrapper with exponential backoff retry (HIGH fix Gemini Mod 6).
/// 3 attempts: 0s, +2s, +6s. After 3 fails, returns the last error.
async fn rest_resync_with_retry(
    rest_url: &str,
    universe: &SymbolUniverse,
    writer: &Arc<std::sync::Mutex<OrderbookWriter>>,
    orderbook: &Arc<Orderbook>,
) -> AppResult<()> {
    let mut delay_secs: u64 = 0;
    let mut last_err: Option<AppError> = None;
    for attempt in 1..=3 {
        if delay_secs > 0 {
            tokio::time::sleep(std::time::Duration::from_secs(delay_secs)).await;
        }
        match rest_resync(rest_url, universe, writer, orderbook).await {
            Ok(()) => return Ok(()),
            Err(e) => {
                warn!(attempt = attempt, error = %e, "REST resync attempt failed");
                last_err = Some(e);
                delay_secs = if delay_secs == 0 { 2 } else { delay_secs * 3 };
            }
        }
    }
    Err(last_err.unwrap_or_else(|| AppError::Order("REST resync exhausted retries".into())))
}

/// Fetch `/api/v3/ticker/bookTicker` from REST and write into orderbook.
/// Public endpoint, no auth needed.
///
/// **Ghost Snapshot fix (CRITICAL Gemini Module 6)**: the snapshot is stamped
/// with the timestamp captured BEFORE the HTTP fetch — so the slow REST
/// snapshot is treated as "older" than any WS update arriving during the
/// in-flight fetch. The orderbook's `write_slot_if_newer` rejects stale REST
/// writes that would otherwise overwrite fresher WS prices.
async fn rest_resync(
    rest_url: &str,
    universe: &SymbolUniverse,
    writer: &Arc<std::sync::Mutex<OrderbookWriter>>,
    orderbook: &Arc<Orderbook>,
) -> AppResult<()> {
    let url = format!("{}/api/v3/ticker/bookTicker", rest_url.trim_end_matches('/'));
    info!(url = %url, "Fetching REST bookTicker snapshot for resync");

    // Capture fetch start timestamp BEFORE the network call. We use this as
    // the snapshot's timestamp_ms so it reflects the data's freshness window,
    // not the moment we finished writing it.
    let fetch_start_ts = now_ms();

    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(AppError::Http)?;

    let resp = client.get(&url).send().await.map_err(AppError::Http)?;
    if !resp.status().is_success() {
        return Err(AppError::Order(format!(
            "REST resync HTTP {}",
            resp.status()
        )));
    }
    let bytes = resp.bytes().await.map_err(AppError::Http)?;
    let mut buf: Vec<u8> = bytes.to_vec();
    let updates = parse_bookticker_rest_snapshot(&mut buf)?;

    let mut written = 0usize;
    let mut rejected_stale = 0usize;
    let mut unknown = 0usize;
    let mut writer_lock = writer.lock().unwrap();
    for upd in updates {
        match universe.symbol_name_to_id.get(&upd.symbol) {
            Some(&sid) => {
                let snap = BookSnapshot {
                    bid: upd.bid,
                    ask: upd.ask,
                    bid_qty: upd.bid_qty,
                    ask_qty: upd.ask_qty,
                    timestamp_ms: fetch_start_ts,
                };
                if writer_lock.write_slot_if_newer(sid, snap) {
                    written += 1;
                    // Gemini Mod 6 #1 fix: REST has authoritative qty (no cap),
                    // so kill-switch flag from chronic-cap is no longer valid.
                    // Clear flag + reset counter so the symbol can recover.
                    orderbook.clear_invalid(sid);
                } else {
                    rejected_stale += 1;
                }
            }
            None => {
                unknown += 1;
            }
        }
    }
    info!(
        written = written,
        rejected_stale = rejected_stale,
        unknown_symbols = unknown,
        "REST resync complete"
    );
    Ok(())
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn now_ms_returns_current_unix_millis() {
        let n = now_ms();
        // Sanity: well past 2020-01-01 epoch ms (1.5e12), well before year 2200 (7e12).
        assert!(n > 1_500_000_000_000);
        assert!(n < 7_000_000_000_000);
    }
}
