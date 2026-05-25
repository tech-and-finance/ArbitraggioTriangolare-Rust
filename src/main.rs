//! ArbitraggioTriangolare-Rust — bot orchestrator entry point.
//!
//! Wires Producer (REST resync + WS live + drain) → Consumer (triangle eval)
//! → TradeExecutor (dry-run by default), with SIGTERM/Ctrl-C graceful shutdown.
//!
//! ## Safety
//!
//! - `auto_trade_enabled = false` is the config DEFAULT. Real orders never fly
//!   unless explicitly opted in via `config.toml` AND no `--dry-run` flag.
//! - `dry_run = true` is the config DEFAULT — even with `auto_trade_enabled`,
//!   dry_run forces synthetic responses (no real HTTP to Binance order API).
//!
//! ## CLI
//!
//! ```text
//! arbitraggio-triangolare --config config.toml [--dry-run] [--testnet] [--check]
//! ```

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod bookticker;
mod config;
mod consumer;
mod error;
mod exchange_info;
mod fixed8;
mod order_client;
mod orderbook;
mod producer;
mod signing;
mod symbol_info;
mod telegram;
mod trade_executor;
mod triangle_index;
mod ws_connection;
mod ws_order_client;
mod shadow_trader;
mod shadow_maker;

use anyhow::{Context, Result};
use clap::Parser;
use config::Config;
use consumer::{start_consumer, ConsumerConfig, Opportunity};
use crossbeam_channel::bounded;
use exchange_info::ExchangeInfo;
use fixed8::Fixed8;
use orderbook::Orderbook;
use producer::{start_producer, ProducerConfig};
use signing::BinanceSigner;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use symbol_info::{build_existing_pairs, SymbolUniverse};
use telegram::TelegramNotifier;
use trade_executor::{TradeExecutor, TradeExecutorConfig, TradeOutcome};
use triangle_index::TriangleIndex;

#[derive(Debug, Parser)]
#[command(
    name = "arbitraggio-triangolare-rust",
    version,
    about = "Triangular arbitrage bot for Binance — Rust port"
)]
struct Cli {
    #[arg(short, long, default_value = "config.toml", env = "ARB_CONFIG_PATH")]
    config: PathBuf,
    #[arg(long)]
    dry_run: bool,
    #[arg(long)]
    testnet: bool,
    #[arg(long)]
    check: bool,
}

/// Canonical start assets for triangular cycles. Stablecoins + majors.
const START_ASSETS: &[&str] = &[
    "USDT", "USDC", "FDUSD", "DAI", "TUSD", "BTC", "ETH", "SOL",
];

fn main() -> Result<()> {
    let cli = Cli::parse();
    init_tracing();
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        config = %cli.config.display(),
        "Starting arbitraggio-triangolare-rust"
    );

    let mut cfg = Config::load(&cli.config)
        .with_context(|| format!("loading config from {}", cli.config.display()))?;
    if cli.dry_run {
        cfg.trading.dry_run_mode = true;
        tracing::warn!("CLI override: dry_run_mode = true");
    }
    if cli.testnet {
        cfg.network.ws_url = "wss://stream.testnet.binance.vision/stream".into();
        cfg.network.rest_url = "https://testnet.binance.vision".into();
        tracing::warn!("CLI override: switched to testnet endpoints");
    }
    if cli.check {
        tracing::info!("Config OK (--check mode). Exiting.");
        return Ok(());
    }

    // Build a multi-thread tokio runtime for the orchestrator. The Producer
    // hosts its own current_thread runtime inside its OS thread (CPU-pinned),
    // so we don't need many workers here — 2 are enough for SIGTERM watcher
    // + opp_loop bridge.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .context("tokio runtime")?;

    rt.block_on(async_main(cfg))
}

async fn async_main(cfg: Config) -> Result<()> {
    // 1. Bootstrap universe + triangle index from REST exchangeInfo.
    let info: ExchangeInfo = fetch_exchange_info(&cfg.network.rest_url).await?;
    let (universe, skipped_inactive, skipped_invalid) = SymbolUniverse::from_exchange_info(&info);
    let universe = Arc::new(universe);
    tracing::info!(
        symbols = universe.symbol_count(),
        assets = universe.asset_count(),
        skipped_inactive,
        skipped_invalid,
        "SymbolUniverse built"
    );

    let pairs = build_existing_pairs(&universe);
    let start_ids: Vec<symbol_info::AssetId> = START_ASSETS
        .iter()
        .filter_map(|n| universe.asset_name_to_id.get(*n).copied())
        .collect();
    let triangle_index = Arc::new(TriangleIndex::build(&universe, &pairs, start_ids));
    tracing::info!(triangles = triangle_index.triangle_count(), "TriangleIndex built");

    // 2. Allocate Orderbook (full universe id space).
    let orderbook = Arc::new(Orderbook::new(universe.symbol_count()));

    // 3. Spawn Producer.
    let producer_handle = start_producer(ProducerConfig {
        universe: Arc::clone(&universe),
        orderbook: Arc::clone(&orderbook),
        rest_url: cfg.network.rest_url.clone(),
        ws_host: extract_ws_host(&cfg.network.ws_url),
        trigger_capacity: cfg.runtime.ring_capacity,
        cpu_core: Some(cfg.runtime.producer_core),
    });

    // 4. Build TradeExecutor (dry_run-by-default).
    let signer = BinanceSigner::new(&cfg.secrets.binance_secret_key)
        .unwrap_or_else(|_| BinanceSigner::new("placeholder-key-for-no-trade").unwrap());
    let order_client = order_client::OrderClient::new(
        cfg.network.rest_url.clone(),
        cfg.secrets.binance_api_key.clone(),
        signer,
    )
    .context("OrderClient")?;
    if !cfg.trading.dry_run_mode && cfg.trading.auto_trade_enabled {
        order_client
            .sync_server_time()
            .await
            .context("server time sync (real-trade mode requires it)")?;
        tracing::warn!("REAL-TRADE MODE: auto_trade_enabled=true AND dry_run=false");
    }
    let trade_executor = Arc::new(TradeExecutor::new(TradeExecutorConfig {
        universe: Arc::clone(&universe),
        triangle_index: Arc::clone(&triangle_index),
        order_client,
        ws_order_client: None,
        order_transport: trade_executor::OrderTransport::Rest,
        auto_trade_enabled: cfg.trading.auto_trade_enabled,
        dry_run: cfg.trading.dry_run_mode,
        trade_budget: Fixed8::from_int(cfg.trading.simulation_budget_usdt as i64)
            .unwrap_or(Fixed8::ZERO),
        shutdown_signal: Some(Arc::clone(&producer_handle.shutdown_signal)),
    }));
    // Wire the in-flight counter into Producer's orphan-leg guard.
    producer::register_inflight_counter(trade_executor.in_flight_counter());

    // 5. Telegram notifier (no-op if env vars empty).
    let notifier = TelegramNotifier::new(
        cfg.secrets.telegram_bot_token.clone(),
        cfg.secrets.telegram_chat_id.clone(),
        telegram::DEFAULT_MIN_INTERVAL_MS,
    )
    .context("TelegramNotifier")?;
    if notifier.is_enabled() {
        notifier.send_message(format!(
            "🤖 ArbitraggioTriangolare-Rust v{} avviato\nuniverse={} symbols, {} triangles\nauto_trade={} dry_run={}",
            env!("CARGO_PKG_VERSION"),
            universe.symbol_count(),
            triangle_index.triangle_count(),
            cfg.trading.auto_trade_enabled,
            cfg.trading.dry_run_mode,
        ));
    }

    // 6. Spawn Consumer + opportunity-raw logger for backtest dataset.
    let (opp_tx, opp_rx) = bounded::<Opportunity>(1024);
    let (opp_raw_tx, opp_raw_rx) = bounded::<consumer::OpportunityRaw>(8192);
    let consumer_handle = start_consumer(ConsumerConfig {
        universe: Arc::clone(&universe),
        orderbook: Arc::clone(&orderbook),
        triangle_index: Arc::clone(&triangle_index),
        trigger_rx: producer_handle.trigger_rx.clone(),
        opp_tx,
        opp_raw_tx: Some(opp_raw_tx),
        trading_fee_bps_x100: cfg.trading.trading_fee_bps_x100,
        min_profit_bps: cfg.trading.min_profit_bps,
        buffer_bps: cfg.trading.buffer_bps,
        budget: Fixed8::from_int(cfg.trading.simulation_budget_usdt as i64)
            .unwrap_or(Fixed8::ZERO),
        cpu_core: Some(cfg.runtime.consumer_core),
        price_staleness_ms: cfg.runtime.price_staleness_ms,
    });

    // 6b. Backtest logger: serialize OpportunityRaw → JSONL hourly rotation.
    let universe_for_logger = Arc::clone(&universe);
    let triangle_index_for_logger = Arc::clone(&triangle_index);
    std::thread::Builder::new()
        .name("opp-logger".into())
        .spawn(move || {
            run_opportunity_logger(opp_raw_rx, universe_for_logger, triangle_index_for_logger);
        })
        .expect("spawn opp-logger thread");

    // 7. Bridge opp_rx → TradeExecutor on a blocking task.
    // Also spawn ShadowTrader (Mod 16) when dry_run: misura "would-have-been"
    // PnL applicando Y_ms di sleep + re-reading orderbook live.
    let exec_for_loop = Arc::clone(&trade_executor);
    let universe_for_loop = Arc::clone(&universe);
    let triangle_index_for_loop = Arc::clone(&triangle_index);
    let notifier_for_loop = notifier.clone();
    // Shadow Multi-Y: spawn ShadowTrader instances at multiple latency points
    // to measure how Y affects realized PnL. Each writes to its own JSONL file
    // (shadow-trades-Y{ms}-{hour}.jsonl) so analyses can be cross-compared.
    let shadow_traders: Vec<shadow_trader::ShadowTrader> = if cfg.trading.dry_run_mode {
        [15u64, 20, 25, 30]
            .iter()
            .map(|&y| {
                shadow_trader::ShadowTrader::new(
                    Arc::clone(&universe),
                    Arc::clone(&triangle_index),
                    Arc::clone(&orderbook),
                    y,
                    cfg.trading.buffer_bps,
                )
            })
            .collect()
    } else {
        Vec::new()
    };
    let shadow_maker = if cfg.trading.dry_run_mode {
        Some(shadow_maker::ShadowMaker::new(
            Arc::clone(&universe),
            Arc::clone(&triangle_index),
            Arc::clone(&orderbook),
            shadow_maker::MAKER_WAIT_MS,
            shadow_maker::TAKER_LEGS_MS,
        ))
    } else {
        None
    };
    tokio::task::spawn_blocking(move || {
        let rt = tokio::runtime::Handle::current();
        while let Ok(opp) = opp_rx.recv() {
            // Shadow-trade submission: fires-and-forgets a tokio task that
            // sleeps Y_ms then reads the current orderbook to estimate the
            // "real" fill PnL. Logs to depth-data/shadow-trades-*.jsonl.
            if !shadow_traders.is_empty() {
                let rt2 = tokio::runtime::Handle::current();
                let _enter = rt2.enter();
                for st in &shadow_traders {
                    st.submit(opp);
                }
            }
            if let Some(sm) = &shadow_maker {
                let rt2 = tokio::runtime::Handle::current();
                let _enter = rt2.enter();
                sm.submit(opp);
            }
            let exec = Arc::clone(&exec_for_loop);
            let outcome = rt.block_on(async move { exec.execute(&opp).await });
            // Diagnostic + telegram notification (best effort, non-blocking).
            let triangle = &triangle_index_for_loop.triangles[opp.triangle_id.0 as usize];
            let path = format!(
                "{}->{}->{}->{}",
                universe_for_loop.assets[triangle.start.0 as usize],
                universe_for_loop.assets[triangle.b.0 as usize],
                universe_for_loop.assets[triangle.c.0 as usize],
                universe_for_loop.assets[triangle.start.0 as usize],
            );
            match outcome {
                TradeOutcome::Completed { pnl_quote } => {
                    tracing::info!(path = %path, pnl = %pnl_quote, "TRADE COMPLETED");
                    notifier_for_loop.send_message(format!(
                        "✅ Trade COMPLETED\n{}\nPnL: {} (start_asset)",
                        path, pnl_quote
                    ));
                }
                TradeOutcome::Leg1Failed => {
                    tracing::warn!(path = %path, "Trade Leg-1 failed (clean abort)");
                }
                TradeOutcome::EmergencyLiquidation { success, leg_failed } => {
                    let symbol = if success { "🟡" } else { "🔴" };
                    tracing::error!(path = %path, leg = leg_failed, success, "EMERGENCY LIQUIDATION");
                    notifier_for_loop.send_message(format!(
                        "{} EMERGENCY LIQUIDATION\n{}\nleg_failed={} success={}",
                        symbol, path, leg_failed, success
                    ));
                }
                TradeOutcome::Aborted(reason) => {
                    tracing::warn!(path = %path, reason, "Trade aborted");
                }
            }
        }
        tracing::info!("opp_loop exiting");
    });

    // 8. SIGTERM/Ctrl-C handler — triggers graceful shutdown cascade.
    let shutdown_signal_for_term = Arc::clone(&producer_handle.shutdown_signal);
    let notifier_for_term = notifier.clone();
    tokio::spawn(async move {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::warn!(error = %e, "ctrl_c watcher failed");
            return;
        }
        tracing::warn!("SIGTERM/Ctrl-C received — initiating graceful shutdown");
        notifier_for_term.send_message("🛑 ArbitraggioTriangolare-Rust shutdown requested".into());
        shutdown_signal_for_term.store(true, Ordering::Relaxed);
    });

    // 9. Periodic telemetry log (every 60s) — Modulo 13 monitoring.
    let consumer_metrics = consumer_handle.triangles_evaluated.clone();
    let opps_found_metric = consumer_handle.opportunities_found.clone();
    let stale_metric = consumer_handle.stale_price_skips.clone();
    let backpressure_metric = Arc::clone(&producer_handle.failed_send_count);
    let ob_for_telemetry = Arc::clone(&orderbook);
    let ob_failed_reads = Arc::new(orderbook.failed_read_count.load(Ordering::Relaxed));
    let _ = ob_failed_reads; // Reserved for future expanded metric struct.
    let shutdown_for_telemetry = Arc::clone(&producer_handle.shutdown_signal);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if shutdown_for_telemetry.load(Ordering::Relaxed) {
                return;
            }
            tracing::info!(
                triangles_evaluated = consumer_metrics.load(Ordering::Relaxed),
                opportunities_found = opps_found_metric.load(Ordering::Relaxed),
                stale_skips = stale_metric.load(Ordering::Relaxed),
                producer_backpressure = backpressure_metric.load(Ordering::Relaxed),
                qty_capped = bookticker::qty_capped_count(),
                invalid_symbols = ob_for_telemetry.invalid_symbol_count(),
                "telemetry"
            );
        }
    });

    // 10. Wait for Producer thread to finish (it returns when shutdown_signal
    //     fires + in-flight trades complete + grace deadline).
    tokio::task::spawn_blocking(move || {
        let _ = producer_handle.thread_handle.join();
    })
    .await
    .ok();

    tracing::info!("Producer thread joined — exiting main");
    let _ = consumer_handle.thread_handle.join();
    Ok(())
}

async fn fetch_exchange_info(rest_base_url: &str) -> Result<ExchangeInfo> {
    let url = format!(
        "{}/api/v3/exchangeInfo",
        rest_base_url.trim_end_matches('/')
    );
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()?;
    let resp = client.get(&url).send().await?.error_for_status()?;
    let info: ExchangeInfo = resp.json().await?;
    Ok(info)
}

fn extract_ws_host(ws_url: &str) -> String {
    // wss://stream.binance.com:9443/stream → "stream.binance.com"
    let s = ws_url
        .trim_start_matches("wss://")
        .trim_start_matches("ws://");
    s.split(':').next().unwrap_or(s).split('/').next().unwrap_or(s).to_string()
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .with_thread_ids(true)
        .with_thread_names(true)
        .compact()
        .init();
}

/// Backtest dataset logger. Receives `OpportunityRaw` from the Consumer and
/// writes one JSONL line per opp into `/home/ubuntu/depth-data/opportunities-YYYY-MM-DD-HH.jsonl`.
/// Hourly rotation; flushes after each write so SIGTERM-induced shutdown loses ≤1 record.
fn run_opportunity_logger(
    rx: crossbeam_channel::Receiver<consumer::OpportunityRaw>,
    universe: std::sync::Arc<symbol_info::SymbolUniverse>,
    triangle_index: std::sync::Arc<triangle_index::TriangleIndex>,
) {
    use std::fs::OpenOptions;
    use std::io::{BufWriter, Write};

    let dir = "/home/ubuntu/depth-data";
    if let Err(e) = std::fs::create_dir_all(dir) {
        tracing::warn!(error = %e, "opp-logger: cannot create output dir, exiting");
        return;
    }

    // Build reverse index symbol_id → name once at start (boot path, ~1392 entries).
    let mut sid_to_name: Vec<String> = vec![String::new(); universe.symbol_count()];
    for (name, sid) in universe.symbol_name_to_id.iter() {
        if (sid.0 as usize) < sid_to_name.len() {
            sid_to_name[sid.0 as usize] = name.clone();
        }
    }
    let asset_name = |id: symbol_info::AssetId| -> &str {
        universe
            .assets
            .get(id.0 as usize)
            .map(|s| s.as_str())
            .unwrap_or("?")
    };
    let sym_name = |sid: symbol_info::SymbolId| -> &str {
        sid_to_name
            .get(sid.0 as usize)
            .map(|s| s.as_str())
            .unwrap_or("?")
    };

    let mut current_hour: Option<String> = None;
    let mut writer: Option<BufWriter<std::fs::File>> = None;

    while let Ok(raw) = rx.recv() {
        let now_secs = (raw.ts_ms / 1000) as i64;
        let dt = chrono::DateTime::<chrono::Utc>::from_timestamp(now_secs, 0)
            .unwrap_or_else(chrono::Utc::now);
        let hour = dt.format("%Y-%m-%d-%H").to_string();
        if Some(&hour) != current_hour.as_ref() {
            if let Some(mut w) = writer.take() {
                let _ = w.flush();
            }
            let path = format!("{}/opportunities-{}.jsonl", dir, hour);
            match OpenOptions::new().create(true).append(true).open(&path) {
                Ok(f) => {
                    writer = Some(BufWriter::new(f));
                    current_hour = Some(hour);
                    tracing::info!(path = %path, "opp-logger rotated");
                }
                Err(e) => {
                    tracing::warn!(error = %e, path = %path, "opp-logger open failed");
                    continue;
                }
            }
        }

        let triangle = match triangle_index.triangles.get(raw.triangle_id.0 as usize) {
            Some(t) => t,
            None => continue,
        };

        let leg_json = |sid: symbol_info::SymbolId, side: triangle_index::Side, snap: &orderbook::BookSnapshot| {
            let side_str = match side {
                triangle_index::Side::Buy => "Buy",
                triangle_index::Side::Sell => "Sell",
            };
            format!(
                r#"{{"sym":"{}","side":"{}","bid":"{}","ask":"{}","bid_qty":"{}","ask_qty":"{}","ts":{}}}"#,
                sym_name(sid),
                side_str,
                snap.bid.to_string_trimmed(),
                snap.ask.to_string_trimmed(),
                snap.bid_qty.to_string_trimmed(),
                snap.ask_qty.to_string_trimmed(),
                snap.timestamp_ms
            )
        };

        let line = format!(
            r#"{{"ts":{},"tid":{},"start":"{}","b":"{}","c":"{}","leg_a":{},"leg_b":{},"leg_c":{},"profit":"{}","max_in":"{}","budget":"{}"}}"#,
            raw.ts_ms,
            raw.triangle_id.0,
            asset_name(triangle.start),
            asset_name(triangle.b),
            asset_name(triangle.c),
            leg_json(raw.leg_a_symbol_id, raw.leg_a_side, &raw.snap_a),
            leg_json(raw.leg_b_symbol_id, raw.leg_b_side, &raw.snap_b),
            leg_json(raw.leg_c_symbol_id, raw.leg_c_side, &raw.snap_c),
            fixed8::Fixed8::from_raw(raw.net_profit_raw).to_string_trimmed(),
            fixed8::Fixed8::from_raw(raw.max_amount_in_raw).to_string_trimmed(),
            fixed8::Fixed8::from_raw(raw.budget_raw).to_string_trimmed(),
        );

        if let Some(w) = writer.as_mut() {
            if writeln!(w, "{}", line).is_err() {
                tracing::warn!("opp-logger write failed");
                continue;
            }
            // Flush every line — opp count is rare (~10-50/min), I/O cost trivial.
            let _ = w.flush();
        }
    }
    if let Some(mut w) = writer.take() {
        let _ = w.flush();
    }
    tracing::info!("opp-logger exiting (channel closed)");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_ws_host_strips_scheme_port_path() {
        assert_eq!(
            extract_ws_host("wss://stream.binance.com:9443/stream"),
            "stream.binance.com"
        );
        assert_eq!(extract_ws_host("ws://localhost:8080"), "localhost");
        assert_eq!(extract_ws_host("stream.binance.com"), "stream.binance.com");
    }
}
