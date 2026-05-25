//! Consumer thread — hot path triangle evaluation.
//!
//! ## Architecture
//!
//! Pure-sync std::thread (NO tokio). CPU-pinned. Drains `SymbolId` triggers
//! from the Producer's crossbeam channel; for each triggered symbol, looks
//! up affected triangles via `TriangleIndex::triangles_for_symbol`, reads
//! the 3 orderbook slots, and evaluates 3-leg arbitrage profit.
//!
//! ```text
//! [crossbeam SPSC trigger_rx]
//!         │
//!         ▼
//! ┌──────────────────────────────────────────────────┐
//! │ Consumer thread (CPU-pinned, sync loop)         │
//! │   ▶ recv SymbolId                                │
//! │   ▶ for each triangle in triangles_for_symbol(): │
//! │       1. read 3 orderbook slots (atomic seqlock) │
//! │       2. simulate 3-leg trade (Fixed8 inline)    │
//! │       3. apply LOT_SIZE / minQty / minNotional   │
//! │       4. compute net profit (after 3 × fee)      │
//! │       5. if profit > threshold:                  │
//! │            emit Opportunity to opp_tx           │
//! └──────────────────────────────────────────────────┘
//! ```
//!
//! ## Performance target (Gemini Module 7 review)
//!
//! - <500µs per `SymbolId` trigger (~10-15 affected triangles per trigger)
//! - <50µs per single triangle evaluation
//! - Zero allocation in hot path
//! - Inline math, no function call overhead, no HashMap lookups

use crate::error::AppResult;
use crate::fixed8::Fixed8;
use crate::orderbook::{BookSnapshot, Orderbook};
use crate::symbol_info::{SymbolId, SymbolUniverse};
use crate::triangle_index::{Side, Triangle, TriangleIndex, TriangleId};
use crossbeam_channel::{Receiver, Sender};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tracing::{info, warn};

/// One profitable triangular arbitrage opportunity, post-fee, pre-execution.
/// The Consumer emits these to the Trade Executor (Module 9-10).
#[derive(Debug, Clone, Copy)]
pub struct Opportunity {
    pub triangle_id: TriangleId,
    /// Net profit ratio: e.g. `0.001772` = 0.1772% net profit.
    pub net_profit_ratio: Fixed8,
    /// Maximum executable amount in `start_asset` units, post LOT_SIZE / minQty
    /// truncation across all 3 legs (limited by top-of-book qty × buffer).
    pub max_amount_in: Fixed8,
    pub timestamp_ms: u64,
}

/// Full snapshot of an opportunity for offline backtest analysis.
/// Compact i64/u32 fixed-size — Consumer hot path emits via `try_send` to a
/// bounded channel; the logger task in main.rs serializes to JSONL with a
/// hourly rotation for replay against L2 depth dataset.
#[derive(Debug, Clone, Copy)]
pub struct OpportunityRaw {
    pub ts_ms: u64,
    pub triangle_id: TriangleId,
    pub leg_a_symbol_id: SymbolId,
    pub leg_b_symbol_id: SymbolId,
    pub leg_c_symbol_id: SymbolId,
    pub leg_a_side: Side,
    pub leg_b_side: Side,
    pub leg_c_side: Side,
    pub snap_a: BookSnapshot,
    pub snap_b: BookSnapshot,
    pub snap_c: BookSnapshot,
    pub net_profit_raw: i64,
    pub max_amount_in_raw: i64,
    pub budget_raw: i64,
}

pub struct ConsumerConfig {
    pub universe: Arc<SymbolUniverse>,
    pub orderbook: Arc<Orderbook>,
    pub triangle_index: Arc<TriangleIndex>,
    pub trigger_rx: Receiver<SymbolId>,
    pub opp_tx: Sender<Opportunity>,
    /// Optional sink for full opportunity details (backtest dataset).
    /// `try_send` so Consumer hot path never blocks; full channel = drop oldest.
    pub opp_raw_tx: Option<Sender<OpportunityRaw>>,
    /// Per-leg trading fee in basis points × 100 (e.g. 7500 = 0.075%).
    pub trading_fee_bps_x100: u32,
    /// Net profit threshold in basis points (e.g. 5 = 0.05%).
    pub min_profit_bps: u32,
    /// Buffer applied to top-of-book qty (basis points, e.g. 8000 = 80%).
    pub buffer_bps: u32,
    /// Budget per simulated trade, in `start_asset` units (e.g. 22 USDT).
    pub budget: Fixed8,
    /// Optional CPU id for pinning (None = no pin).
    pub cpu_core: Option<usize>,
    /// Max age (ms) of a price snapshot to be considered fresh enough to trade.
    pub price_staleness_ms: u64,
}

pub struct ConsumerHandle {
    pub thread_handle: std::thread::JoinHandle<AppResult<()>>,
    pub triangles_evaluated: Arc<AtomicU64>,
    pub opportunities_found: Arc<AtomicU64>,
    pub stale_price_skips: Arc<AtomicU64>,
}

pub fn start_consumer(cfg: ConsumerConfig) -> ConsumerHandle {
    let triangles_evaluated = Arc::new(AtomicU64::new(0));
    let opportunities_found = Arc::new(AtomicU64::new(0));
    let stale_price_skips = Arc::new(AtomicU64::new(0));

    let triangles_eval_clone = Arc::clone(&triangles_evaluated);
    let opp_found_clone = Arc::clone(&opportunities_found);
    let stale_skip_clone = Arc::clone(&stale_price_skips);

    let thread_handle = std::thread::Builder::new()
        .name("consumer".into())
        .spawn(move || {
            if let Some(core) = cfg.cpu_core {
                let cores = core_affinity::get_core_ids().unwrap_or_default();
                if let Some(target) = cores.iter().find(|c| c.id == core) {
                    if !core_affinity::set_for_current(*target) {
                        warn!(core = core, "Consumer thread CPU pin failed");
                    } else {
                        info!(core = core, "Consumer thread pinned");
                    }
                }
            }

            consumer_loop(
                cfg,
                triangles_eval_clone,
                opp_found_clone,
                stale_skip_clone,
            )
        })
        .expect("spawn consumer thread");

    ConsumerHandle {
        thread_handle,
        triangles_evaluated,
        opportunities_found,
        stale_price_skips,
    }
}

fn consumer_loop(
    cfg: ConsumerConfig,
    triangles_evaluated: Arc<AtomicU64>,
    opportunities_found: Arc<AtomicU64>,
    stale_price_skips: Arc<AtomicU64>,
) -> AppResult<()> {
    let fee_keep_per_leg = compute_fee_multiplier(cfg.trading_fee_bps_x100);

    let min_profit_threshold = bps_to_fixed8(cfg.min_profit_bps);
    let buffer = bps_to_fixed8_full(cfg.buffer_bps);
    let now_fn = || crate::producer::now_ms();

    info!(
        fee_keep_per_leg = %fee_keep_per_leg,
        min_profit = %min_profit_threshold,
        buffer = %buffer,
        budget = %cfg.budget,
        "Consumer started"
    );

    let mut opp_dropped: u64 = 0;
    while let Ok(sid) = cfg.trigger_rx.recv() {
        let now = now_fn();
        let triangle_ids = cfg.triangle_index.triangles_for_symbol(sid);
        for &tid in triangle_ids {
            let triangle = &cfg.triangle_index.triangles[tid.0 as usize];
            triangles_evaluated.fetch_add(1, Ordering::Relaxed);

            match evaluate_triangle(
                triangle,
                &cfg.universe,
                &cfg.orderbook,
                cfg.budget,
                buffer,
                fee_keep_per_leg,
                now,
                cfg.price_staleness_ms,
            ) {
                EvalResult::Opportunity(opp, snaps) => {
                    if opp.net_profit_ratio > min_profit_threshold {
                        opportunities_found.fetch_add(1, Ordering::Relaxed);
                        let opp_with_id = Opportunity {
                            triangle_id: tid,
                            ..opp
                        };
                        // Emit full detail to backtest logger (best-effort,
                        // try_send so hot path never blocks).
                        if let Some(raw_tx) = &cfg.opp_raw_tx {
                            let raw = OpportunityRaw {
                                ts_ms: now,
                                triangle_id: tid,
                                leg_a_symbol_id: triangle.leg_a.symbol_id,
                                leg_b_symbol_id: triangle.leg_b.symbol_id,
                                leg_c_symbol_id: triangle.leg_c.symbol_id,
                                leg_a_side: triangle.leg_a.side,
                                leg_b_side: triangle.leg_b.side,
                                leg_c_side: triangle.leg_c.side,
                                snap_a: snaps[0],
                                snap_b: snaps[1],
                                snap_c: snaps[2],
                                net_profit_raw: opp.net_profit_ratio.raw(),
                                max_amount_in_raw: opp.max_amount_in.raw(),
                                budget_raw: cfg.budget.raw(),
                            };
                            let _ = raw_tx.try_send(raw);
                        }
                        if cfg.opp_tx.try_send(opp_with_id).is_err() {
                            opp_dropped += 1;
                            if opp_dropped.is_power_of_two() {
                                warn!(
                                    dropped_total = opp_dropped,
                                    "opp_tx full — dropping opportunity (Trade Executor lagging?)"
                                );
                            }
                        }
                    }
                }
                EvalResult::SkipStale => {
                    stale_price_skips.fetch_add(1, Ordering::Relaxed);
                }
                EvalResult::SkipNoData | EvalResult::SkipFilters => {}
            }
        }
    }

    info!(
        triangles_evaluated = triangles_evaluated.load(Ordering::Relaxed),
        opportunities_found = opportunities_found.load(Ordering::Relaxed),
        stale_skips = stale_price_skips.load(Ordering::Relaxed),
        opp_dropped = opp_dropped,
        "Consumer loop exiting (trigger channel closed)"
    );
    Ok(())
}

enum EvalResult {
    /// Found a profitable opp + the 3 snaps used (for offline replay logging).
    Opportunity(Opportunity, [BookSnapshot; 3]),
    SkipNoData,
    SkipStale,
    SkipFilters,
}

/// Evaluate one triangle: simulate 3-leg trade with budget, apply LOT_SIZE
/// truncation per leg, compute net profit ratio.
///
/// **Fee model** (fix Gemini Module 7 CRITICAL): Binance deducts the trading
/// fee from the asset RECEIVED on each leg. So the per-leg multiplier is
/// `(1 - fee)`, applied INSIDE `leg_walk` before returning the leg's output.
/// This avoids the "insufficient balance" bug where leg-2/3 orders try to
/// trade more qty than the bot actually holds after leg-1's fee deduction.
///
/// **Truncation bias fix**: `leg_walk` returns `(amount_in_used, amount_out)`.
/// `amount_in_used` is the actual amount of input asset spent post-LOT_SIZE
/// truncation (may be less than the input if step_size truncates the qty).
/// `profit_ratio` uses `amount_in_used` as denominator (not the original
/// budget) — same fix as the Python reference identified in the 2026-05-08
/// audit (Decimal*float bug aftermath).
///
/// Inline / branch-heavy by design — hot path target <50µs per call.
fn evaluate_triangle(
    triangle: &Triangle,
    universe: &SymbolUniverse,
    orderbook: &Orderbook,
    budget: Fixed8,
    buffer: Fixed8,
    fee_keep_per_leg: Fixed8,
    now_ms: u64,
    staleness_ms: u64,
) -> EvalResult {
    // Kill-switch: if any leg's symbol is currently marked invalid (last WS
    // frame failed to parse), skip the entire triangle to avoid eval'ing on
    // potentially stale data. Cleared automatically on next valid frame.
    if orderbook.is_invalid(triangle.leg_a.symbol_id)
        || orderbook.is_invalid(triangle.leg_b.symbol_id)
        || orderbook.is_invalid(triangle.leg_c.symbol_id)
    {
        return EvalResult::SkipNoData;
    }

    // Read all 3 slots atomically.
    let snap_a = match orderbook.read_slot(triangle.leg_a.symbol_id) {
        Some(s) => s,
        None => return EvalResult::SkipNoData,
    };
    let snap_b = match orderbook.read_slot(triangle.leg_b.symbol_id) {
        Some(s) => s,
        None => return EvalResult::SkipNoData,
    };
    let snap_c = match orderbook.read_slot(triangle.leg_c.symbol_id) {
        Some(s) => s,
        None => return EvalResult::SkipNoData,
    };

    if snap_a.timestamp_ms + staleness_ms < now_ms
        || snap_b.timestamp_ms + staleness_ms < now_ms
        || snap_c.timestamp_ms + staleness_ms < now_ms
    {
        return EvalResult::SkipStale;
    }

    let info_a = &universe.symbols[triangle.leg_a.symbol_id.0 as usize];
    let info_b = &universe.symbols[triangle.leg_b.symbol_id.0 as usize];
    let info_c = &universe.symbols[triangle.leg_c.symbol_id.0 as usize];

    let leg_a_qty = leg_qty_buffered(&snap_a, triangle.leg_a.side, buffer);
    let leg_b_qty = leg_qty_buffered(&snap_b, triangle.leg_b.side, buffer);
    let leg_c_qty = leg_qty_buffered(&snap_c, triangle.leg_c.side, buffer);
    if leg_a_qty.is_zero() || leg_b_qty.is_zero() || leg_c_qty.is_zero() {
        return EvalResult::SkipNoData;
    }

    // Walk 3 legs. Each leg returns (amount_in_used, amount_out_post_fee).
    let (used_a, out_a) =
        match leg_walk(budget, &snap_a, triangle.leg_a.side, info_a, leg_a_qty, fee_keep_per_leg) {
            Some(x) => x,
            None => return EvalResult::SkipFilters,
        };
    let (_used_b, out_b) =
        match leg_walk(out_a, &snap_b, triangle.leg_b.side, info_b, leg_b_qty, fee_keep_per_leg) {
            Some(x) => x,
            None => return EvalResult::SkipFilters,
        };
    let (_used_c, out_c) =
        match leg_walk(out_b, &snap_c, triangle.leg_c.side, info_c, leg_c_qty, fee_keep_per_leg) {
            Some(x) => x,
            None => return EvalResult::SkipFilters,
        };

    // Net profit ratio uses `used_a` (actual amount of start_asset spent
    // after leg-1's LOT_SIZE truncation) as denominator — eliminates the
    // truncation-bias false negatives that the Python reference had.
    let profit_abs = match out_c.checked_sub(used_a) {
        Some(x) => x,
        None => return EvalResult::SkipFilters,
    };
    let profit_ratio = match profit_abs.checked_div(used_a) {
        Some(x) => x,
        None => return EvalResult::SkipFilters,
    };

    EvalResult::Opportunity(
        Opportunity {
            triangle_id: TriangleId(0),
            net_profit_ratio: profit_ratio,
            max_amount_in: used_a,
            timestamp_ms: now_ms,
        },
        [snap_a, snap_b, snap_c],
    )
}

/// Apply buffer to the top-of-book qty for the relevant side.
#[inline]
fn leg_qty_buffered(snap: &BookSnapshot, side: Side, buffer: Fixed8) -> Fixed8 {
    let raw_qty = match side {
        Side::Buy => snap.ask_qty, // we buy at ask, qty available is ask_qty
        Side::Sell => snap.bid_qty,
    };
    raw_qty.checked_mul(buffer).unwrap_or(Fixed8::ZERO)
}

/// Walk one leg: trade `amount_in` of "from" asset for "to" asset.
/// Apply LOT_SIZE / minQty / minNotional filters AND per-leg trading fee.
///
/// Returns `Some((amount_in_used, amount_out_post_fee))` on success:
/// - `amount_in_used` is the actual portion of `amount_in` consumed after
///   LOT_SIZE truncation (≤ amount_in; the difference is "dust" left over).
/// - `amount_out_post_fee` is the asset received after Binance's fee deduction.
///
/// Returns `None` if any filter (minQty, minNotional, available_qty) fails.
#[inline]
fn leg_walk(
    amount_in: Fixed8,
    snap: &BookSnapshot,
    side: Side,
    info: &crate::symbol_info::SymbolInfo,
    available_qty: Fixed8,
    fee_keep: Fixed8,
) -> Option<(Fixed8, Fixed8)> {
    match side {
        Side::Buy => {
            // amount_in is "quote" (e.g. USDT), we buy "base" at ask price.
            // qty (base) = amount_in / price, truncated to step_size.
            let price = snap.ask;
            if price.is_zero() {
                return None;
            }
            let raw_qty = amount_in.checked_div(price)?;
            let qty = raw_qty.truncate_to_step(info.step_size).ok()?;
            if qty < info.min_qty || qty > available_qty {
                return None;
            }
            let notional = qty.checked_mul(price)?;
            if notional < info.min_notional {
                return None;
            }
            // Fee is taken from the RECEIVED asset (base) on a Buy.
            let amount_out = qty.checked_mul(fee_keep)?;
            Some((notional, amount_out))
        }
        Side::Sell => {
            // amount_in is "base", we sell at bid price.
            let qty = amount_in.truncate_to_step(info.step_size).ok()?;
            if qty < info.min_qty || qty > available_qty {
                return None;
            }
            let price = snap.bid;
            let amount_out_pre_fee = qty.checked_mul(price)?;
            if amount_out_pre_fee < info.min_notional {
                return None;
            }
            // Fee is taken from the RECEIVED asset (quote) on a Sell.
            let amount_out = amount_out_pre_fee.checked_mul(fee_keep)?;
            Some((qty, amount_out))
        }
    }
}

/// Convert basis-points (e.g. 7500 = 0.075%) into a Fixed8 multiplier
/// representing `(1 - fee)`, used as a per-leg "amount kept" multiplier.
fn compute_fee_multiplier(bps_x100: u32) -> Fixed8 {
    // bps_x100 = 7500 means fee = 7500 / 10_000_000 = 0.00075 (0.075%)
    // amount kept = 1 - fee = 0.99925
    let fee_raw = (bps_x100 as i64) * 10; // *10 to scale to 1e8 (since 7500*10 = 75000, /1e8 = 0.00075)
    let fee = Fixed8::from_raw(fee_raw);
    Fixed8::ONE.checked_sub(fee).unwrap_or(Fixed8::ONE)
}

/// Convert basis points (1 bps = 0.01%) to Fixed8 ratio (e.g. 5 bps → 0.0005).
fn bps_to_fixed8(bps: u32) -> Fixed8 {
    Fixed8::from_raw((bps as i64) * 10_000)
}

/// Convert basis points (1 bps = 0.01%) to Fixed8 multiplier (e.g. 8000 bps → 0.8).
fn bps_to_fixed8_full(bps: u32) -> Fixed8 {
    Fixed8::from_raw((bps as i64) * 10_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fee_multiplier_75_bps_x100_equals_99_925_pct() {
        let m = compute_fee_multiplier(7500); // 0.075% fee
        // expected 1 - 0.00075 = 0.99925
        assert_eq!(m, Fixed8::from_raw(99_925_000)); // = 0.99925
    }

    #[test]
    fn fee_multiplier_three_leg_compound() {
        // (1 - 0.00075)^3 = 0.99925^3 ≈ 0.99775168...
        let f = compute_fee_multiplier(7500);
        let triple = f.checked_mul(f).unwrap().checked_mul(f).unwrap();
        // truncate at 8 decimals
        let expected = Fixed8::from_raw(99_775_168); // 0.99775168
        // tolerance 1 ULP for truncation
        let diff = if triple > expected {
            triple - expected
        } else {
            expected - triple
        };
        assert!(diff <= Fixed8::from_raw(2), "diff = {}", diff);
    }

    #[test]
    fn bps_to_fixed8_5_bps_equals_0_0005() {
        let v = bps_to_fixed8(5);
        // 5 bps = 0.05% = 0.0005
        assert_eq!(v, Fixed8::from_raw(50_000));
    }

    #[test]
    fn bps_to_fixed8_full_8000_equals_0_8() {
        let v = bps_to_fixed8_full(8000);
        assert_eq!(v, Fixed8::from_raw(80_000_000)); // 0.8
    }
}
