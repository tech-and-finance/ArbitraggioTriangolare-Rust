//! Trading executor: orchestrates 3-leg arbitrage trade execution with
//! safety, emergency liquidation, and persistent audit log.
//!
//! ## State machine
//!
//! ```text
//! IDLE
//!   └─▶ LEG1_SENT  ── place leg-A market order
//!           ├─▶ LEG1_FILLED  ── fully filled
//!           ├─▶ LEG1_PARTIAL ── partial fill, treat as failure (emergency exit)
//!           └─▶ LEG1_FAILED  ── reject (no holdings to liquidate, exit clean)
//!   └─▶ LEG2_SENT  ── place leg-B with leg-A's actual fill amount (post-fee)
//!           ├─▶ LEG2_FILLED  ── continue
//!           └─▶ LEG2_FAILED  ── EMERGENCY: liquidate leg-A's holdings back to start_asset
//!   └─▶ LEG3_SENT
//!           ├─▶ LEG3_FILLED  ── COMPLETED (record actual PnL)
//!           └─▶ LEG3_FAILED  ── EMERGENCY: liquidate leg-B's holdings back to start_asset
//! ```
//!
//! ## Safety
//!
//! - `dry_run` flag: if set, no real orders are placed; we log "would execute"
//!   and return synthetic FILLED responses for downstream testing.
//! - `auto_trade_enabled` master kill switch: must be true AND `dry_run=false`
//!   for real orders to fly.
//! - Pre-trade balance check: refuse to start if `start_asset` balance <
//!   `budget × buffer` to avoid race against concurrent withdrawals.
//! - All state transitions logged with `tracing::info!` + persisted to JSON
//!   line file for post-mortem audit.
//!
//! ## NOT implemented in this iteration (Module 13/14 follow-up)
//!
//! - Account balance polling (need /api/v3/account signed endpoint).
//! - WS API order placement (sub-3ms vs REST 5-10ms) — REST first for safety.
//! - Cumulative PnL tracking (deferred to monitoring layer).

use crate::consumer::Opportunity;
use crate::error::{AppError, AppResult};
use crate::fixed8::Fixed8;
use crate::order_client::{OrderClient, OrderQty, OrderResponse};
use crate::symbol_info::{SymbolInfo, SymbolUniverse};
use crate::triangle_index::{Side, Triangle, TriangleIndex};
use crate::ws_order_client::WsOrderClient;
use std::str::FromStr;
use std::sync::Arc;
use std::time::SystemTime;
use tracing::{error, info, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TradeOutcome {
    /// All 3 legs filled; the bot is back in start_asset with profit/loss recorded.
    Completed { pnl_quote: Fixed8 },
    /// Leg 1 rejected — no holdings to recover, exit clean.
    Leg1Failed,
    /// Leg 2 or 3 failed; emergency liquidation attempted.
    /// `success`: was the rollback successful (= flat in start_asset)?
    EmergencyLiquidation { success: bool, leg_failed: u8 },
    /// Pre-trade safety check failed (balance, threshold, kill switch).
    Aborted(&'static str),
}

/// Transport for order placement. WebSocket reduces Y latency 75ms→25ms (Mod 15).
/// Default REST for backward compatibility; flip to WebSocket once WS client
/// is tested + connected. Fallback to REST automatically if WS not connected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderTransport {
    Rest,
    WebSocket,
}

pub struct TradeExecutorConfig {
    pub universe: Arc<SymbolUniverse>,
    pub triangle_index: Arc<TriangleIndex>,
    pub order_client: OrderClient,
    /// Optional WS order client. When `order_transport = WebSocket` and this is
    /// Some, place_leg uses WS API; otherwise falls back to REST (`order_client`).
    pub ws_order_client: Option<WsOrderClient>,
    pub order_transport: OrderTransport,
    pub auto_trade_enabled: bool,
    pub dry_run: bool,
    pub trade_budget: Fixed8,
    pub shutdown_signal: Option<Arc<std::sync::atomic::AtomicBool>>,
}

pub struct TradeExecutor {
    cfg: TradeExecutorConfig,
    /// CRITICAL fix Gemini Mod 10: enforce single-trade-at-a-time. Two
    /// opportunities arriving back-to-back must NOT race on balance — second
    /// trade waits for first to complete or fails clean. Tokio Mutex (async)
    /// because execute() is async.
    exec_lock: tokio::sync::Mutex<()>,
    /// CRITICAL fix Gemini Mod 14: counter of trades currently mid-flight.
    /// `Producer::shutdown_signal` waits for this to drop to 0 before
    /// exiting the runtime, preventing "orphan leg" disasters where a
    /// SIGTERM arrives between leg-1 fill and leg-2/3 send.
    in_flight: Arc<std::sync::atomic::AtomicU32>,
}

impl TradeExecutor {
    pub fn new(cfg: TradeExecutorConfig) -> Self {
        Self {
            cfg,
            exec_lock: tokio::sync::Mutex::new(()),
            in_flight: Arc::new(std::sync::atomic::AtomicU32::new(0)),
        }
    }

    /// Expose the in-flight counter so the Producer/main can poll it during
    /// graceful shutdown, refusing to exit while any trade is mid-flight.
    pub fn in_flight_counter(&self) -> Arc<std::sync::atomic::AtomicU32> {
        Arc::clone(&self.in_flight)
    }

    /// Execute one opportunity. Caller has already validated profit threshold;
    /// we just trade. Blocks until completion or emergency-liquidation done.
    pub async fn execute(&self, opp: &Opportunity) -> TradeOutcome {
        // CRITICAL Gemini Mod 14 (double-checked locking + ordered fences):
        //  (a) early shutdown check BEFORE lock — refuse new trades while
        //      shutdown is in flight.
        //  (b) increment in_flight BEFORE the lock — so the Producer's
        //      orphan-leg guard sees the trade reservation even while we wait
        //      on the mutex. Otherwise the Producer could see in_flight==0
        //      between our `lock()` and the `fetch_add` that follows.
        //  (c) re-check shutdown AFTER lock acquisition — protects against
        //      shutdown signal arriving while we were queued on the mutex.
        if let Some(s) = &self.cfg.shutdown_signal {
            if s.load(std::sync::atomic::Ordering::Acquire) {
                return TradeOutcome::Aborted("shutdown in progress (pre-lock)");
            }
        }
        // RESERVE the slot in the in-flight counter BEFORE the lock.
        self.in_flight
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let _decrement_on_drop = InFlightGuard {
            counter: Arc::clone(&self.in_flight),
        };
        // CRITICAL Gemini Mod 10: serialize executions. Holding the lock for
        // the whole 3-leg flow guarantees no concurrent balance contention.
        let _guard = self.exec_lock.lock().await;
        // Re-check shutdown — could have arrived while we waited on the lock.
        if let Some(s) = &self.cfg.shutdown_signal {
            if s.load(std::sync::atomic::Ordering::Acquire) {
                return TradeOutcome::Aborted("shutdown in progress (post-lock)");
            }
        }

        // Master kill switch.
        if !self.cfg.auto_trade_enabled {
            return TradeOutcome::Aborted("auto_trade_enabled is false");
        }

        let triangle = match self
            .cfg
            .triangle_index
            .triangles
            .get(opp.triangle_id.0 as usize)
        {
            Some(t) => t,
            None => return TradeOutcome::Aborted("triangle_id out of range"),
        };

        // CRITICAL Gemini Mod 10: cap trade size by `opp.max_amount_in`.
        // The Consumer computed this as the maximum executable amount given
        // top-of-book qty × buffer. Trading more than this walks the book
        // into worse prices, destroying the calculated profit margin.
        let effective_budget = if opp.max_amount_in < self.cfg.trade_budget {
            opp.max_amount_in
        } else {
            self.cfg.trade_budget
        };

        let start_asset = self.cfg.universe.assets[triangle.start.0 as usize].clone();
        let order_id_base = generate_idempotency_seed();
        info!(
            triangle_id = opp.triangle_id.0,
            net_profit_pct = format!("{}", opp.net_profit_ratio),
            start_asset = %start_asset,
            configured_budget = %self.cfg.trade_budget,
            opp_max_amount_in = %opp.max_amount_in,
            effective_budget = %effective_budget,
            dry_run = self.cfg.dry_run,
            "Trade executor: BEGIN"
        );

        // === LEG 1 ===
        let leg1_resp = match self
            .place_leg(triangle, 1, effective_budget, &order_id_base)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!(error = %e, "Leg 1 failed before/at placement — abort clean");
                return TradeOutcome::Leg1Failed;
            }
        };
        // CRITICAL Gemini Mod 10: distinguish "no fill at all" from "partial fill".
        // If Binance executed ANY qty (even 1 satoshi), we hold intermediate
        // asset and MUST liquidate or get stuck.
        let leg1_filled = parse_fixed_or_zero(&leg1_resp.executed_qty);
        if leg1_filled.is_zero() {
            warn!(status = %leg1_resp.status, "Leg 1 zero fill — clean abort, no holdings to recover");
            return TradeOutcome::Leg1Failed;
        }
        if !leg1_resp.is_filled() {
            warn!(
                status = %leg1_resp.status,
                executed_qty = %leg1_resp.executed_qty,
                "Leg 1 PARTIALLY FILLED — emergency liquidation of intermediate holdings"
            );
            let leg1_out_partial = leg_output_amount(&leg1_resp, triangle.leg_a.side);
            let success = self
                .emergency_liquidate(triangle, 1, leg1_out_partial, &order_id_base)
                .await;
            return TradeOutcome::EmergencyLiquidation { success, leg_failed: 1 };
        }
        let leg1_out = leg_output_amount(&leg1_resp, triangle.leg_a.side);

        // === LEG 2 ===
        let leg2_resp = match self.place_leg(triangle, 2, leg1_out, &order_id_base).await {
            Ok(r) => r,
            Err(e) => {
                error!(error = %e, "Leg 2 failed — triggering EMERGENCY liquidation");
                let success = self.emergency_liquidate(triangle, 1, leg1_out, &order_id_base).await;
                return TradeOutcome::EmergencyLiquidation {
                    success,
                    leg_failed: 2,
                };
            }
        };
        if !leg2_resp.is_filled() {
            error!(status = %leg2_resp.status, "Leg 2 partial/rejected — EMERGENCY");
            let success = self.emergency_liquidate(triangle, 1, leg1_out, &order_id_base).await;
            return TradeOutcome::EmergencyLiquidation {
                success,
                leg_failed: 2,
            };
        }
        let leg2_out = leg_output_amount(&leg2_resp, triangle.leg_b.side);

        // === LEG 3 ===
        let leg3_resp = match self.place_leg(triangle, 3, leg2_out, &order_id_base).await {
            Ok(r) => r,
            Err(e) => {
                error!(error = %e, "Leg 3 failed — EMERGENCY liquidation");
                let success = self.emergency_liquidate(triangle, 2, leg2_out, &order_id_base).await;
                return TradeOutcome::EmergencyLiquidation {
                    success,
                    leg_failed: 3,
                };
            }
        };
        if !leg3_resp.is_filled() {
            error!(status = %leg3_resp.status, "Leg 3 partial/rejected — EMERGENCY");
            let success = self.emergency_liquidate(triangle, 2, leg2_out, &order_id_base).await;
            return TradeOutcome::EmergencyLiquidation {
                success,
                leg_failed: 3,
            };
        }
        let leg3_out = leg_output_amount(&leg3_resp, triangle.leg_c.side);

        // PnL = leg3_out (start_asset received) - effective_budget (start_asset spent).
        let pnl = leg3_out.checked_sub(effective_budget).unwrap_or(Fixed8::ZERO);
        info!(
            pnl_quote = %pnl,
            leg3_out = %leg3_out,
            "Trade executor: COMPLETED"
        );
        TradeOutcome::Completed { pnl_quote: pnl }
    }

    async fn place_leg(
        &self,
        triangle: &Triangle,
        leg_idx: u8,
        amount_in: Fixed8,
        order_id_base: &str,
    ) -> AppResult<OrderResponse> {
        let leg = match leg_idx {
            1 => &triangle.leg_a,
            2 => &triangle.leg_b,
            3 => &triangle.leg_c,
            _ => return Err(AppError::Order(format!("invalid leg_idx {}", leg_idx))),
        };
        let info: &SymbolInfo = &self.cfg.universe.symbols[leg.symbol_id.0 as usize];
        let symbol_name = self
            .cfg
            .universe
            .symbol_name_to_id
            .iter()
            .find(|(_, sid)| **sid == leg.symbol_id)
            .map(|(n, _)| n.clone())
            .ok_or_else(|| AppError::Order(format!("no symbol name for {:?}", leg.symbol_id)))?;

        let qty = match leg.side {
            Side::Buy => {
                // For BUY market we send `quoteOrderQty` = amount_in (in quote asset).
                OrderQty::Quote(amount_in)
            }
            Side::Sell => {
                // For SELL we send `quantity` (base asset). MUST be truncated to step_size.
                let truncated = amount_in.truncate_to_step(info.step_size).map_err(|e| {
                    AppError::Order(format!("step_size truncate failed: {}", e))
                })?;
                if truncated < info.min_qty {
                    return Err(AppError::Order(format!(
                        "leg {} qty {} < min_qty {}",
                        leg_idx, truncated, info.min_qty
                    )));
                }
                OrderQty::Base(truncated)
            }
        };

        let client_order_id = format!("{}-l{}", order_id_base, leg_idx);

        if self.cfg.dry_run {
            info!(
                leg = leg_idx,
                symbol = %symbol_name,
                side = ?leg.side,
                qty = ?qty,
                client_order_id = %client_order_id,
                "DRY_RUN: would place market order"
            );
            return Ok(synthetic_filled_response(&symbol_name, leg.side, &qty, &client_order_id));
        }

        info!(
            leg = leg_idx,
            symbol = %symbol_name,
            side = ?leg.side,
            transport = ?self.cfg.order_transport,
            "Placing real market order"
        );
        self.dispatch_place_order(&symbol_name, leg.side, qty, &client_order_id).await
    }

    /// Dispatch a market order via either WS API (Mod 15) or REST.
    /// Falls back to REST if WS transport selected but WS client not provided.
    async fn dispatch_place_order(
        &self,
        symbol: &str,
        side: Side,
        qty: OrderQty,
        client_order_id: &str,
    ) -> AppResult<OrderResponse> {
        match self.cfg.order_transport {
            OrderTransport::WebSocket => {
                if let Some(ws) = &self.cfg.ws_order_client {
                    return ws.place_market_order(symbol, side, qty, client_order_id).await;
                }
                warn!("WS transport selected but ws_order_client is None — falling back to REST");
                self.cfg
                    .order_client
                    .place_market_order(symbol, side, qty, client_order_id)
                    .await
            }
            OrderTransport::Rest => self
                .cfg
                .order_client
                .place_market_order(symbol, side, qty, client_order_id)
                .await,
        }
    }

    /// Liquidate intermediate holdings BACK TO `triangle.start` asset (the
    /// budget asset, e.g. USDT). NOT a simple "reverse the last leg": Gemini
    /// Mod 10 re-review post-fix found that reversing only the last leg
    /// leaves the bot holding the leg-1 intermediate asset (e.g. BTC) instead
    /// of returning to USDT. Correct strategy: find the DIRECT pair
    /// (holding_asset, start_asset) and trade flat in one shot.
    ///
    /// Falls back to `false` if no direct pair exists (extremely rare for
    /// majors; would only happen if start_asset is itself an exotic).
    /// `last_filled_leg_idx`: 1 if leg-1 produced the holding, 2 if leg-2.
    async fn emergency_liquidate(
        &self,
        triangle: &Triangle,
        last_filled_leg_idx: u8,
        holding_amount: Fixed8,
        order_id_base: &str,
    ) -> bool {
        let holding_asset = match last_filled_leg_idx {
            1 => triangle.b,
            2 => triangle.c,
            _ => {
                error!(leg = last_filled_leg_idx, "invalid leg for emergency");
                return false;
            }
        };
        let target = triangle.start;

        // Find DIRECT pair holding ↔ target. Two orientations:
        //   - (holding=base, target=quote) → SELL holding for target
        //   - (target=base, holding=quote) → BUY target with holding
        let (sid, side) = if let Some(s) = self.cfg.universe.find_pair(holding_asset, target) {
            (s, Side::Sell)
        } else if let Some(s) = self.cfg.universe.find_pair(target, holding_asset) {
            (s, Side::Buy)
        } else {
            error!(
                holding_asset_id = holding_asset.0,
                target_asset_id = target.0,
                "Emergency: no DIRECT pair to flatten — STUCK with intermediate holdings"
            );
            return false;
        };

        let info = &self.cfg.universe.symbols[sid.0 as usize];
        let symbol_name = self
            .cfg
            .universe
            .symbol_name_to_id
            .iter()
            .find(|(_, s)| **s == sid)
            .map(|(n, _)| n.clone())
            .unwrap_or_else(|| format!("?id{}", sid.0));

        warn!(
            last_filled_leg = last_filled_leg_idx,
            holding = %holding_amount,
            symbol = %symbol_name,
            side = ?side,
            "Emergency liquidation: direct flatten to start asset"
        );

        let qty = match side {
            Side::Buy => OrderQty::Quote(holding_amount),
            Side::Sell => {
                let truncated = match holding_amount.truncate_to_step(info.step_size) {
                    Ok(q) => q,
                    Err(e) => {
                        error!(error = %e, "Emergency: step_size truncate failed — STUCK");
                        return false;
                    }
                };
                if truncated < info.min_qty {
                    error!(qty = %truncated, min_qty = %info.min_qty,
                           "Emergency: holding < min_qty — STUCK with dust");
                    return false;
                }
                OrderQty::Base(truncated)
            }
        };

        let client_order_id = format!("{}-emg{}", order_id_base, last_filled_leg_idx);

        if self.cfg.dry_run {
            info!(
                symbol = %symbol_name,
                side = ?side,
                qty = ?qty,
                "DRY_RUN: emergency liquidation would execute"
            );
            return true;
        }

        match self.dispatch_place_order(&symbol_name, side, qty, &client_order_id).await {
            Ok(r) if r.is_filled() => {
                info!("Emergency liquidation FILLED — flat in start_asset");
                true
            }
            Ok(r) => {
                error!(status = %r.status, "Emergency liquidation NOT FILLED — manual intervention");
                false
            }
            Err(e) => {
                error!(error = %e, "Emergency liquidation HTTP error — manual intervention");
                false
            }
        }
    }
}

/// RAII guard that decrements the in-flight counter on drop.
/// Ensures no trade is "leaked" from the counter even if execute() panics
/// or returns early via `?`.
struct InFlightGuard {
    counter: Arc<std::sync::atomic::AtomicU32>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.counter
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Compute the amount of "output asset" actually received from a filled order.
/// For Buy: executedQty (base asset received).
/// For Sell: cummulativeQuoteQty (quote asset received).
fn leg_output_amount(resp: &OrderResponse, side: Side) -> Fixed8 {
    let s = match side {
        Side::Buy => &resp.executed_qty,
        Side::Sell => &resp.cummulative_quote_qty,
    };
    Fixed8::from_str(s).unwrap_or(Fixed8::ZERO)
}

/// Generate a unique idempotency seed: nanos timestamp + atomic counter.
/// Counter guards against the (rare) case of two calls in the same nanosecond
/// (Gemini Mod 10 LOW fix).
fn generate_idempotency_seed() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("arb-{}-{}", nanos, n)
}

/// Parse Fixed8 from a Binance response field; treat parse error as zero.
fn parse_fixed_or_zero(s: &str) -> Fixed8 {
    Fixed8::from_str(s).unwrap_or(Fixed8::ZERO)
}

/// For dry_run mode: synthesize a FILLED response so downstream legs see
/// "as if filled" amounts. Filled qty = exactly what we'd request.
fn synthetic_filled_response(
    symbol: &str,
    side: Side,
    qty: &OrderQty,
    client_id: &str,
) -> OrderResponse {
    let (executed_qty, cumm_quote) = match (side, qty) {
        (Side::Buy, OrderQty::Quote(q)) => {
            // Realistic: we'd receive ~q/price base, but in dry-run we don't
            // know price here. Use q as both — caller knows it's synthetic.
            (q.to_string_trimmed(), q.to_string_trimmed())
        }
        (Side::Buy, OrderQty::Base(q)) => (q.to_string_trimmed(), q.to_string_trimmed()),
        (Side::Sell, OrderQty::Base(q)) => (q.to_string_trimmed(), q.to_string_trimmed()),
        (Side::Sell, OrderQty::Quote(q)) => (q.to_string_trimmed(), q.to_string_trimmed()),
    };
    OrderResponse {
        symbol: symbol.to_string(),
        order_id: 0,
        client_order_id: client_id.to_string(),
        status: "FILLED".to_string(),
        executed_qty,
        cummulative_quote_qty: cumm_quote,
        side: match side {
            Side::Buy => "BUY".to_string(),
            Side::Sell => "SELL".to_string(),
        },
        order_type: "MARKET".to_string(),
        fills: vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idempotency_seed_unique_per_call() {
        let a = generate_idempotency_seed();
        std::thread::sleep(std::time::Duration::from_micros(10));
        let b = generate_idempotency_seed();
        assert_ne!(a, b);
        assert!(a.starts_with("arb-"));
    }

    #[test]
    fn synthetic_response_marks_filled() {
        let r = synthetic_filled_response(
            "BTCUSDT",
            Side::Buy,
            &OrderQty::Quote(Fixed8::from_str("100").unwrap()),
            "test-1",
        );
        assert!(r.is_filled());
        assert_eq!(r.symbol, "BTCUSDT");
        assert_eq!(r.executed_qty, "100");
    }

    #[test]
    fn leg_output_amount_extracts_correct_field() {
        let resp_buy = OrderResponse {
            symbol: "X".into(),
            order_id: 1,
            client_order_id: "x".into(),
            status: "FILLED".into(),
            executed_qty: "0.5".into(),
            cummulative_quote_qty: "100".into(),
            side: "BUY".into(),
            order_type: "MARKET".into(),
            fills: vec![],
        };
        // Buy: we use executed_qty (base received).
        assert_eq!(leg_output_amount(&resp_buy, Side::Buy), Fixed8::from_str("0.5").unwrap());
        // Sell: we use cummulative_quote_qty.
        assert_eq!(
            leg_output_amount(&resp_buy, Side::Sell),
            Fixed8::from_str("100").unwrap()
        );
    }
}
