//! Shadow Trading (Modulo 16) — live measurement of "would-have-been" PnL
//! without placing real orders.
//!
//! ## Why
//!
//! Backtest historical is bound by L2 dataset resolution (100ms) → aliasing
//! + missing intra-100ms transient opp. Shadow Trading uses the bot's own
//! live orderbook (updated every WS frame ~5-20ms during heavy traffic):
//! after Y ms from detection, re-read the 3 leg snapshots, recompute profit
//! with new prices. Direct measurement of "time evaporation" effect.
//!
//! ## Architecture
//!
//! When `dry_run=true`, after `auto_trade_enabled=false` would abort the
//! real order placement, ShadowTrader spawns a tokio task that:
//!   1. sleeps `y_ms` (simulated execution latency)
//!   2. reads orderbook live for the 3 legs
//!   3. computes profit_ratio with new prices + 3× fee
//!   4. appends JSONL line to `/home/ubuntu/depth-data/shadow-trades-YYYY-MM-DD-HH.jsonl`
//!
//! Zero impact on hot path (spawned task, background). Zero capital risk.

use crate::consumer::Opportunity;
use crate::fixed8::Fixed8;
use crate::orderbook::{BookSnapshot, Orderbook};
use crate::symbol_info::{SymbolInfo, SymbolUniverse};
use crate::triangle_index::{Side, TriangleIndex};
use chrono::DateTime;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;

const SHADOW_DIR: &str = "/home/ubuntu/depth-data";

/// Latency model used for shadow simulation: best/median/worst sequential 3-leg
/// fill time. Pick one (or rotate) to bound the experiment. Default WS API median.
pub const SHADOW_Y_MS: u64 = 25;

/// Fee per leg in basis points × 100 (must match Consumer config).
pub const SHADOW_FEE_BPS_X100: u32 = 7500;

#[derive(Clone)]
pub struct ShadowTrader {
    pub universe: Arc<SymbolUniverse>,
    pub triangle_index: Arc<TriangleIndex>,
    pub orderbook: Arc<Orderbook>,
    pub fee_keep_per_leg: Fixed8,
    /// L1 depth buffer multiplier (Fixed8 ratio, e.g. 0.8 for 8000 bps default).
    /// Mirror of Consumer.buffer — without it shadow is "depth-optimistic" vs prod.
    pub buffer: Fixed8,
    pub y_ms: u64,
}

impl ShadowTrader {
    pub fn new(
        universe: Arc<SymbolUniverse>,
        triangle_index: Arc<TriangleIndex>,
        orderbook: Arc<Orderbook>,
        y_ms: u64,
        buffer_bps: u32,
    ) -> Self {
        // Same fee multiplier as Consumer: 1 - fee per leg.
        let fee_raw = (SHADOW_FEE_BPS_X100 as i64) * 10;
        let fee = Fixed8::from_raw(fee_raw);
        let fee_keep_per_leg = Fixed8::ONE.checked_sub(fee).unwrap_or(Fixed8::ONE);
        // Buffer: same scaling as consumer bps_to_fixed8_full (raw = bps * 10000).
        let buffer = Fixed8::from_raw((buffer_bps as i64) * 10_000);
        Self { universe, triangle_index, orderbook, fee_keep_per_leg, buffer, y_ms }
    }

    /// Schedule a shadow trade for `opp`. Fires-and-forgets a tokio task.
    /// Safe to call from any async context.
    pub fn submit(&self, opp: Opportunity) {
        let st = self.clone();
        tokio::spawn(async move {
            st.run_shadow(opp).await;
        });
    }

    async fn run_shadow(&self, opp: Opportunity) {
        // Sleep Y ms to simulate sequential 3-leg execution time.
        tokio::time::sleep(Duration::from_millis(self.y_ms)).await;

        let triangle = match self.triangle_index.triangles.get(opp.triangle_id.0 as usize) {
            Some(t) => t,
            None => return,
        };

        // Read live orderbook for 3 legs.
        let snap_a = match self.orderbook.read_slot(triangle.leg_a.symbol_id) {
            Some(s) => s,
            None => return,
        };
        let snap_b = match self.orderbook.read_slot(triangle.leg_b.symbol_id) {
            Some(s) => s,
            None => return,
        };
        let snap_c = match self.orderbook.read_slot(triangle.leg_c.symbol_id) {
            Some(s) => s,
            None => return,
        };

        // Symbol filters — mirror Consumer leg_walk for parity.
        let info_a = &self.universe.symbols[triangle.leg_a.symbol_id.0 as usize];
        let info_b = &self.universe.symbols[triangle.leg_b.symbol_id.0 as usize];
        let info_c = &self.universe.symbols[triangle.leg_c.symbol_id.0 as usize];

        // 3-leg walk WITH Binance filters (truncate_to_step + min_qty + min_notional)
        // AND L1 depth check (skip if requested qty > top-of-book available qty).
        let budget = opp.max_amount_in;
        let (status, shadow_bps_opt, used_a) = self.walk_three_legs(
            budget,
            self.buffer,
            (&snap_a, triangle.leg_a.side, info_a),
            (&snap_b, triangle.leg_b.side, info_b),
            (&snap_c, triangle.leg_c.side, info_c),
        );

        // detected_bps always present from Consumer-emitted opp
        let detected_bps = opp.net_profit_ratio.raw() as f64 / 10_000.0;
        // For skipped legs, shadow_bps and delta carry None semantically — we write
        // them as 0.0 with status indicating why; downstream aggregator can filter.
        let shadow_bps = shadow_bps_opt.unwrap_or(0.0);
        let delta_bps = if shadow_bps_opt.is_some() {
            shadow_bps - detected_bps
        } else {
            0.0
        };

        // Path string for diagnostics.
        let start_name = self.universe.assets.get(triangle.start.0 as usize).map(|s| s.as_str()).unwrap_or("?");
        let b_name = self.universe.assets.get(triangle.b.0 as usize).map(|s| s.as_str()).unwrap_or("?");
        let c_name = self.universe.assets.get(triangle.c.0 as usize).map(|s| s.as_str()).unwrap_or("?");

        // JSONL line — adds `status` field for equity-parity audit (filled vs skip reasons).
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let line = format!(
            r#"{{"opp_ts":{},"shadow_ts":{},"y_ms":{},"tid":{},"path":"{}->{}->{}->{}","detected_bps":{:.4},"shadow_bps":{:.4},"delta_bps":{:.4},"budget":"{}","used_a":"{}","status":"{}"}}"#,
            opp.timestamp_ms,
            now_ms,
            self.y_ms,
            opp.triangle_id.0,
            start_name, b_name, c_name, start_name,
            detected_bps,
            shadow_bps,
            delta_bps,
            budget.to_string_trimmed(),
            used_a.to_string_trimmed(),
            status,
        );

        // Append to hourly-rotated file.
        let dt = DateTime::<chrono::Utc>::from_timestamp((now_ms / 1000) as i64, 0)
            .unwrap_or_else(chrono::Utc::now);
        let hour = dt.format("%Y-%m-%d-%H").to_string();
        let path = format!("{}/shadow-trades-Y{}-{}.jsonl", SHADOW_DIR, self.y_ms, hour);
        let result = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .and_then(|mut f| writeln!(f, "{}", line));
        if let Err(e) = result {
            warn!(error = %e, path = %path, "shadow-trader: write failed");
        }
    }

    /// Walk 3 legs applying Binance filters per leg, mirroring Consumer.leg_walk.
    /// Returns (status_string, Some(shadow_bps) on success, used_a):
    ///   - "filled": all 3 legs passed, shadow_bps is real profit ratio in bps
    ///   - "skipped_step_a/b/c": qty < min_qty after step truncation on that leg
    ///   - "skipped_notional_a/b/c": notional < min_notional on that leg
    ///   - "skipped_depth_a/b/c": requested qty > top-of-book available qty
    ///   - "skipped_zero_a/b/c": Fixed8 overflow or division by zero
    fn walk_three_legs(
        &self,
        budget: Fixed8,
        buffer: Fixed8,
        leg_a: (&BookSnapshot, Side, &SymbolInfo),
        leg_b: (&BookSnapshot, Side, &SymbolInfo),
        leg_c: (&BookSnapshot, Side, &SymbolInfo),
    ) -> (&'static str, Option<f64>, Fixed8) {
        // Leg A
        let (used_a, out_a) = match shadow_leg_walk(budget, leg_a.0, leg_a.1, leg_a.2, self.fee_keep_per_leg, buffer) {
            Ok(x) => x,
            Err(reason) => return (leg_status(reason, "a"), None, Fixed8::ZERO),
        };
        // Leg B
        let (_, out_b) = match shadow_leg_walk(out_a, leg_b.0, leg_b.1, leg_b.2, self.fee_keep_per_leg, buffer) {
            Ok(x) => x,
            Err(reason) => return (leg_status(reason, "b"), None, used_a),
        };
        // Leg C
        let (_, out_c) = match shadow_leg_walk(out_b, leg_c.0, leg_c.1, leg_c.2, self.fee_keep_per_leg, buffer) {
            Ok(x) => x,
            Err(reason) => return (leg_status(reason, "c"), None, used_a),
        };
        // Compute profit ratio using used_a as denominator (matches Consumer truncation-bias fix).
        let profit_abs = match out_c.checked_sub(used_a) {
            Some(x) => x,
            None => return ("skipped_zero_c", None, used_a),
        };
        let profit_ratio = match profit_abs.checked_div(used_a) {
            Some(x) => x,
            None => return ("skipped_zero_c", None, used_a),
        };
        let shadow_bps = profit_ratio.raw() as f64 / 10_000.0;
        ("filled", Some(shadow_bps), used_a)
    }
}

/// Result of a per-leg shadow walk: either (amount_in_used, amount_out_post_fee) or skip reason.
#[derive(Debug)]
enum SkipReason {
    Step,
    MinQty,
    MinNotional,
    Depth,
    Zero,
}

fn leg_status(reason: SkipReason, leg: &str) -> &'static str {
    match (reason, leg) {
        (SkipReason::Step, "a") => "skipped_step_a",
        (SkipReason::Step, "b") => "skipped_step_b",
        (SkipReason::Step, _) => "skipped_step_c",
        (SkipReason::MinQty, "a") => "skipped_min_qty_a",
        (SkipReason::MinQty, "b") => "skipped_min_qty_b",
        (SkipReason::MinQty, _) => "skipped_min_qty_c",
        (SkipReason::MinNotional, "a") => "skipped_notional_a",
        (SkipReason::MinNotional, "b") => "skipped_notional_b",
        (SkipReason::MinNotional, _) => "skipped_notional_c",
        (SkipReason::Depth, "a") => "skipped_depth_a",
        (SkipReason::Depth, "b") => "skipped_depth_b",
        (SkipReason::Depth, _) => "skipped_depth_c",
        (SkipReason::Zero, "a") => "skipped_zero_a",
        (SkipReason::Zero, "b") => "skipped_zero_b",
        (SkipReason::Zero, _) => "skipped_zero_c",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::symbol_info::{AssetId, SymbolId};
    use std::str::FromStr;

    fn mk_info(step: &str, min_qty: &str, min_notional: &str) -> SymbolInfo {
        SymbolInfo {
            symbol_id: SymbolId(0),
            base: AssetId(0),
            quote: AssetId(1),
            min_qty: Fixed8::from_str(min_qty).unwrap(),
            step_size: Fixed8::from_str(step).unwrap(),
            min_notional: Fixed8::from_str(min_notional).unwrap(),
            tick_size: Fixed8::from_str("0.01").unwrap(),
        }
    }

    fn mk_snap(bid: &str, ask: &str, bid_qty: &str, ask_qty: &str) -> BookSnapshot {
        BookSnapshot {
            bid: Fixed8::from_str(bid).unwrap(),
            ask: Fixed8::from_str(ask).unwrap(),
            bid_qty: Fixed8::from_str(bid_qty).unwrap(),
            ask_qty: Fixed8::from_str(ask_qty).unwrap(),
            timestamp_ms: 1,
        }
    }

    fn fee_keep() -> Fixed8 {
        Fixed8::from_str("0.99925").unwrap()
    }

    fn buffer_full() -> Fixed8 {
        // 1.0 = no buffer (legacy tests' implicit assumption)
        Fixed8::ONE
    }

    fn buffer_default() -> Fixed8 {
        // 0.8 = 8000 bps (Consumer default)
        Fixed8::from_str("0.8").unwrap()
    }

    #[test]
    fn shadow_leg_buy_filled_normal_case() {
        let snap = mk_snap("91.02", "91.03", "100", "100");
        let info = mk_info("0.001", "0.001", "5");
        let r = shadow_leg_walk(
            Fixed8::from_str("22").unwrap(),
            &snap, Side::Buy, &info, fee_keep(), buffer_full(),
        );
        assert!(r.is_ok());
        let (used, out) = r.unwrap();
        assert!(out > Fixed8::from_str("0.24").unwrap());
        assert!(used > Fixed8::from_str("21").unwrap());
    }

    #[test]
    fn shadow_leg_buy_skipped_depth_when_qty_exceeds_ask_qty() {
        let snap = mk_snap("91.02", "91.03", "100", "0.10");
        let info = mk_info("0.001", "0.001", "5");
        let r = shadow_leg_walk(
            Fixed8::from_str("22").unwrap(),
            &snap, Side::Buy, &info, fee_keep(), buffer_full(),
        );
        assert!(matches!(r, Err(SkipReason::Depth)));
    }

    #[test]
    fn shadow_leg_buy_buffer_makes_depth_check_stricter() {
        // ask_qty=0.30 SOL, buffer=0.8 → available 0.24 SOL.
        // Buying 22 USDT at 91.03 → qty 0.241 SOL >= 0.24 available → skipped_depth.
        let snap = mk_snap("91.02", "91.03", "100", "0.30");
        let info = mk_info("0.001", "0.001", "5");
        let r = shadow_leg_walk(
            Fixed8::from_str("22").unwrap(),
            &snap, Side::Buy, &info, fee_keep(), buffer_default(),
        );
        assert!(matches!(r, Err(SkipReason::Depth)),
            "with buffer 0.8 on 0.30 ask_qty (available 0.24), 0.241 SOL should be rejected");
    }

    #[test]
    fn shadow_leg_buy_skipped_min_notional() {
        let snap = mk_snap("99", "100", "1000", "1000");
        let info = mk_info("0.0001", "0.0001", "20000");
        let r = shadow_leg_walk(
            Fixed8::from_str("22").unwrap(),
            &snap, Side::Buy, &info, fee_keep(), buffer_full(),
        );
        assert!(matches!(r, Err(SkipReason::MinNotional)));
    }

    #[test]
    fn shadow_leg_buy_skipped_min_qty_after_step_truncation() {
        let snap = mk_snap("999999", "1000000", "1000", "1000");
        let info = mk_info("0.0001", "0.0001", "5");
        let r = shadow_leg_walk(
            Fixed8::from_str("22").unwrap(),
            &snap, Side::Buy, &info, fee_keep(), buffer_full(),
        );
        assert!(matches!(r, Err(SkipReason::MinQty)));
    }

    #[test]
    fn shadow_leg_sell_filled_with_idr_scale_price() {
        let snap = mk_snap("1594320", "1596059", "14", "12.59");
        let info = mk_info("0.0001", "0.0001", "20000");
        let r = shadow_leg_walk(
            Fixed8::from_str("0.241").unwrap(),
            &snap, Side::Sell, &info, fee_keep(), buffer_full(),
        );
        assert!(r.is_ok(), "SOLIDR sell should succeed: {:?}", r.err());
        let (qty_used, out_idr) = r.unwrap();
        assert!(out_idr > Fixed8::from_str("383000").unwrap());
        assert!(out_idr < Fixed8::from_str("385000").unwrap());
        assert_eq!(qty_used, Fixed8::from_str("0.241").unwrap());
    }

    #[test]
    fn shadow_leg_sell_skipped_depth_on_thin_bid_qty() {
        let snap = mk_snap("1594320", "1596059", "0.10", "12");
        let info = mk_info("0.0001", "0.0001", "20000");
        let r = shadow_leg_walk(
            Fixed8::from_str("0.5").unwrap(),
            &snap, Side::Sell, &info, fee_keep(), buffer_full(),
        );
        assert!(matches!(r, Err(SkipReason::Depth)));
    }
}

/// Mirror of Consumer.leg_walk but without the buffer (we want pure execution
/// reality — no safety headroom). Returns Err with skip reason instead of None
/// so the caller can record WHICH filter failed for empirical analysis.
///
/// Returns Ok((amount_in_used, amount_out_post_fee)) on success.
fn shadow_leg_walk(
    amount_in: Fixed8,
    snap: &BookSnapshot,
    side: Side,
    info: &SymbolInfo,
    fee_keep: Fixed8,
    buffer: Fixed8,
) -> Result<(Fixed8, Fixed8), SkipReason> {
    match side {
        Side::Buy => {
            let price = snap.ask;
            if price.is_zero() {
                return Err(SkipReason::Zero);
            }
            let raw_qty = amount_in.checked_div(price).ok_or(SkipReason::Zero)?;
            let qty = raw_qty.truncate_to_step(info.step_size).map_err(|_| SkipReason::Step)?;
            if qty < info.min_qty {
                return Err(SkipReason::MinQty);
            }
            // L1 depth check WITH buffer (mirror Consumer.leg_walk's available_qty).
            // available = ask_qty * buffer (e.g. 0.8) — leaves headroom for L2 slippage.
            let available = snap.ask_qty.checked_mul(buffer).ok_or(SkipReason::Zero)?;
            if qty > available {
                return Err(SkipReason::Depth);
            }
            let notional = qty.checked_mul(price).ok_or(SkipReason::Zero)?;
            if notional < info.min_notional {
                return Err(SkipReason::MinNotional);
            }
            // Fee from RECEIVED asset (base) on Buy.
            let amount_out = qty.checked_mul(fee_keep).ok_or(SkipReason::Zero)?;
            Ok((notional, amount_out))
        }
        Side::Sell => {
            let qty = amount_in.truncate_to_step(info.step_size).map_err(|_| SkipReason::Step)?;
            if qty < info.min_qty {
                return Err(SkipReason::MinQty);
            }
            let available = snap.bid_qty.checked_mul(buffer).ok_or(SkipReason::Zero)?;
            if qty > available {
                return Err(SkipReason::Depth);
            }
            let price = snap.bid;
            if price.is_zero() {
                return Err(SkipReason::Zero);
            }
            let amount_out_pre_fee = qty.checked_mul(price).ok_or(SkipReason::Zero)?;
            if amount_out_pre_fee < info.min_notional {
                return Err(SkipReason::MinNotional);
            }
            // Fee from RECEIVED asset (quote) on Sell.
            let amount_out = amount_out_pre_fee.checked_mul(fee_keep).ok_or(SkipReason::Zero)?;
            Ok((qty, amount_out))
        }
    }
}
