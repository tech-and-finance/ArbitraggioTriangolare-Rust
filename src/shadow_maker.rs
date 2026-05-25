//! Shadow Maker Hybrid (Modulo 17) — simulates maker-hybrid strategy on live data.
//!
//! ## Strategy
//!
//! - **Leg 1**: limit order at current best bid/ask (passive maker)
//!   - For BUY side: limit at best bid (wait for someone to sell down to us)
//!   - For SELL side: limit at best ask (wait for someone to buy up to us)
//! - Wait `MAKER_WAIT_MS` (default 100ms) for fill simulation
//! - **Fill check**: if the book has *crossed* our limit price within the wait
//!   window, simulate a maker fill at the limit price
//!   - BUY filled if `best_ask(t+wait) <= our_bid(t0)`
//!   - SELL filled if `best_bid(t+wait) >= our_ask(t0)`
//! - If filled: execute legs 2+3 as taker market orders, sleep `TAKER_LEGS_MS`
//!   then read live orderbook and compute final realized PnL
//! - If not filled: log "skipped" record (no PnL, no capital risk)
//!
//! ## Fee structure (assumes Binance VIP1)
//!
//! - Leg 1 maker: rebate -0.5 bps (configured as `MAKER_FEE_BPS_X100 = -50`)
//! - Leg 2 taker: +7.5 bps
//! - Leg 3 taker: +7.5 bps
//! - Total: 14.5 bps vs baseline taker 22.5 → recovery 8 bps per filled opp
//!
//! ## Output
//!
//! JSONL records to `/home/ubuntu/depth-data/shadow-maker-YYYY-MM-DD-HH.jsonl`
//! with extra `status` field ("filled" | "skipped") for fill-rate analysis.
//!
//! Zero impact on hot path, zero capital risk — runs as spawned task.

use crate::consumer::Opportunity;
use crate::fixed8::Fixed8;
use crate::orderbook::Orderbook;
use crate::symbol_info::SymbolUniverse;
use crate::triangle_index::{Side, TriangleIndex};
use chrono::DateTime;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;

const SHADOW_DIR: &str = "/home/ubuntu/depth-data";

/// Wait window for simulated maker leg 1 fill (ms).
pub const MAKER_WAIT_MS: u64 = 100;

/// Time to execute legs 2+3 sequentially as taker (ms).
pub const TAKER_LEGS_MS: u64 = 16;

/// Maker fee in BPS × 1000 (raw scaling consistent with `shadow_trader.rs`).
/// Negative = rebate. VIP1 maker rebate: -0.5 bps → -500.
/// (fee_raw_Fixed8 = const × 10; SCALE=1e8 ⇒ 5000/1e8 = 0.00005 = 0.5 bps)
pub const MAKER_FEE_BPS_X1000: i64 = -500;

/// Taker fee in BPS × 1000. Baseline 7.5 bps → 7500.
pub const TAKER_FEE_BPS_X1000: u32 = 7500;

#[derive(Clone)]
pub struct ShadowMaker {
    pub universe: Arc<SymbolUniverse>,
    pub triangle_index: Arc<TriangleIndex>,
    pub orderbook: Arc<Orderbook>,
    pub maker_keep: Fixed8,
    pub taker_keep: Fixed8,
    pub maker_wait_ms: u64,
    pub taker_legs_ms: u64,
}

impl ShadowMaker {
    pub fn new(
        universe: Arc<SymbolUniverse>,
        triangle_index: Arc<TriangleIndex>,
        orderbook: Arc<Orderbook>,
        maker_wait_ms: u64,
        taker_legs_ms: u64,
    ) -> Self {
        // Maker keep = 1 - maker_fee. With negative fee (rebate), keep > 1.
        let maker_fee = Fixed8::from_raw(MAKER_FEE_BPS_X1000.saturating_mul(10));
        let maker_keep = Fixed8::ONE.checked_sub(maker_fee).unwrap_or(Fixed8::ONE);

        let taker_fee = Fixed8::from_raw((TAKER_FEE_BPS_X1000 as i64).saturating_mul(10));
        let taker_keep = Fixed8::ONE.checked_sub(taker_fee).unwrap_or(Fixed8::ONE);

        Self {
            universe,
            triangle_index,
            orderbook,
            maker_keep,
            taker_keep,
            maker_wait_ms,
            taker_legs_ms,
        }
    }

    /// Schedule a shadow-maker trade. Fires-and-forgets.
    pub fn submit(&self, opp: Opportunity) {
        let sm = self.clone();
        tokio::spawn(async move {
            sm.run_shadow(opp).await;
        });
    }

    async fn run_shadow(&self, opp: Opportunity) {
        let triangle = match self.triangle_index.triangles.get(opp.triangle_id.0 as usize) {
            Some(t) => t,
            None => return,
        };

        // Capture leg 1 limit price at t=0
        let snap_a_t0 = match self.orderbook.read_slot(triangle.leg_a.symbol_id) {
            Some(s) => s,
            None => return,
        };

        // Determine maker limit price: BUY at best bid, SELL at best ask.
        let limit_price_a = match triangle.leg_a.side {
            Side::Buy => snap_a_t0.bid,
            Side::Sell => snap_a_t0.ask,
        };
        if limit_price_a.is_zero() {
            return;
        }

        // Wait for fill simulation window
        tokio::time::sleep(Duration::from_millis(self.maker_wait_ms)).await;

        // Re-read leg 1 orderbook and check if book crossed our limit price
        let snap_a_t1 = match self.orderbook.read_slot(triangle.leg_a.symbol_id) {
            Some(s) => s,
            None => return,
        };

        // Fill heuristic (peer-review feedback applied 2026-05-11):
        // Limit BUY at our_bid_t0 is plausibly filled if the top bid has moved
        // DOWN below our level (someone matched at our price level, the queue
        // ahead got eaten). Same logic mirrored for SELL.
        // This is still upper bound: ignores queue position depth ahead of us.
        let filled = match triangle.leg_a.side {
            Side::Buy => !snap_a_t1.bid.is_zero() && snap_a_t1.bid.raw() < limit_price_a.raw(),
            Side::Sell => !snap_a_t1.ask.is_zero() && snap_a_t1.ask.raw() > limit_price_a.raw(),
        };

        let total_wait_so_far = self.maker_wait_ms;
        let now_ms_t1 = Self::now_ms();

        let start_name = self
            .universe
            .assets
            .get(triangle.start.0 as usize)
            .map(|s| s.as_str())
            .unwrap_or("?");
        let b_name = self
            .universe
            .assets
            .get(triangle.b.0 as usize)
            .map(|s| s.as_str())
            .unwrap_or("?");
        let c_name = self
            .universe
            .assets
            .get(triangle.c.0 as usize)
            .map(|s| s.as_str())
            .unwrap_or("?");

        let detected_bps = opp.net_profit_ratio.raw() as f64 / 10_000.0;

        if !filled {
            // Skipped: limit didn't fill within window, no PnL, no capital risk
            self.write_record(
                opp.timestamp_ms,
                now_ms_t1,
                total_wait_so_far,
                opp.triangle_id.0 as u64,
                start_name,
                b_name,
                c_name,
                detected_bps,
                0.0,
                0.0,
                opp.max_amount_in.to_string_trimmed().as_str(),
                "skipped",
            );
            return;
        }

        // Filled: now execute legs 2+3 taker market. Sleep then re-read book.
        tokio::time::sleep(Duration::from_millis(self.taker_legs_ms)).await;

        let snap_b = match self.orderbook.read_slot(triangle.leg_b.symbol_id) {
            Some(s) => s,
            None => return,
        };
        let snap_c = match self.orderbook.read_slot(triangle.leg_c.symbol_id) {
            Some(s) => s,
            None => return,
        };

        let budget = opp.max_amount_in;
        let mut amt = budget;

        // Leg 1: maker, fill at our limit price, with maker_keep (rebate adds value)
        amt = match triangle.leg_a.side {
            Side::Buy => match amt.checked_div(limit_price_a) {
                Some(v) => match v.checked_mul(self.maker_keep) {
                    Some(x) => x,
                    None => return,
                },
                None => return,
            },
            Side::Sell => match amt.checked_mul(limit_price_a) {
                Some(v) => match v.checked_mul(self.maker_keep) {
                    Some(x) => x,
                    None => return,
                },
                None => return,
            },
        };
        if amt.is_zero() {
            return;
        }

        // Legs 2 and 3: taker market at current prices
        for (side, snap) in [
            (triangle.leg_b.side, &snap_b),
            (triangle.leg_c.side, &snap_c),
        ] {
            amt = match side {
                Side::Buy => {
                    if snap.ask.is_zero() {
                        return;
                    }
                    match amt.checked_div(snap.ask) {
                        Some(v) => match v.checked_mul(self.taker_keep) {
                            Some(x) => x,
                            None => return,
                        },
                        None => return,
                    }
                }
                Side::Sell => match amt.checked_mul(snap.bid) {
                    Some(v) => match v.checked_mul(self.taker_keep) {
                        Some(x) => x,
                        None => return,
                    },
                    None => return,
                },
            };
            if amt.is_zero() {
                return;
            }
        }

        let profit_abs = match amt.checked_sub(budget) {
            Some(x) => x,
            None => return,
        };
        let profit_ratio = match profit_abs.checked_div(budget) {
            Some(x) => x,
            None => return,
        };

        let total_y_ms = self.maker_wait_ms + self.taker_legs_ms;
        let now_ms_t2 = Self::now_ms();
        let shadow_bps = profit_ratio.raw() as f64 / 10_000.0;
        let delta_bps = shadow_bps - detected_bps;

        self.write_record(
            opp.timestamp_ms,
            now_ms_t2,
            total_y_ms,
            opp.triangle_id.0 as u64,
            start_name,
            b_name,
            c_name,
            detected_bps,
            shadow_bps,
            delta_bps,
            budget.to_string_trimmed().as_str(),
            "filled",
        );
    }

    fn write_record(
        &self,
        opp_ts: u64,
        now_ms: u64,
        total_y_ms: u64,
        tid: u64,
        a: &str,
        b: &str,
        c: &str,
        detected_bps: f64,
        shadow_bps: f64,
        delta_bps: f64,
        budget: &str,
        status: &str,
    ) {
        let line = format!(
            r#"{{"opp_ts":{},"shadow_ts":{},"y_ms":{},"tid":{},"path":"{}->{}->{}->{}","detected_bps":{:.4},"shadow_bps":{:.4},"delta_bps":{:.4},"budget":"{}","status":"{}"}}"#,
            opp_ts, now_ms, total_y_ms, tid, a, b, c, a, detected_bps, shadow_bps, delta_bps, budget, status
        );

        let dt = DateTime::<chrono::Utc>::from_timestamp((now_ms / 1000) as i64, 0)
            .unwrap_or_else(chrono::Utc::now);
        let hour = dt.format("%Y-%m-%d-%H").to_string();
        let path = format!("{}/shadow-maker-W{}-{}.jsonl", SHADOW_DIR, self.maker_wait_ms, hour);
        let result = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .and_then(|mut f| writeln!(f, "{}", line));
        if let Err(e) = result {
            warn!(error = %e, path = %path, "shadow-maker: write failed");
        }
    }

    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
}
