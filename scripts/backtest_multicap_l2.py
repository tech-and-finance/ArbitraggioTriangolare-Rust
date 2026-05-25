#!/usr/bin/env python3
"""
Backtest con L2 walk + multi-cap budget.

Estende `backtest_time_only.py` con:
- Top-of-book L2 walk per simulare slippage real su budget oltre qty L1
- Multi-cap: [22, 50, 100, 150, 200] $ per ogni opportunity → grid di PnL/capture
- Latency scenarios aggiornati post-WS API: 20ms (best WS) / 25ms (median WS) / 40ms (worst WS) / 75ms (REST median)

Per ogni opp:
  for budget in [22, 50, 100, 150, 200]:
    for y_ms in [20, 25, 40, 75]:
      lookup depth20 al ts+y per i 3 leg
      walk book per ognuno → effective fill price
      slippage_bps[leg] = (effective_price - L1_price) / L1_price * 10000
      net_profit = compute con walked prices + 3×fee
      classify CAPTURABLE/EVAPORATED/INSUFFICIENT_LIQUIDITY
"""

import gzip
import json
import os
import sys
import time
from bisect import bisect_left
from collections import defaultdict
from glob import glob

# Y scenarios (3 leg sequential)
Y_SCENARIOS_MS = {
    "ws_best_20ms": 20,
    "ws_median_25ms": 25,
    "ws_worst_40ms": 40,
    "rest_median_75ms": 75,
}

# Budget scenarios in start_asset units (USDT, USDC, FDUSD — all ~$1)
BUDGETS_USD = [22, 50, 100, 150, 200]

FEE_BPS_X100 = 7500  # 0.075% per leg with BNB discount
FEE_KEEP_PER_LEG = 1.0 - (FEE_BPS_X100 / 10_000_000.0)
MIN_PROFIT_BPS_NET = 5
MIN_PROFIT_RATIO = MIN_PROFIT_BPS_NET / 10000.0
MAX_GAP_MS = 500


def load_opportunities(data_dir):
    files = sorted(glob(os.path.join(data_dir, "opportunities-*.jsonl")))
    opps = []
    for fpath in files:
        with open(fpath, "r") as f:
            for line in f:
                try:
                    opps.append(json.loads(line))
                except Exception:
                    continue
    print(f"[opps] Loaded {len(opps)} opportunities from {len(files)} files")
    return opps


def build_lookup_table(opps):
    """lookup[symbol] = list of (target_ts, opp_idx, leg_idx, y_label) sorted by target_ts."""
    lookup = defaultdict(list)
    for opp_idx, opp in enumerate(opps):
        for leg_idx, leg_key in enumerate(["leg_a", "leg_b", "leg_c"]):
            sym = opp[leg_key]["sym"]
            for y_label, y_ms in Y_SCENARIOS_MS.items():
                target_ts = opp["ts"] + y_ms
                lookup[sym].append((target_ts, opp_idx, leg_idx, y_label))
    for sym in lookup:
        lookup[sym].sort(key=lambda t: t[0])
    total = sum(len(v) for v in lookup.values())
    print(f"[lookup] {total} lookups across {len(lookup)} symbols")
    return lookup


def stream_l2_files(data_dir, lookup, opps):
    """
    snaps[opp_idx][y_label][leg_idx] = {
        'ts': recv_ts,
        'bids': [(price, qty), ...top 20],
        'asks': [(price, qty), ...top 20],
    }
    """
    files = sorted(glob(os.path.join(data_dir, "*.tsv.gz")))
    files = [f for f in files if "depth-data-25sym" not in f]

    snaps = [
        {y: [None, None, None] for y in Y_SCENARIOS_MS} for _ in range(len(opps))
    ]
    n_frames = 0
    n_matches = 0
    start = time.time()

    for fpath in files:
        try:
            with gzip.open(fpath, "rt", encoding="utf-8", errors="ignore") as f:
                while True:
                    try:
                        line = f.readline()
                        if not line:
                            break
                    except Exception as e:
                        print(f"  [stream] {os.path.basename(fpath)} CORRUPTED: {e} — skip rest")
                        break
                    n_frames += 1
                    try:
                        tab_idx = line.index("\t")
                        recv_ts = int(line[:tab_idx])
                        payload = line[tab_idx + 1:]
                        frame = json.loads(payload)
                        data = frame.get("data", frame)
                        stream = frame.get("stream", "")
                        symbol = stream.split("@")[0].upper() if stream else data.get("s", "").upper()
                        if not symbol:
                            continue
                        sym_lookups = lookup.get(symbol)
                        if not sym_lookups:
                            continue
                        keys = [t[0] for t in sym_lookups]
                        lo = bisect_left(keys, recv_ts - MAX_GAP_MS)
                        hi = bisect_left(keys, recv_ts + MAX_GAP_MS + 1)
                        if lo >= hi:
                            continue
                        raw_bids = data.get("bids", [])
                        raw_asks = data.get("asks", [])
                        if not raw_bids or not raw_asks:
                            continue
                        # Keep only top 20 levels each side, as (price, qty) float tuples.
                        bids = [(float(p), float(q)) for p, q in raw_bids[:20]]
                        asks = [(float(p), float(q)) for p, q in raw_asks[:20]]
                        snap = {"ts": recv_ts, "bids": bids, "asks": asks}
                        for i in range(lo, hi):
                            target_ts, opp_idx, leg_idx, y_label = sym_lookups[i]
                            cur = snaps[opp_idx][y_label][leg_idx]
                            if cur is None or abs(recv_ts - target_ts) < abs(cur["ts"] - target_ts):
                                snaps[opp_idx][y_label][leg_idx] = snap
                                n_matches += 1
                    except (ValueError, KeyError, json.JSONDecodeError, IndexError):
                        continue
        except Exception as e:
            print(f"  [stream] {os.path.basename(fpath)} OPEN FAILED: {e} — skip file")
            continue
        elapsed = time.time() - start
        print(f"  [stream] {os.path.basename(fpath)} done — {n_frames} fr, {n_matches} match, {elapsed:.1f}s")

    elapsed = time.time() - start
    print(f"[stream] Done in {elapsed:.1f}s: {n_frames} frames, {n_matches} matches")
    return snaps


def walk_book_buy(amount_quote, asks, fee_keep):
    """
    BUY base with quote: walk asks (ascending price), filling as much as possible
    for amount_quote of quote currency.
    Returns: (effective_base_received_post_fee, fully_filled: bool, weighted_avg_price)
    """
    qty_filled = 0.0
    quote_used = 0.0
    for price, qty in asks:
        if price <= 0 or qty <= 0:
            continue
        level_quote = price * qty
        if quote_used + level_quote >= amount_quote:
            # Consume partial of this level
            remaining_quote = amount_quote - quote_used
            partial_qty = remaining_quote / price
            qty_filled += partial_qty
            quote_used = amount_quote
            break
        qty_filled += qty
        quote_used += level_quote
    if quote_used < amount_quote * 0.999:  # insufficient liquidity in depth20
        return 0.0, False, 0.0
    avg_price = quote_used / qty_filled if qty_filled > 0 else 0.0
    return qty_filled * fee_keep, True, avg_price


def walk_book_sell(amount_base, bids, fee_keep):
    """
    SELL base for quote: walk bids (descending price), filling as much as possible
    for amount_base of base currency.
    Returns: (effective_quote_received_post_fee, fully_filled: bool, weighted_avg_price)
    """
    qty_consumed = 0.0
    quote_received = 0.0
    for price, qty in bids:
        if price <= 0 or qty <= 0:
            continue
        if qty_consumed + qty >= amount_base:
            # Partial consume of this level
            remaining_base = amount_base - qty_consumed
            quote_received += remaining_base * price
            qty_consumed = amount_base
            break
        qty_consumed += qty
        quote_received += qty * price
    if qty_consumed < amount_base * 0.999:
        return 0.0, False, 0.0
    avg_price = quote_received / qty_consumed if qty_consumed > 0 else 0.0
    return quote_received * fee_keep, True, avg_price


def replay_opp_l2(opp, snaps_for_y, budget):
    """
    Walk 3 legs with L2 depth for given budget. Returns dict with classification + PnL.
    """
    if any(s is None for s in snaps_for_y):
        return {"classification": "MISSING_L2", "real_profit_bps": None, "slippage_bps": None}

    sides = [opp["leg_a"]["side"], opp["leg_b"]["side"], opp["leg_c"]["side"]]
    snap_a, snap_b, snap_c = snaps_for_y

    # L1 prices for slippage computation (which we'd see at top-of-book only)
    l1_a = snap_a["asks"][0][0] if sides[0] == "Buy" else snap_a["bids"][0][0]
    l1_b = snap_b["asks"][0][0] if sides[1] == "Buy" else snap_b["bids"][0][0]
    l1_c = snap_c["asks"][0][0] if sides[2] == "Buy" else snap_c["bids"][0][0]

    # Walk leg A
    if sides[0] == "Buy":
        out_a, filled_a, avg_a = walk_book_buy(budget, snap_a["asks"], FEE_KEEP_PER_LEG)
    else:
        out_a, filled_a, avg_a = walk_book_sell(budget, snap_a["bids"], FEE_KEEP_PER_LEG)
    if not filled_a or out_a <= 0:
        return {"classification": "INSUFFICIENT_LIQUIDITY", "real_profit_bps": None, "slippage_bps": None, "leg_failed": "a"}

    # Walk leg B with out_a
    if sides[1] == "Buy":
        out_b, filled_b, avg_b = walk_book_buy(out_a, snap_b["asks"], FEE_KEEP_PER_LEG)
    else:
        out_b, filled_b, avg_b = walk_book_sell(out_a, snap_b["bids"], FEE_KEEP_PER_LEG)
    if not filled_b or out_b <= 0:
        return {"classification": "INSUFFICIENT_LIQUIDITY", "real_profit_bps": None, "slippage_bps": None, "leg_failed": "b"}

    # Walk leg C with out_b
    if sides[2] == "Buy":
        out_c, filled_c, avg_c = walk_book_buy(out_b, snap_c["asks"], FEE_KEEP_PER_LEG)
    else:
        out_c, filled_c, avg_c = walk_book_sell(out_b, snap_c["bids"], FEE_KEEP_PER_LEG)
    if not filled_c or out_c <= 0:
        return {"classification": "INSUFFICIENT_LIQUIDITY", "real_profit_bps": None, "slippage_bps": None, "leg_failed": "c"}

    profit = (out_c - budget) / budget
    profit_bps = profit * 10000.0

    # Slippage: avg fill price vs L1 price, in bps, per leg
    def slip_bps(avg, l1, side):
        if l1 <= 0:
            return 0.0
        if side == "Buy":
            # we pay more (avg > l1) on Buy
            return (avg - l1) / l1 * 10000.0
        else:
            # we receive less (avg < l1) on Sell
            return (l1 - avg) / l1 * 10000.0

    slip_total = slip_bps(avg_a, l1_a, sides[0]) + slip_bps(avg_b, l1_b, sides[1]) + slip_bps(avg_c, l1_c, sides[2])

    if profit >= MIN_PROFIT_RATIO:
        cls = "CAPTURABLE"
    elif profit > 0:
        cls = "MARGINAL_POSITIVE"
    else:
        cls = "EVAPORATED"
    return {
        "classification": cls,
        "real_profit_bps": profit_bps,
        "slippage_bps": slip_total,
        "path": f"{opp['start']}->{opp['b']}->{opp['c']}->{opp['start']}",
    }


def percentile(sorted_list, p):
    if not sorted_list:
        return None
    k = int(len(sorted_list) * p / 100)
    return sorted_list[min(k, len(sorted_list) - 1)]


def analyze_scenario(results, label, budget):
    n_total = len(results)
    by_cls = defaultdict(int)
    capturable_profits = []
    capturable_slips = []
    by_path = defaultdict(lambda: {"total": 0, "capturable": 0, "profit_sum": 0.0})

    for r in results:
        by_cls[r["classification"]] += 1
        if r.get("path"):
            by_path[r["path"]]["total"] += 1
        if r["classification"] == "CAPTURABLE":
            capturable_profits.append(r["real_profit_bps"])
            capturable_slips.append(r["slippage_bps"])
            by_path[r["path"]]["capturable"] += 1
            by_path[r["path"]]["profit_sum"] += r["real_profit_bps"]

    capturable_profits.sort()
    capturable_slips.sort()
    n_cap = len(capturable_profits)
    capture_rate = n_cap / n_total * 100 if n_total else 0
    avg_pnl_bps = sum(capturable_profits) / n_cap if n_cap else 0
    avg_slip_bps = sum(capturable_slips) / n_cap if n_cap else 0
    # $ per capture = avg_pnl_bps / 10000 * budget
    avg_pnl_usd = avg_pnl_bps / 10000.0 * budget

    return {
        "label": label,
        "budget": budget,
        "n_total": n_total,
        "by_cls": dict(by_cls),
        "n_capturable": n_cap,
        "capture_rate_pct": capture_rate,
        "avg_pnl_bps": avg_pnl_bps,
        "median_pnl_bps": percentile(capturable_profits, 50) or 0,
        "p95_pnl_bps": percentile(capturable_profits, 95) or 0,
        "avg_slip_bps": avg_slip_bps,
        "avg_pnl_usd_per_cap": avg_pnl_usd,
        "top_paths": sorted(by_path.items(), key=lambda x: -x[1]["capturable"])[:5],
    }


def print_summary_grid(grid):
    """
    grid[y_label][budget] = scenario_dict
    Print compact table for blog/paper.
    """
    print("\n" + "=" * 100)
    print("MULTI-CAP × LATENCY GRID — capture rate / avg PnL bps / avg $/capture / avg slippage bps")
    print("=" * 100)
    header = f"{'Y/Budget':22s}"
    for b in BUDGETS_USD:
        header += f" | ${b:5d}".ljust(15)
    print(header)
    print("-" * len(header))
    for y_label in Y_SCENARIOS_MS:
        row = f"{y_label:22s}"
        for b in BUDGETS_USD:
            s = grid[y_label][b]
            row += f" | {s['capture_rate_pct']:4.1f}% {s['avg_pnl_bps']:5.1f}bps".ljust(15)
        print(row)
    print()
    # Second pass: $/cap and avg slip per cell
    print(f"{'(detail $/cap, slip)':22s}", end="")
    for b in BUDGETS_USD:
        print(f" | ${b:5d}".ljust(15), end="")
    print()
    for y_label in Y_SCENARIOS_MS:
        row = f"{y_label:22s}"
        for b in BUDGETS_USD:
            s = grid[y_label][b]
            row += f" | ${s['avg_pnl_usd_per_cap']:5.3f} slip{s['avg_slip_bps']:4.1f}".ljust(15)
        print(row)


def main():
    data_dir = sys.argv[1] if len(sys.argv) > 1 else "/home/ubuntu/depth-data"
    print(f"[backtest] data_dir = {data_dir}")
    opps = load_opportunities(data_dir)
    if not opps:
        sys.exit(1)
    lookup = build_lookup_table(opps)
    snaps = stream_l2_files(data_dir, lookup, opps)

    grid = {y: {} for y in Y_SCENARIOS_MS}
    for y_label in Y_SCENARIOS_MS:
        for budget in BUDGETS_USD:
            results = [replay_opp_l2(opps[i], snaps[i][y_label], float(budget)) for i in range(len(opps))]
            grid[y_label][budget] = analyze_scenario(results, y_label, budget)
            s = grid[y_label][budget]
            print(
                f"  [{y_label}/${budget}] cap_rate={s['capture_rate_pct']:.2f}% n_cap={s['n_capturable']} "
                f"avg_pnl={s['avg_pnl_bps']:.1f}bps avg_slip={s['avg_slip_bps']:.1f}bps "
                f"${s['avg_pnl_usd_per_cap']:.4f}/cap"
            )

    print_summary_grid(grid)

    # Detailed scenario printout for "interesting" cells
    print("\n=== DETAIL: best case ws_best_20ms × $22 ===")
    s = grid["ws_best_20ms"][22]
    print(f"  by_cls: {s['by_cls']}")
    print(f"  median PnL: {s['median_pnl_bps']:.2f} bps | p95: {s['p95_pnl_bps']:.2f}")
    print(f"  Top paths:")
    for path, st in s["top_paths"]:
        if st["capturable"] > 0:
            avg = st["profit_sum"] / st["capturable"]
            print(f"    {path:50s} total={st['total']} cap={st['capturable']} avg_pnl={avg:.2f}bps")

    print("\n=== DETAIL: median case ws_median_25ms × $100 ===")
    s = grid["ws_median_25ms"][100]
    print(f"  by_cls: {s['by_cls']}")
    print(f"  median PnL: {s['median_pnl_bps']:.2f} bps | p95: {s['p95_pnl_bps']:.2f}")
    for path, st in s["top_paths"]:
        if st["capturable"] > 0:
            avg = st["profit_sum"] / st["capturable"]
            print(f"    {path:50s} total={st['total']} cap={st['capturable']} avg_pnl={avg:.2f}bps")

    print("\n=== DETAIL: REST baseline rest_median_75ms × $22 (current bot) ===")
    s = grid["rest_median_75ms"][22]
    print(f"  by_cls: {s['by_cls']}")
    print(f"  median PnL: {s['median_pnl_bps']:.2f} bps | p95: {s['p95_pnl_bps']:.2f}")


if __name__ == "__main__":
    main()
