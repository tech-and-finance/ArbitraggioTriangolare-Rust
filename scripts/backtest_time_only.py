#!/usr/bin/env python3
"""
Backtest time-only (Option A) — MEMORY-EFFICIENT streaming version.

Strategia:
1. Carica opp JSONL (15k opp, ~10 MB) in memoria.
2. Costruisci `lookup_table[symbol] = sorted list of (target_ts, opp_idx, leg_idx, y_label)`
   per ognuno dei 3 scenari Y (30/75/300 ms) × 3 leg × 15k opp.
3. Stream-parse L2 *.tsv.gz file (in temporal order). Per ogni frame (symbol, recv_ts):
   - Cerca lookup in `lookup_table[symbol]` con `target_ts` ≈ recv_ts (± 500ms)
   - Se match, store snapshot in `snaps[opp_idx][y_label][leg_idx]`
4. End: per ogni opp e Y, se tutti 3 leg snap presenti, replay 3-leg con nuovi prezzi.
5. Aggregate: capture rate, PnL distribution per scenario.

Memory bound: ~15 MB peak (opp + lookup table + snaps).
"""

import gzip
import json
import os
import sys
import time
from bisect import bisect_left, insort
from collections import defaultdict
from glob import glob

Y_SCENARIOS_MS = {"best_30ms": 30, "median_75ms": 75, "worst_300ms": 300}
FEE_BPS_X100 = 7500
FEE_KEEP_PER_LEG = 1.0 - (FEE_BPS_X100 / 10_000_000.0)
MIN_PROFIT_BPS_NET = 5
MIN_PROFIT_RATIO = MIN_PROFIT_BPS_NET / 10000.0
MAX_GAP_MS = 500  # accept L2 snapshot up to 500ms off from target_ts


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
    """
    Build: lookup[symbol] = list of (target_ts, opp_idx, leg_idx, y_label).
    Sorted by target_ts for bisect.
    """
    lookup = defaultdict(list)
    for opp_idx, opp in enumerate(opps):
        for leg_idx, leg_key in enumerate(["leg_a", "leg_b", "leg_c"]):
            sym = opp[leg_key]["sym"]
            for y_label, y_ms in Y_SCENARIOS_MS.items():
                target_ts = opp["ts"] + y_ms
                lookup[sym].append((target_ts, opp_idx, leg_idx, y_label))
    # Sort each list by target_ts
    for sym in lookup:
        lookup[sym].sort(key=lambda t: t[0])
    total_lookups = sum(len(v) for v in lookup.values())
    print(f"[lookup] Built lookup table: {total_lookups} lookups across {len(lookup)} symbols")
    return lookup


def stream_l2_files(data_dir, lookup, opps):
    """
    Stream all *.tsv.gz files in temporal order. For each frame, find matching
    lookups and store the snapshot. Returns:
        snaps[opp_idx][y_label][leg_idx] = (bid, ask, bid_qty, ask_qty)
    """
    files = sorted(glob(os.path.join(data_dir, "*.tsv.gz")))
    files = [f for f in files if "depth-data-25sym" not in f]
    # snaps[opp_idx] = {y_label: [None, None, None]}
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
                        print(f"  [stream] {os.path.basename(fpath)} CORRUPTED at frame {n_frames}: {e} — skipping rest of file")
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
                        bids = data.get("bids", [])
                        asks = data.get("asks", [])
                        if not bids or not asks:
                            continue
                        best_bid = float(bids[0][0])
                        best_ask = float(asks[0][0])
                        bid_qty = float(bids[0][1])
                        ask_qty = float(asks[0][1])
                        for i in range(lo, hi):
                            target_ts, opp_idx, leg_idx, y_label = sym_lookups[i]
                            cur = snaps[opp_idx][y_label][leg_idx]
                            if cur is None or abs(recv_ts - target_ts) < abs(cur[0] - target_ts):
                                snaps[opp_idx][y_label][leg_idx] = (recv_ts, best_bid, best_ask, bid_qty, ask_qty)
                                n_matches += 1
                    except (ValueError, KeyError, json.JSONDecodeError, IndexError):
                        continue
        except Exception as e:
            print(f"  [stream] {os.path.basename(fpath)} OPEN FAILED: {e} — skipping file")
            continue
        elapsed = time.time() - start
        print(f"  [stream] {os.path.basename(fpath)} done — {n_frames} frames, {n_matches} matches, {elapsed:.1f}s elapsed")
    elapsed = time.time() - start
    print(f"[stream] Done in {elapsed:.1f}s: {n_frames} frames, {n_matches} matches")
    return snaps


def simulate_leg(amount_in, side, bid, ask, fee_keep):
    if side == "Buy":
        if ask <= 0:
            return 0.0
        return (amount_in / ask) * fee_keep
    return (amount_in * bid) * fee_keep


def replay_opp(opp, snaps_for_y):
    """
    snaps_for_y = [snap_a, snap_b, snap_c], each = (recv_ts, bid, ask, bid_qty, ask_qty) or None.
    """
    if any(s is None for s in snaps_for_y):
        return {"classification": "MISSING_L2", "real_profit_bps": None}

    budget = float(opp["budget"])
    sides = [opp["leg_a"]["side"], opp["leg_b"]["side"], opp["leg_c"]["side"]]
    bids = [s[1] for s in snaps_for_y]
    asks = [s[2] for s in snaps_for_y]

    amt = budget
    for i in range(3):
        amt = simulate_leg(amt, sides[i], bids[i], asks[i], FEE_KEEP_PER_LEG)
        if amt <= 0:
            return {"classification": "FILTER_FAIL", "real_profit_bps": None}

    profit_ratio = (amt - budget) / budget
    profit_bps = profit_ratio * 10000.0
    if profit_ratio >= MIN_PROFIT_RATIO:
        cls = "CAPTURABLE"
    elif profit_ratio > 0:
        cls = "MARGINAL_POSITIVE"
    else:
        cls = "EVAPORATED"
    return {
        "classification": cls,
        "real_profit_bps": profit_bps,
        "detected_profit_bps": float(opp["profit"]) * 10000.0,
        "path": f"{opp['start']}->{opp['b']}->{opp['c']}->{opp['start']}",
    }


def percentile(sorted_list, p):
    if not sorted_list:
        return None
    k = int(len(sorted_list) * p / 100)
    return sorted_list[min(k, len(sorted_list) - 1)]


def analyze_results(results, scenario_label):
    n_total = len(results)
    by_cls = defaultdict(int)
    capturable_profits = []
    all_profits = []
    by_path = defaultdict(lambda: {"total": 0, "capturable": 0, "profit_sum": 0.0})

    for r in results:
        by_cls[r["classification"]] += 1
        if r["real_profit_bps"] is not None:
            all_profits.append(r["real_profit_bps"])
            path = r["path"]
            by_path[path]["total"] += 1
            if r["classification"] == "CAPTURABLE":
                capturable_profits.append(r["real_profit_bps"])
                by_path[path]["capturable"] += 1
                by_path[path]["profit_sum"] += r["real_profit_bps"]

    capturable_profits.sort()
    all_profits.sort()
    n_cap = len(capturable_profits)
    capture_rate = n_cap / n_total * 100 if n_total else 0

    print(f"\n=== Scenario: {scenario_label} ===")
    print(f"Total opp: {n_total}")
    for cls, n in sorted(by_cls.items(), key=lambda x: -x[1]):
        print(f"  {cls:20s}: {n:6d} ({n*100/n_total:5.1f}%)")
    print(f"\nCapture rate: {capture_rate:.2f}% ({n_cap}/{n_total})")
    if capturable_profits:
        print(f"Capturable PnL (bps net):")
        print(f"  min:    {min(capturable_profits):8.2f}")
        print(f"  median: {percentile(capturable_profits, 50):8.2f}")
        print(f"  avg:    {sum(capturable_profits)/n_cap:8.2f}")
        print(f"  p95:    {percentile(capturable_profits, 95):8.2f}")
        print(f"  max:    {max(capturable_profits):8.2f}")
    if all_profits:
        print(f"All replayed PnL (bps, includes evaporated):")
        print(f"  median: {percentile(all_profits, 50):8.2f}")
        print(f"  avg:    {sum(all_profits)/len(all_profits):8.2f}")

    top_paths = sorted(by_path.items(), key=lambda x: -x[1]["capturable"])[:10]
    print(f"\nTop 10 paths by capturable count:")
    print(f"  {'path':50s} {'total':>7s} {'cap':>6s} {'cap_rate':>9s} {'avg_pnl':>9s}")
    for path, st in top_paths:
        cap_rate = st["capturable"] / st["total"] * 100 if st["total"] else 0
        avg_pnl = st["profit_sum"] / st["capturable"] if st["capturable"] else 0
        print(f"  {path:50s} {st['total']:>7d} {st['capturable']:>6d} {cap_rate:>8.1f}% {avg_pnl:>8.2f}")


def main():
    data_dir = sys.argv[1] if len(sys.argv) > 1 else "/home/ubuntu/depth-data"
    print(f"[backtest] data_dir = {data_dir}")
    opps = load_opportunities(data_dir)
    if not opps:
        sys.exit(1)
    lookup = build_lookup_table(opps)
    snaps = stream_l2_files(data_dir, lookup, opps)
    for y_label in Y_SCENARIOS_MS:
        results = [replay_opp(opps[i], snaps[i][y_label]) for i in range(len(opps))]
        analyze_results(results, y_label)


if __name__ == "__main__":
    main()
