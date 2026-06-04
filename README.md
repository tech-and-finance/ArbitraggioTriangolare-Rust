# arbitraggio-triangolare-rust

> I rebuilt my Python triangular-arbitrage bot in Rust to test, properly, whether
> retail triangular arbitrage actually works on Binance Spot.
>
> **It doesn't.** This is the engine that proved it — and the part most backtests
> get wrong is why.

A lock-free, CPU-pinned triangular-arbitrage engine for Binance Spot, with a
**filter-replicating shadow trader** that measures *executable* profit — not the
fantasy profit a naive backtest reports.

Companion to the Python original ([tech-and-finance/ArbitraggioTriangolare](https://github.com/tech-and-finance/ArbitraggioTriangolare))
and to the blog series *Notes from a triangular arbitrage bot* — in particular
[**The shadow trader**](https://domenicogiordano.dev/posts/the-shadow-trader),
which tells the story behind this engine.

---

## The question

A triangular arbitrage is three trades that start and end in the same asset
(e.g. `USDT → BTC → SAGA → USDT`). If the product of the three rates beats the
compounded fee, you profit. On Binance VIP0 + BNB discount the floor is
`1 − (1 − 0.00075)³ = 22.48 bps` per cycle.

On paper it's the "hello world" of market-neutral trading. Scan 5,196 triangles,
flag the ones above threshold, count your money.

The Python version did exactly that and reported **4,677 "profitable"
opportunities** out of 27,579 detections. That number is a measurement bug, not a
trading edge — and the gap between the two is the whole point of this repo.

## The engine

Two CPU-pinned OS threads, no async in the hot path, no global locks:

```
                          ┌────────────────┐
   Binance WS ──► CPU 1 ──┤ Producer thread ├──► SPSC ring (crossbeam)
   (TLS/WSS)              └────────────────┘            │
                                                        ▼
                          ┌─────────────────────┐    CPU 2
                          │ Consumer thread      │ ◄──┘
                          │  drain ring          │
                          │  update seqlock book │
                          │  scan 5,196 triangles│
                          │  decide → HMAC sign  │
                          │  (shadow / REST / WS)│
                          └─────────────────────┘
```

- **Producer** (CPU 1): `fastwebsockets` zero-copy read → `simd-json` parse →
  publish to a lock-free SPSC ring buffer.
- **Consumer** (CPU 2, 100% sync): drain ring → update a seqlock double-buffered
  orderbook → re-evaluate affected triangles → decide → `ring` HMAC-SHA256 sign.
- Custom `Fixed8` fixed-point arithmetic (`i64`, scale 10⁸), bit-exact with
  Python's `Decimal.ROUND_DOWN`, 20–50× faster than `rust_decimal` on the hot path.

Benchmarked (criterion, release): **4.4 ns** to read+evaluate one triangle,
**~30 µs** for a full 5,196-triangle universe scan, **237 ns** per HMAC signature,
**~70 ms** cold-boot pipeline. Internal latency budget is sub-2ms; end-to-end
reaction is a **target of ~8–20 ms** (network + matching engine dominated) — note
this is a design target, the engine has only ever run in shadow mode, never with
real capital.

~7,500 LOC in `src/` across 19 modules, 100+ unit and integration tests.
Architecture validated across ~12 rounds of adversarial code review.

## What it found

The interesting part isn't the engine — it's the **shadow trader**
([`src/shadow_trader.rs`](src/shadow_trader.rs)). After each detection it waits
`Y` ms, re-reads the live orderbook for all three legs, and re-prices the trade
applying every filter Binance actually enforces on a real order:

1. **`LOT_SIZE.stepSize`** — quantity is truncated *down* to the step. You buy
   less than the backtest thinks.
2. **`LOT_SIZE.minQty`** — below the minimum after truncation, the leg is rejected
   outright.
3. **`NOTIONAL.minNotional`** — `qty × price` must clear the minimum order value.
4. **L1 depth + buffer** — `available = top_of_book_qty × 0.8`; if your size
   exceeds it, skip. This is the dominant killer.
5. **Denominator fix** — profit ratio divides by what you *actually spent*
   (`used_a`), not the nominal budget. Using the budget injects a systematic
   negative bias (~−2.5% on BTC legs).

A naive backtest skips all five. Replicate them and the picture inverts:

| metric (Y=25ms, post-parity) | median |
|---|---|
| detected profit (naive)      | **+15.93 bps** |
| shadow profit (filter-aware) | **−42.85 bps** |
| **delta** (the backtest's lie) | **−66 bps** |

Of ~23,500 filter-aware fills, only ~16% showed positive shadow profit — and
**every** positive cluster was a structural artifact (stale fan-token books,
KYC-walled IDR cross-currency pairs, illiquid exotics), not a tradeable edge. An
ex-ante "ghost rule" (capture rate > 95% **and** thin top-of-book) flags 100% of
the top-10 phantom paths.

**The honest bound:** the shadow trader is a *zero-latency, no-queue,
no-adverse-selection* model — an impossible best case. If even that loses after
fees, a real participant loses more. The bound is robust; the exact magnitude is
not — detections are time-clustered, so the effective sample is far below the
nominal count and the number is regime-dependent. What generalizes is **existence
and order of magnitude (tens of bps), measured in-sample over a 72h window** — not
a universal constant.

Full methodology in the working paper (SSRN, link TBD).

## Run it yourself

```bash
# Build with full optimization (LTO, single codegen unit)
cargo build --release

# Run tests (unit + integration parity vs Python reference)
cargo test

# Benchmarks (criterion)
cargo bench

# Pin to cores 1–3, leave core 0 for OS/IRQ
taskset -c 1-3 ./target/release/arbitraggio-triangolare --help
```

Trading is **disabled by default** (`auto_trade_enabled = false`, `dry_run =
true`): the bot detects, shadow-prices, and logs JSONL, but never places a real
order. Flipping it to live requires explicit config changes in two places (an
intentional anti-footgun).

If you write arbitrage backtests, the reusable part is the filter walk in
[`src/shadow_trader.rs`](src/shadow_trader.rs) — fork it, port it, and see how much
your own backtest is lying to you.

## Why Rust (and why tokio is allowed but confined)

C++ vs Rust on this workload is a <5% delta (90% of wall-clock is network I/O);
Rust wins on safety (no segfault/race = no money lost), ecosystem, and
time-to-market. The WS layer uses an **isolated `current_thread` tokio runtime**
hosted inside a CPU-pinned `std::thread` — async clothes on a sync loop — while the
analysis/decision hot path is 100% sync (`std::thread` + `crossbeam-channel`, zero
tokio). Rationale and the rejected all-sync alternative are documented in
`docs/` and in the project's ADRs.

## License

MIT — see [LICENSE](LICENSE).

## Reference

- Python source & story: [tech-and-finance/ArbitraggioTriangolare](https://github.com/tech-and-finance/ArbitraggioTriangolare)
- Blog series *Notes from a triangular arbitrage bot*: [Three bugs before the market](https://domenicogiordano.dev/posts/three-bugs-before-the-market) · [The most useful bug I shipped](https://domenicogiordano.dev/posts/the-most-useful-bug-i-shipped) · [The shadow trader](https://domenicogiordano.dev/posts/the-shadow-trader)
- Working paper: *The Illusion of Retail Triangular Arbitrage* (SSRN, link TBD)
