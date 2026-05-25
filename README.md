# ArbitraggioTriangolare-Rust

Rust port of the triangular arbitrage bot originally implemented in Python (see [tech-and-finance/ArbitraggioTriangolare](https://github.com/tech-and-finance/ArbitraggioTriangolare)).

## Architectural note: tokio is allowed (and confined)

The WS networking layer (`src/ws_connection.rs`, `src/producer.rs`) uses an
**isolated `current_thread` Tokio runtime** to leverage `fastwebsockets`'
zero-copy SIMD frame parsing without polluting the synchronous analysis core.
The runtime is hosted inside a CPU-pinned `std::thread`, hosting one persistent
WS task per connection — effectively a sync loop wearing async clothes.

The hot-path Consumer (analysis + decision, `src/consumer.rs`, Module 7) is
**100% sync**: `std::thread` + `crossbeam-channel` SPSC receive + inline triangle
evaluation. Zero tokio, zero async overhead.

Validated by Gemini Flash high architecture review (2026-05-09): tokio jitter
on a CPU-pinned thread is <50µs, lost in the noise of 500µs-2ms public-internet
RTT to Binance. Switching to all-sync (tungstenite-sync + ureq) was evaluated
and rejected: ROI negative (8-15h re-implementation, ~80% probability of
re-introducing already-fixed bugs around timeouts, fragmentation, ping/pong).

## Why Rust (and not C++)

Reviewed with Gemini Flash high (2026-05-09):
- Performance delta C++ vs Rust on this workload: **<5%** (90% of time is network I/O)
- Rust wins on: safety (zero segfault/race risk = no $$ lost in HFT), ecosystem (`fastwebsockets`, `serde`, `binance-rs`), AI-assist quality (compiler-driven self-correction), time-to-market (4-5x less effort vs C++ from-scratch).
- C++ template-heavy compile times + UB risk make iteration permanent painful for a Python+Go background.

## Performance target

The Python implementation runs at ~150ms reaction time on AWS Tokyo t3.micro.

Rust target on c5.xlarge ($160/mo) with optimized stack:

| Step | Budget |
|---|---|
| Inbound network (Binance Tokyo → EC2) | 1.5-2.5 ms |
| WS read + simd-json parse | 0.05-0.1 ms |
| State update + 5k triangle re-eval (single-thread, CPU-pinned) | **0.2-0.5 ms** |
| Decision + order prep | 0.05 ms |
| HMAC sign (crate `ring`) | 0.3-0.8 ms |
| Outbound order send | 1.5-2.5 ms |
| Binance matching engine (out of our control) | 5-15 ms |
| **Total reaction** | **10-22 ms (8-15x speedup vs Python 150ms)** |

Internal latency budget < 2ms. The bottleneck becomes Binance matching engine.

## Architecture

**2-thread model** with explicit CPU pinning:
- **Producer thread** (CPU 1): WebSocket reader → `simd-json` parse → publish to ring buffer
- **Consumer thread** (CPU 2): drain ring → update double-buffered orderbook → triangle re-eval → decision → HMAC sign → fire order

Communication: **lock-free SPSC ring buffer** (`crossbeam-channel`) between producer and consumer.

NO global locks, NO tokio::spawn in hot path, NO time-based coalescing.

```
                                ┌──────────────┐
        Binance WS────► CPU 1 ──┤Producer thread├─► Ring Buffer
        (TLS+WSS)              ╓└──────────────┘   (SPSC, 4096 slots)
                               ╙                        │
                                                        ▼
                                ┌─────────────────┐  CPU 2
                                │Consumer thread  │ ◄─┘
                                │  → drain ring   │
                                │  → update OB    │
                                │  → 5k triangle  │
                                │  → decide       │
                                │  → HMAC sign    │
                                │  → REST/WS order│
                                └─────────────────┘
                                        │
                                        ▼
                             Binance Order REST/WS API
```

## Data structures

| Layer | Choice | Rationale |
|---|---|---|
| Triangle index | `Vec<[u32; 3]>` (flat, indexed by symbol_id) | L1/L2 cache prefetcher friendly. NO HashMap hot path. |
| Order book | `[(AtomicU64, AtomicU64); 1300]` for bid/ask + qty | Lock-free single-writer / multi-reader. Atomic swap. |
| Symbol → id map | Built once at boot, immutable thereafter | `&'static [&'static str; 1300]` |
| Decimal math | Fixed-point `i64` with scale 10^8 (Binance precision) | 20-50x faster than `rust_decimal`. Bit-exact with Python `Decimal` if rounding mode matches. |

## Stack (Cargo.toml)

| Concern | Crate | Why this and not X |
|---|---|---|
| Async runtime | `tokio` (multi-thread for setup, single-thread hot path) | Industry standard; glommio/monoio io_uring less mature on EC2 |
| WebSocket | `fastwebsockets` | ~10x faster than `tokio-tungstenite` (zero-copy frame parser) |
| HTTP REST | `reqwest` + `rustls` | Setup/balance/liquidation, not hot path. rustls = no OpenSSL. |
| JSON parsing | `simd-json` (hot path) + `serde_json` (setup) | 5-10x faster than serde_json with SIMD |
| HMAC-SHA256 | `ring` | Fastest in ecosystem, assembly-accelerated, audited (BoringSSL fork) |
| Lock-free queue | `crossbeam-channel` SPSC | ~50ns send+recv, no tokio scheduler overhead |
| Allocator | `mimalloc` global | -10-30% allocation latency, reduces jitter |
| Logging | `tracing` + `tracing-appender` non-blocking | No I/O on hot path |
| Errors | `anyhow` + `thiserror` | Hybrid: anyhow at boundaries, thiserror in libs |
| CLI/config | `clap` + `toml` + env vars | Standard |

## Kernel tuning (EC2 Ubuntu)

```bash
# 1. Disable Nagle's algorithm
sysctl -w net.ipv4.tcp_low_latency=1

# 2. Bigger receive buffers
sysctl -w net.core.rmem_max=16777216
sysctl -w net.core.rmem_default=16777216

# 3. Disable interrupt coalescing on NIC (lower latency, higher CPU)
ethtool -C eth0 rx-usecs 0 tx-usecs 0

# 4. Transparent Huge Pages → madvise
echo madvise > /sys/kernel/mm/transparent_hugepage/enabled

# 5. CPU governor → performance
echo performance > /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor

# 6. Disable CPU C-states (avoid wake-up jitter)
# (set in /etc/default/grub: GRUB_CMDLINE_LINUX="intel_idle.max_cstate=1 processor.max_cstate=1")
```

## Status

🚧 **Scaffold only — no functional code yet.**

The Python implementation in [tech-and-finance/ArbitraggioTriangolare](https://github.com/tech-and-finance/ArbitraggioTriangolare) is the working reference; this repo is parallel work for the Tier 2 optimization (sub-20ms reaction target).

## Roadmap

See `docs/PORTING-PLAN.md` (TBD) for module-by-module port plan with effort estimates.

Total effort (Gemini-validated): **130-160h** (Claude+user collaboration, 8h/day = 3-4 weeks intensive).

## Build & run (when functional)

```bash
# Release with maximum optimization
cargo build --release

# Pin to CPU 1-3, leave core 0 for OS/IRQ
taskset -c 1-3 ./target/release/arbitraggio-triangolare --help
```

## Validation

Side-by-side parity testing vs Python reference:
- Same WebSocket subscription
- Identical opportunity detection (path + profit_perc match within 0.0001%)
- Latency trace via `tracing` + `tracing-chrome` (Gantt diagram)

## License

MIT (see [LICENSE](LICENSE))

## Reference

- Python source: [tech-and-finance/ArbitraggioTriangolare](https://github.com/tech-and-finance/ArbitraggioTriangolare)
- Blog post draft (Tier 1 + Tier 2 narrative): TBD
