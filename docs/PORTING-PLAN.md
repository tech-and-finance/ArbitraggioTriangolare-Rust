# Porting plan — Python → Rust

Versione: 0.1 (2026-05-09, Gemini-validated architecture)
Total effort: **130-160h** (Claude+user collaboration, peer review Gemini per modulo)
Target reaction time: **10-22ms** end-to-end (vs 150ms Python)
Target deploy: AWS c5.xlarge Tokyo, $160/mo

---

## Scope

Port completo dell'applicativo Python (1,500 LOC) a Rust (~3,500 LOC stimati). Mantenere il repo Python come reference funzionante; sviluppare Rust in parallelo finché non raggiunge feature parity + performance target.

**Cosa porta in Rust**:
- Hot path completo (event loop, WebSocket, parsing, orderbook state, triangle eval, decision)
- Trading layer (HMAC sign, REST/WS order placement, balance, emergency liquidation)
- Telegram notifier (async, non-blocking — no impatto hot path)

**Cosa resta Python (o non porta)**:
- Tooling di sviluppo (smoke test, sanity check shell scripts)
- Setup operativo (gestione tmux, deploy script)
- Marketing / blog / README

---

## Module breakdown

| # | Modulo | Effort | Dipende da | Peer review gate | Smoke test gate |
|---|---|---|---|---|---|
| **1** | Setup + boilerplate (cargo, allocator, tracing, config, CLI) | 4-8h | — | NO (banale) | `cargo run --release` exit 0 |
| **2** | Fixed-point i64 math (Decimal replacement) | 8-12h | 1 | **SÌ critical** | proptest parity vs Python Decimal |
| **3** | Symbol info fetch + triangle index | 8-12h | 1 | SÌ | unit test 1300 symbols, 5196 triangles |
| **4** | Orderbook double-buffered state | 12-18h | 1, 2 | **SÌ critical** (concorrenza) | concurrent stress test |
| **5** | WebSocket layer (fastwebsockets + simd-json) | 10-14h | 1, 4 | SÌ | 24h connection test, 0 lost frames |
| **6** | Producer thread (CPU-pinned, ring buffer publish) | 4-6h | 4, 5 | SÌ | bench: 100k events/s sustained |
| **7** | Consumer thread + triangle eval | 12-18h | 2, 3, 4, 6 | **SÌ critical** | bench: <500µs per 5k triangle re-eval |
| **8** | HMAC signing (ring crate) | 4-6h | 1 | SÌ | bench: <1ms per signed order, parity vs Python |
| **9** | Order placement (REST + WS API) | 10-14h | 8 | **SÌ critical** | testnet integration test |
| **10** | Trading executor + emergency liquidation | 8-12h | 9 | **SÌ critical** | testnet 3-leg flow, emergency rollback |
| **11** | Telegram notifier (async non-blocking) | 3-4h | 1 | NO (banale) | manual notification test |
| **12** | Smoke test + integration end-to-end | 10-15h | 1-11 | SÌ | ALL modules green, 24h testnet run |
| **13** | Performance benchmark + profiling | 6-10h | 12 | NO (analisi) | flamegraph published, hotspots <2ms each |
| **14** | Kernel tuning + EC2 deploy automation | 4-8h | 13 | NO (ops) | side-by-side parity 24h vs Python |
| **--** | **Buffer for hidden risks (Rust learning curve, ownership, drift fixes)** | **+30-40h** | — | — | — |
| | **TOTALE** | **130-160h** | | | |

---

## Module detail

### Modulo 1 — Setup + boilerplate (4-8h)

**Goal**: scaffold compilable, no logic. Verifica toolchain + crate selection sul system reale dell'utente (Windows + WSL2 o Linux EC2).

**Tasks**:
- [ ] `cargo build --release` su tutti i target
- [ ] `mimalloc` come `#[global_allocator]` verificato (1 line)
- [ ] `tokio::runtime::Builder::new_multi_thread()` con 2 worker thread (per setup REST), `LocalRuntime` per hot path TBD
- [ ] `tracing` + `tracing-subscriber` env-filter + `tracing-appender` non-blocking file
- [ ] `clap` CLI: `--config`, `--dry-run`, `--testnet`
- [ ] `toml` config parser per `config.toml` (mappa Python `config.py`)
- [ ] `anyhow::Result` come error type a livello main, `thiserror` per moduli
- [ ] env vars per secrets (BINANCE_API_KEY, BINANCE_SECRET_KEY, TELEGRAM_BOT_TOKEN)

**Deliverable**: `cargo run --release -- --help` mostra opzioni CLI, exit 0.

**Risk**: minimo. Solo setup.

---

### Modulo 2 — Fixed-point i64 math (8-12h) — CRITICO

**Goal**: tipo `Fixed8` (i64 scaled by 10^8 = 8 decimal places, Binance precision standard) bit-exact con Python `Decimal` per ops finanziarie.

**Tasks**:
- [ ] `struct Fixed8(i64)` con scale costante = 10^8
- [ ] Ops: `Add`, `Sub`, `Mul` (con i128 intermediate per overflow), `Div` (con scale recovery), `PartialOrd`, `Display`
- [ ] `truncate_to_step(step: Fixed8) -> Fixed8` per LOT_SIZE compliance Binance (Python: `(qty // step) * step`)
- [ ] `from_str(&str) -> Result<Fixed8>` parser stringa "0.00012345" → i64 scaled
- [ ] `to_string()` round-trip exact
- [ ] Rounding mode = TRUNCATE (Python `Decimal.quantize(rounding=ROUND_DOWN)`)

**Validation**:
- [ ] proptest property-based: per ogni Decimal Python valido a 8 decimali, Fixed8 ha stesso valore con stesso bit pattern
- [ ] Unit test: 100+ casi noti `(0.1, 0.2)` → 0.3 exact, `Decimal('22') * Decimal('0.001772') / Decimal('100')` → 0.00038984
- [ ] Bench: ops mul/div < 5ns ciascuna (vs Decimal Python ~500ns)

**Peer review checkpoint**: dopo lo skeleton + property test funzionanti.

**Risk**: drift di rounding tra `i128 * i64 / 10^8` e Python `Decimal` su edge case (es. division con repeating decimal). Mitigazione: snapshot test di 1000 trade reali da log Python e check Rust producta stesso output.

---

### Modulo 3 — Symbol info + triangle index (8-12h)

**Goal**: bootstrap statico al boot. Fetch `exchangeInfo` REST, build `Vec<SymbolInfo>` + `Vec<[u32; 3]>` triangle index.

**Tasks**:
- [ ] REST GET `/api/v3/exchangeInfo` via `reqwest` (one-time, no hot path)
- [ ] Parse JSON con `serde_json` (setup, non hot path)
- [ ] Filter: solo spot trading, status TRADING, baseAsset+quoteAsset != BNB-only (config-driven)
- [ ] `struct SymbolInfo { symbol: String, base_id: u32, quote_id: u32, step_size: Fixed8, min_qty: Fixed8, min_notional: Fixed8 }`
- [ ] `Vec<SymbolInfo>` indexed by symbol_id (u32)
- [ ] `HashMap<String, u32>` symbol_name → symbol_id (only used at boot, not hot path)
- [ ] Build triangle index: per ogni base→quote→intermediate→base ciclo, push `[symbol_a_id, symbol_b_id, symbol_c_id]` in `Vec<[u32; 3]>`
- [ ] `triangle_index_by_symbol: Vec<Vec<u32>>` (symbol_id → list of triangle_ids that include it)

**Validation**:
- [ ] Unit test su mock exchangeInfo: 5 symbols → 2 triangles
- [ ] Integration test: fetch live exchangeInfo, conta ~1300 symbols, ~5196 triangles
- [ ] Match esatto col conteggio Python (`build_triangle_index()` output)

**Peer review checkpoint**: dopo build triangle index funzionante e count match Python.

---

### Modulo 4 — Orderbook double-buffered state (12-18h) — CRITICO

**Goal**: state condiviso tra Producer (writer) e Consumer (reader) lock-free. Single-writer / single-reader (SPSC), atomic operations.

**Architecture**:

```rust
#[repr(align(64))]  // cache line align, no false sharing
pub struct OrderbookSlot {
    bid: AtomicU64,        // Fixed8 packed
    ask: AtomicU64,
    bid_qty: AtomicU64,
    ask_qty: AtomicU64,
    seq: AtomicU64,        // monotonic version, for consistency check
}

pub struct Orderbook {
    slots: Box<[OrderbookSlot; 1300]>,
}
```

Producer write (single-writer):
1. Increment `seq` (release)
2. Write bid/ask/qty (relaxed)
3. Increment `seq` again (release) → reader sa che ha letto stato consistente solo se seq letto è pari

Reader: leggi seq, leggi tutti i 4 campi, rileggi seq. Se diverso → retry.

**Tasks**:
- [ ] `struct OrderbookSlot` con cache-line padding
- [ ] `Orderbook::write_slot(symbol_id: u32, snap: BookSnapshot)` (atomic, single-writer)
- [ ] `Orderbook::read_slot(symbol_id: u32) -> BookSnapshot` (atomic retry-on-tear)
- [ ] `Orderbook::initialize_at_boot(symbol_count)` (one-time)

**Validation**:
- [ ] Concurrent stress test: 1 writer + 1 reader, 1M ops, 0 torn reads
- [ ] Bench: write < 50ns, read < 100ns
- [ ] miri test (Rust UB checker) per atomic semantics

**Peer review checkpoint**: dopo concurrency test green. CRITICO — un bug qui = race condition silente in produzione.

**Risk**: ALTO. Atomic semantics sono il piano più subdolo di Rust. Mitigazione: usare crate `crossbeam-utils::AtomicCell` se applicabile invece di custom packing.

---

### Modulo 5 — WebSocket layer (fastwebsockets + simd-json) (10-14h)

**Goal**: connessione persistente Binance combined stream, parse a velocity SIMD, push a ring buffer.

**Tasks**:
- [ ] TLS handshake con `rustls` + `webpki-roots`
- [ ] HTTP upgrade WebSocket via `fastwebsockets`
- [ ] Subscribe: combined stream URL `wss://stream.binance.com:9443/stream?streams=<symbols>@bookTicker`
- [ ] Parse loop: recv frame → `simd_json::to_borrowed_value()` mut buffer (zero-alloc) → extract `s, b, B, a, A` (symbol, bid, bid_qty, ask, ask_qty)
- [ ] Convert string → Fixed8 (from_str)
- [ ] Push to crossbeam-channel SPSC
- [ ] Reconnection: exponential backoff (5s → 60s max), reset on success
- [ ] Lossy reconnect: dopo reconnect, trigger boot orderbook resync via REST (avoid stale state)

**Validation**:
- [ ] Unit test: parse mock bookTicker frame → Fixed8 corretti
- [ ] Integration test 24h connection, 0 lost frames (count via seq monotonic)

**Peer review checkpoint**: dopo parse loop funzionante.

**Risk**: simd-json richiede mut buffer. Pre-allocate 64KB, riempire in-place ad ogni frame. Mai allocare nel loop.

---

### Modulo 6 — Producer thread (4-6h)

**Goal**: thread CPU-pinned dedicato a WebSocket reader.

**Tasks**:
- [ ] Spawn `std::thread::Builder::name("producer")` (NO tokio::spawn)
- [ ] CPU pin via `libc::sched_setaffinity` su core 1
- [ ] Inside thread: avvia tokio current_thread runtime per il WS layer (modulo 5)
- [ ] Push to ring buffer crossbeam-channel
- [ ] Backpressure: se canale pieno, drop sample 1/100 + WARN log

**Validation**:
- [ ] Thread name visibile in `htop -t`
- [ ] CPU 1 al ~100% durante run, altri core idle

**Peer review checkpoint**: dopo affinity verificata.

---

### Modulo 7 — Consumer thread + triangle eval (12-18h) — CRITICO

**Goal**: thread CPU-pinned core 2 che drena il ring, aggiorna orderbook, ri-valuta triangoli toccati, decide.

**Tasks**:
- [ ] Spawn thread CPU-pinned core 2
- [ ] Drain crossbeam channel in batch (recv multiple senza yield)
- [ ] Per ogni update: scrivi orderbook slot
- [ ] Lookup triangle_index_by_symbol[symbol_id] → list of triangle_ids
- [ ] Per ogni triangle_id: leggi 3 orderbook slot atomic, calcola profit_ratio Fixed8 inline (NO function call overhead nel loop)
- [ ] Filter: profit_ratio > MIN_PROFIT_THRESHOLD → push to opportunity channel (verso execution thread/task)
- [ ] Branch prediction hint: maggior parte dei profit < 0, optim per fast-path negativi

**Validation**:
- [ ] Bench: drain+update+eval 5,196 triangles in <500µs (target Gemini)
- [ ] Profile flamegraph: nessuna allocation nel hot path (verifica `dhat-rs`)

**Peer review checkpoint**: dopo bench < 500µs raggiunto. CRITICO — qui sta il valore aggiunto vs Python.

**Risk**: facile fallire <500µs se: HashMap lookup, alloc per ogni triangle, function call overhead. Mitigazione: tutto inline, flat arrays, no `dyn`, no `Box`.

---

### Modulo 8 — HMAC signing (4-6h)

**Goal**: signing key pre-calcolata, sign in <1ms.

**Tasks**:
- [ ] `ring::hmac::Key::new(HMAC_SHA256, secret_bytes)` one-time at boot
- [ ] `sign(query_string: &str) -> [u8; 32]` zero-alloc
- [ ] Hex encode in-place su buffer pre-alloc

**Validation**:
- [ ] Bench: sign < 0.5ms su query string ~200 bytes
- [ ] Parity test: stesso output di Python `hmac.new(secret, query, sha256).hexdigest()` su 100 query reali

**Peer review checkpoint**: dopo bench + parity green.

---

### Modulo 9 — Order placement REST + WS API (10-14h) — CRITICO

**Goal**: piazza ordine market 3-leg sequenzialmente con check intermedio.

**Architecture choice** (open):
- **REST signed**: `/api/v3/order` POST (5-10ms RTT). Stabile, ben documentato.
- **WS API signed**: `/ws-api/v3/order.place` (sub-3ms RTT, ma persistent connection). Più veloce ma fragile.

Decisione: implementare ENTRAMBI, fallback REST se WS non disponibile.

**Tasks**:
- [ ] REST: `reqwest::Client` pre-built, idempotency key (`newClientOrderId`)
- [ ] WS API: persistent connection con session login, JSON-RPC style
- [ ] Order types: MARKET (immediate, no price)
- [ ] Parse response: status FILLED, partial fill detection
- [ ] Error handling: insufficient balance, INVALID_QUANTITY, NETWORK timeout

**Validation**:
- [ ] Testnet integration test: 100 ordini market, 100 fill OK
- [ ] Latency: REST 5-10ms p50, WS 1-3ms p50

**Peer review checkpoint**: dopo testnet test green. CRITICO — qui si tradano i $$.

**Risk**: ALTO. Bug qui = perdita capitale reale. Mitigazione: NEVER live mainnet senza secondary review umano + dry-run mode robusto.

---

### Modulo 10 — Trading executor + emergency liquidation (8-12h) — CRITICO

**Goal**: orchestratore 3-leg trade con safety checks.

**Tasks**:
- [ ] State machine: IDLE → LEG1_SENT → LEG1_FILLED → LEG2_SENT → ... → COMPLETED | FAILED
- [ ] Account balance polling pre-trade (non in hot path, ogni 5s)
- [ ] Per ogni leg: calcola qty da step_size, sign+send, await fill, update local balance
- [ ] Emergency liquidation: se LEG2 o LEG3 fallisce, vendi mid-state asset back to start_asset (USDC/USDT)
- [ ] Persistent log: ogni trade salvato JSON con full state machine trace
- [ ] Telemetry: total_pnl_today, trades_count, success_rate

**Validation**:
- [ ] Testnet: 50 trade 3-leg, 50 completed OK
- [ ] Testnet stress: forza fail su LEG2 (modifica simbolo invalido) → emergency liquidation triggered
- [ ] PnL accuracy: compute expected PnL vs actual fill, diff < 0.01%

**Peer review checkpoint**: dopo emergency liquidation testato. CRITICO — qui si previene catastrofic loss.

**Risk**: ALTISSIMO. Mitigazione: testnet-only finché non abbiamo confidence + audit Gemini multi-pass.

---

### Modulo 11 — Telegram notifier (3-4h)

**Goal**: notifiche async non-blocking, no impatto hot path.

**Tasks**:
- [ ] `reqwest::Client` for Telegram API
- [ ] Format opp message (path, profit, qty, optimal investible)
- [ ] Spawn task: `tokio::spawn(async move { send_telegram(msg).await; })` — fire and forget
- [ ] Rate limit: max 1 notification/2s per evitare ban Telegram

**Validation**:
- [ ] Manual test: una notifica reale arriva al canale

**Peer review checkpoint**: NO (banale).

---

### Modulo 12 — Smoke test + integration end-to-end (10-15h)

**Goal**: equivalente Rust di `smoke_test_pipeline.py`. Mocka opp+prices+symbol_info, esegue pipeline, verifica output.

**Tasks**:
- [ ] `tests/smoke_test_pipeline.rs`
- [ ] Mock opp + prices + symbol_info Decimal-clean
- [ ] Esegui calcola_importo_ottimale → save → format_telegram
- [ ] Verifica file `profitable_opportunities.txt` scritto + parsing match
- [ ] Run su EC2 testnet 24h, side-by-side con Python
- [ ] Confronto: opp count, profit_perc parity entro 0.0001%

**Peer review checkpoint**: dopo 24h side-by-side green.

---

### Modulo 13 — Performance benchmark + profiling (6-10h)

**Goal**: misurare empiricamente che il target 10-22ms reaction è raggiunto.

**Tasks**:
- [ ] `criterion` benches per ogni hot path component
- [ ] `flamegraph` su run reale 5min
- [ ] `tracing-chrome` Gantt diagram per visualizzare timeline async
- [ ] Identificare top 3 bottleneck, iterate optim
- [ ] Report tabella: budget reale per step

**Output**: documento `BENCHMARKS.md` con numeri empirici reali, da pubblicare nel blog post.

---

### Modulo 14 — Kernel tuning + EC2 deploy (4-8h)

**Goal**: deploy automation + kernel tuning script.

**Tasks**:
- [ ] systemd service file (`arbitraggio.service`) con CPU pinning + restart
- [ ] Script kernel tuning (vedi README §Kernel tuning)
- [ ] Ansible playbook (o Bash script): one-shot deploy su nuovo EC2
- [ ] Health check endpoint o telemetry export Prometheus

**Validation**: deploy automatico riproducibile, stato visibile via telemetria.

---

## Risks & mitigation

| Risk | Probability | Impact | Mitigation |
|---|---|---|---|
| Decimal drift Rust vs Python | Medium | High | proptest + snapshot test 1000 case noti |
| Race condition orderbook | Low (with atomic correctness) | Critical | miri + concurrent stress test 1M ops |
| Emergency liquidation fallisce in produzione | Low (with testnet) | Critical | Testnet stress 100 trade simulazione fail |
| Tokio shutdown non graceful (perde ordini in flight) | Medium | High | Signal handler + drain ring before exit |
| EC2 CPU steal (shared core jitter) | Medium | Medium | CPU pinning + monitor steal_time via /proc/stat |
| WebSocket reconnect perde update | Medium | Medium | Boot resync via REST exchangeInfo at reconnect |
| Rust learning curve frustrante | High | Medium | Buffer +30-40h già allocato, peer review Gemini per non rallentarsi |

---

## Validation strategy

### Per modulo
- **Peer review Gemini Flash high obbligatoria** sui moduli marked CRITICAL (2, 4, 7, 9, 10)
- **Smoke test gate**: ogni modulo ha un test che deve passare PRIMA di passare al successivo
- **Compile gate**: `cargo build --release && cargo clippy -- -D warnings && cargo test` deve essere green

### End-to-end
- **24h side-by-side run su EC2 testnet**: Rust + Python sullo stesso istanza, stesso WS subscription, parità opp count + profit_perc entro 0.0001%
- **Performance gate**: flamegraph mostra che NESSUN component supera 2ms p99 nel hot path
- **PnL gate** (testnet): 100 trade 3-leg simulati, expected PnL vs actual entro 0.01%

### Production gate (mai live mainnet senza)
- 7 giorni run testnet 0 errori
- Audit Gemini multi-pass sull'intera codebase
- Audit umano (peer review fisica con un altro dev)
- ADR scritto in vault con tradeoff, kill switch, capital plan
- Approval esplicito user

---

## Costs

### Sviluppo (sunk cost)
- Effort 130-160h × ~$0/h (è il tuo tempo) = nullo cash
- Cloud sviluppo: usa istanza testnet free tier (12 mesi) — $0
- Gemini peer review costs: ~$0 (free tier o quota inclusa)

### Run-time (mensile, post-deploy)
- c5.xlarge Tokyo on-demand: ~$160/mese
- Storage EBS 20GB gp3: ~$2/mese
- Outbound network (Telegram + emergency liquidation): trascurabile
- **Totale**: ~$165/mese

### Break-even sul real-trading
- Capture rate optimist 15% × $9/giorno = $40/mese
- Netto = $40 - $165 = **-$125/mese (perdita)**
- → **No real-trading senza Tier 2 capital ($50-500k) + VIP1+**
- → Tieni come **showcase/blog asset**, run testnet only

---

## Timeline (proposta)

| Fase | Tempo | Output |
|---|---|---|
| Sprint 1 (8-12h, 1 weekend) | Moduli 1-2 (setup + Fixed8) | Foundation |
| Sprint 2 (12-18h, 1 weekend) | Moduli 3-4 (triangle index + orderbook) | State layer ready |
| Sprint 3 (16-22h, 1-2 weekend) | Moduli 5-7 (WS + producer + consumer) | Detection layer working |
| Sprint 4 (12-18h, 1 weekend) | Moduli 8-10 (signing + order + executor) | Trading layer (testnet) |
| Sprint 5 (8-12h, 1 weekend) | Moduli 11-12 (telegram + smoke test) | Integration green |
| Sprint 6 (10-15h, 1 weekend) | Moduli 13-14 (bench + deploy) | Production-ready (testnet) |
| **Totale** | **66-97h base + 30-40h buffer = ~100-140h** | |

Realistically spread over **6-10 weekends** if part-time, **3-4 weeks** se full-time.

---

## Reference

- Python source: [tech-and-finance/ArbitraggioTriangolare](https://github.com/tech-and-finance/ArbitraggioTriangolare)
- Architecture review Gemini Flash high (2026-05-09): vedi conversazione Claude session 2026-05-09
- Blog post draft (Tier 1 + Tier 2 narrative): `Vault/Projects/arbitraggio-triangolare-blog-draft.md`
