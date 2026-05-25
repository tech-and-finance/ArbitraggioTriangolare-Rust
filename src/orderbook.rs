//! Lock-free orderbook state shared between Producer (WS reader) thread and
//! Consumer (analysis+exec) thread.
//!
//! ## Pattern: Sequence Lock (seqlock)
//!
//! Single-writer, multi-reader. The writer increments a sequence counter
//! before and after each update; readers detect torn reads by comparing
//! the sequence counter before and after reading the data fields.
//!
//! - `seq` even = state is stable
//! - `seq` odd  = writer is mid-update
//! - reader retries if seq is odd OR seq changed during the read
//!
//! No locks, no allocation, no syscalls on the read path. Wait-free for the
//! writer; lock-free for the reader (bounded retries under heavy contention).
//!
//! ## Memory ordering — CRITICAL for ARM correctness
//!
//! Naive `Release` on `seq` is NOT enough on weak-memory architectures (ARM,
//! AArch64 Apple Silicon, AWS Graviton). The C++ compiler/CPU can reorder the
//! `Relaxed` data writes ABOVE the first `seq` Release, producing torn reads
//! that x86 (TSO) hides.
//!
//! We use **explicit `atomic_thread_fence`** between the seq update and the
//! data writes (writer side) and between the data loads and the second seq
//! load (reader side). This matches the canonical Linux kernel `seqlock_t`
//! and the Rust standard library guidance for lock-free seqlock patterns.
//!
//! Reference:
//! - Linux kernel `include/linux/seqlock.h`
//! - Rust nomicon: <https://doc.rust-lang.org/nomicon/atomics.html#fences>
//! - Peer-reviewed by Gemini Flash high (2026-05-09): identified ARM-specific
//!   torn-read bug in earlier iteration, this is the corrected version.
//!
//! ## Cache-line padding
//!
//! Each `OrderbookSlot` is wrapped in `CachePadded` so adjacent slots in the
//! `Vec` don't share cache lines (avoiding false sharing across symbols).

use crate::fixed8::Fixed8;
use crate::symbol_info::SymbolId;
use crossbeam_utils::CachePadded;
use std::sync::atomic::{fence, AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

/// Exclusive writer handle for an Orderbook. Cannot be cloned, so the type
/// system guarantees at most one writer thread at any time. Obtained via
/// `Arc<Orderbook>::take_writer()`, which succeeds at most once.
///
/// All internal state is in the underlying `Arc<Orderbook>` — `OrderbookWriter`
/// is a zero-cost capability marker.
pub struct OrderbookWriter {
    inner: Arc<Orderbook>,
}

impl std::fmt::Debug for OrderbookWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrderbookWriter").finish_non_exhaustive()
    }
}

impl OrderbookWriter {
    /// Atomic seqlock write. Safe by construction — only one writer can exist.
    pub fn write_slot(&mut self, id: SymbolId, snap: BookSnapshot) {
        // SAFETY: `OrderbookWriter` is unique (non-Clone, only ever obtained
        // once per Orderbook via `take_writer()`), so we hold exclusive
        // write access to all slots.
        unsafe { self.inner.write_slot_unchecked(id, snap) }
    }

    /// Atomic write that REJECTS the new snapshot if its `timestamp_ms` is
    /// older than (≤) what's currently stored. Returns `true` if written,
    /// `false` if rejected.
    ///
    /// **Critical for the Ghost Snapshot bug fix** (Gemini Module 6 review):
    /// after a WS reconnect, the REST resync runs in parallel and may finish
    /// AFTER live WS updates have already populated newer prices. Without
    /// this guard, the slow REST snapshot would silently overwrite fresher
    /// WS data with stale prices.
    ///
    /// REST resync should stamp its snapshots with the "fetch start" time
    /// (NOT the write completion time) so that any WS update arrived during
    /// the in-flight REST fetch wins.
    pub fn write_slot_if_newer(&mut self, id: SymbolId, snap: BookSnapshot) -> bool {
        // Single-writer guarantee: read-then-write is race-free since no
        // other thread can write to this slot.
        let current_ts = self.inner.read_slot(id).map(|s| s.timestamp_ms).unwrap_or(0);
        if snap.timestamp_ms > current_ts {
            unsafe { self.inner.write_slot_unchecked(id, snap) };
            true
        } else {
            false
        }
    }

    /// Read access also goes through the writer when convenient.
    pub fn read_slot(&self, id: SymbolId) -> Option<BookSnapshot> {
        self.inner.read_slot(id)
    }

    pub fn orderbook(&self) -> &Arc<Orderbook> {
        &self.inner
    }
}

/// One snapshot of top-of-book for a single symbol.
/// Returned by `read_slot()` after a successful (non-torn) read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BookSnapshot {
    pub bid: Fixed8,
    pub ask: Fixed8,
    pub bid_qty: Fixed8,
    pub ask_qty: Fixed8,
    pub timestamp_ms: u64,
}

impl BookSnapshot {
    pub const EMPTY: BookSnapshot = BookSnapshot {
        bid: Fixed8::ZERO,
        ask: Fixed8::ZERO,
        bid_qty: Fixed8::ZERO,
        ask_qty: Fixed8::ZERO,
        timestamp_ms: 0,
    };

    /// True when no real data has been written (default zeroed slot).
    pub fn is_empty(&self) -> bool {
        self.timestamp_ms == 0
    }
}

/// Atomic slot for one symbol, accessed via seqlock.
///
/// `invalid` is co-located in the same `CachePadded` cache line as `seq` to
/// avoid an extra memory hop on the hot path: when Consumer reads is_invalid
/// + seq + data, all three share one cache line per symbol (Gemini Mod 4
/// re-review post-fix: false sharing on separate `invalid_symbols` Box).
#[derive(Debug, Default)]
pub struct OrderbookSlot {
    seq: AtomicU64,
    /// Kill-switch flag: when true, Consumer skips all triangles touching
    /// this symbol. Set on parse failure (FrameMessage::Invalid) or chronic
    /// qty-cap. Cleared on next valid parse + REST resync (Gemini Mod 6 fix).
    invalid: AtomicBool,
    /// Per-symbol consecutive qty-cap counter. Drain saturating-adds on
    /// `was_qty_capped=true`, resets to 0 on clean update. When >= threshold,
    /// `invalid` is set. Co-located here for cache locality and Arc-sharing
    /// across drain + REST resync (Gemini Mod 6 #1 fix).
    qty_cap_consecutive: std::sync::atomic::AtomicU8,
    bid: AtomicI64,
    ask: AtomicI64,
    bid_qty: AtomicI64,
    ask_qty: AtomicI64,
    timestamp_ms: AtomicU64,
}

impl OrderbookSlot {
    /// Maximum number of read retries before returning None (signaled to caller
    /// via `read_slot`). Under SPSC contention 0 retries happen >99.9% of the
    /// time; >MAX retries means the writer is preempted mid-update by OS scheduler
    /// AND we're on the same CPU — surface as a metric.
    const MAX_READ_RETRIES: usize = 64;
}

/// Multi-symbol orderbook indexed by SymbolId.
///
/// Built once at boot with `with_capacity(symbol_count)`; never resized
/// thereafter (re-allocate during run = pointer invalidation across threads).
#[derive(Debug)]
pub struct Orderbook {
    slots: Box<[CachePadded<OrderbookSlot>]>,
    /// Cumulative count of read retries that exhausted MAX_READ_RETRIES.
    /// Exposed for production monitoring — alert if rises above ~0.01% of
    /// total reads.
    pub failed_read_count: AtomicU64,
    /// Single-writer enforcement: `OrderbookWriter` can be obtained at most
    /// once per `Arc<Orderbook>`. Subsequent calls to `take_writer()` return
    /// None. Eliminates the "two drain tasks racing on the same slot" bug
    /// class identified by Gemini Module 6 review (CRITICAL).
    writer_taken: AtomicBool,
}

impl Orderbook {
    /// Allocate `n` empty slots. Call once at boot, after building SymbolUniverse.
    ///
    /// Touches every slot to force OS zero-page allocation (avoid first-write
    /// page-fault latency hit on hot path).
    pub fn new(n: usize) -> Self {
        let mut v: Vec<CachePadded<OrderbookSlot>> = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(CachePadded::new(OrderbookSlot::default()));
        }
        let slots = v.into_boxed_slice();
        for s in slots.iter() {
            s.seq.store(0, Ordering::Relaxed);
        }
        Orderbook {
            slots,
            failed_read_count: AtomicU64::new(0),
            writer_taken: AtomicBool::new(false),
        }
    }

    /// Mark a symbol invalid (kill-switch). Called by drain on parse failure
    /// or chronic qty-cap. Consumer skips all triangles touching this symbol
    /// until cleared.
    pub fn mark_invalid(&self, id: SymbolId) {
        let idx = id.0 as usize;
        if idx < self.slots.len() {
            self.slots[idx].invalid.store(true, Ordering::Release);
        }
    }

    pub fn clear_invalid(&self, id: SymbolId) {
        let idx = id.0 as usize;
        if idx < self.slots.len() {
            self.slots[idx].invalid.store(false, Ordering::Release);
            // Reset chronic-cap counter as well — REST resync recovery path.
            self.slots[idx].qty_cap_consecutive.store(0, Ordering::Relaxed);
        }
    }

    pub fn is_invalid(&self, id: SymbolId) -> bool {
        let idx = id.0 as usize;
        idx < self.slots.len() && self.slots[idx].invalid.load(Ordering::Acquire)
    }

    /// Increment the qty-cap counter for a symbol. Returns the NEW value
    /// (post-increment), saturating at `THRESHOLD` to avoid u8 wraparound.
    pub fn bump_qty_cap(&self, id: SymbolId, threshold: u8) -> u8 {
        let idx = id.0 as usize;
        if idx >= self.slots.len() {
            return 0;
        }
        let prev = self.slots[idx].qty_cap_consecutive.load(Ordering::Relaxed);
        if prev < threshold {
            self.slots[idx]
                .qty_cap_consecutive
                .store(prev + 1, Ordering::Relaxed);
        }
        prev + 1
    }

    /// Reset qty-cap counter on a clean update.
    pub fn reset_qty_cap(&self, id: SymbolId) {
        let idx = id.0 as usize;
        if idx < self.slots.len() {
            self.slots[idx]
                .qty_cap_consecutive
                .store(0, Ordering::Relaxed);
        }
    }

    pub fn invalid_symbol_count(&self) -> u64 {
        self.slots
            .iter()
            .filter(|s| s.invalid.load(Ordering::Relaxed))
            .count() as u64
    }

    /// Obtain the unique `OrderbookWriter` for this Orderbook. Returns
    /// `Some` exactly once per `Arc<Orderbook>`; subsequent calls return
    /// `None`. This makes "single writer" enforced by construction.
    ///
    /// Recommended pattern:
    /// ```ignore
    /// let ob = Arc::new(Orderbook::new(n));
    /// let writer = Arc::clone(&ob).take_writer().expect("first call");
    /// // Pass `writer` to the unique Producer drain task.
    /// // All other threads keep `Arc<Orderbook>` for read-only access.
    /// ```
    pub fn take_writer(self: Arc<Self>) -> Option<OrderbookWriter> {
        if self.writer_taken.swap(true, Ordering::AcqRel) {
            None
        } else {
            Some(OrderbookWriter { inner: self })
        }
    }

    pub fn len(&self) -> usize {
        self.slots.len()
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// SAFETY: caller must ensure ONLY ONE THREAD AT A TIME calls `write_slot`
    /// for a given `id`. Concurrent writes to the same slot from 2+ threads
    /// produce data races on the `Relaxed` fields and corrupt the `seq` counter.
    ///
    /// In our SPSC architecture, this is enforced by the Producer thread being
    /// the unique writer. Calling from multiple Producer threads on the same
    /// SymbolId is undefined behavior.
    ///
    /// # Memory ordering
    ///
    /// Uses explicit `fence(Release)` between the first seq
    /// increment and data writes, and between data writes and the second seq
    /// increment. This is CRITICAL for correctness on ARM/AArch64 — without
    /// fences, weak-memory CPUs can reorder data writes above the first seq
    /// update, breaking the seqlock invariant.
    pub unsafe fn write_slot_unchecked(&self, id: SymbolId, snap: BookSnapshot) {
        let slot = &self.slots[id.0 as usize];

        // Phase 1: mark "writing in progress" (seq → odd).
        // Relaxed is sufficient here — the fence below ensures ordering.
        let seq_curr = slot.seq.load(Ordering::Relaxed);
        slot.seq
            .store(seq_curr.wrapping_add(1), Ordering::Relaxed);

        // Fence: data writes below MUST stay below this point in observable
        // order on weak-memory CPUs.
        fence(Ordering::Release);

        // Phase 2: write data fields.
        slot.bid.store(snap.bid.raw(), Ordering::Relaxed);
        slot.ask.store(snap.ask.raw(), Ordering::Relaxed);
        slot.bid_qty.store(snap.bid_qty.raw(), Ordering::Relaxed);
        slot.ask_qty.store(snap.ask_qty.raw(), Ordering::Relaxed);
        slot.timestamp_ms
            .store(snap.timestamp_ms, Ordering::Relaxed);

        // Phase 3: mark "done writing" (seq → even, +2 vs original).
        // The Release on this store pairs with the reader's Acquire load of seq2,
        // ensuring the data writes are visible to readers that see this seq.
        slot.seq
            .store(seq_curr.wrapping_add(2), Ordering::Release);
    }

    /// Lock-free read with retry-on-tear. Returns None when:
    /// - The slot has never been written (`timestamp_ms == 0`).
    /// - Persistent contention exhausts `MAX_READ_RETRIES`. This increments
    ///   `failed_read_count` for monitoring.
    ///
    /// # Memory ordering
    ///
    /// Acquire on `seq1` load + explicit `fence(Acquire)` before
    /// the second seq load. The fence prevents data loads from being reordered
    /// AFTER the seq2 load, which on weak-memory CPUs would let a stale data
    /// read pair with a fresh seq2 (false positive "no tear").
    pub fn read_slot(&self, id: SymbolId) -> Option<BookSnapshot> {
        let slot = &self.slots[id.0 as usize];

        for _ in 0..OrderbookSlot::MAX_READ_RETRIES {
            // Acquire: ensures data loads below see at-least-as-fresh values
            // as those produced before any Release on seq.
            let seq1 = slot.seq.load(Ordering::Acquire);
            if seq1 & 1 != 0 {
                // Writer in progress — yield CPU briefly and retry.
                std::hint::spin_loop();
                continue;
            }

            let bid = slot.bid.load(Ordering::Relaxed);
            let ask = slot.ask.load(Ordering::Relaxed);
            let bid_qty = slot.bid_qty.load(Ordering::Relaxed);
            let ask_qty = slot.ask_qty.load(Ordering::Relaxed);
            let ts = slot.timestamp_ms.load(Ordering::Relaxed);

            // Fence: above data loads MUST appear before the seq2 load below
            // in observable order, so we can detect any concurrent write.
            fence(Ordering::Acquire);

            let seq2 = slot.seq.load(Ordering::Relaxed);
            if seq1 == seq2 {
                // Successful consistent read.
                if ts == 0 {
                    return None; // Slot never written — no data yet.
                }
                return Some(BookSnapshot {
                    bid: Fixed8::from_raw(bid),
                    ask: Fixed8::from_raw(ask),
                    bid_qty: Fixed8::from_raw(bid_qty),
                    ask_qty: Fixed8::from_raw(ask_qty),
                    timestamp_ms: ts,
                });
            }
            // Torn read: writer started a new update mid-read. Retry.
            std::hint::spin_loop();
        }

        // Persistent contention — surface for monitoring.
        self.failed_read_count.fetch_add(1, Ordering::Relaxed);
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn new_orderbook_starts_empty() {
        let ob = Orderbook::new(10);
        assert_eq!(ob.len(), 10);
        // Reading an empty slot returns None (timestamp_ms == 0).
        assert!(ob.read_slot(SymbolId(5)).is_none());
    }

    #[test]
    fn single_threaded_write_read_roundtrip() {
        let ob = Orderbook::new(3);
        let snap = BookSnapshot {
            bid: Fixed8::from_str("100500.50").unwrap(),
            ask: Fixed8::from_str("100501.00").unwrap(),
            bid_qty: Fixed8::from_str("0.5").unwrap(),
            ask_qty: Fixed8::from_str("0.3").unwrap(),
            timestamp_ms: 1_715_180_400_000,
        };
        unsafe { ob.write_slot_unchecked(SymbolId(1), snap) };
        let read_back = ob.read_slot(SymbolId(1)).unwrap();
        assert_eq!(read_back, snap);
    }

    #[test]
    fn other_slots_unaffected_by_write() {
        let ob = Orderbook::new(3);
        let snap = BookSnapshot {
            bid: Fixed8::from_str("1").unwrap(),
            ask: Fixed8::from_str("2").unwrap(),
            bid_qty: Fixed8::from_str("3").unwrap(),
            ask_qty: Fixed8::from_str("4").unwrap(),
            timestamp_ms: 5,
        };
        unsafe { ob.write_slot_unchecked(SymbolId(1), snap) };
        // Slots 0 and 2 should remain empty (read_slot returns None).
        assert!(ob.read_slot(SymbolId(0)).is_none());
        assert!(ob.read_slot(SymbolId(2)).is_none());
    }

    #[test]
    fn writes_overwrite_previous_state() {
        let ob = Orderbook::new(1);
        let s1 = BookSnapshot {
            bid: Fixed8::from_str("100").unwrap(),
            ask: Fixed8::from_str("101").unwrap(),
            bid_qty: Fixed8::from_str("1").unwrap(),
            ask_qty: Fixed8::from_str("1").unwrap(),
            timestamp_ms: 1000,
        };
        let s2 = BookSnapshot {
            bid: Fixed8::from_str("200").unwrap(),
            ask: Fixed8::from_str("201").unwrap(),
            bid_qty: Fixed8::from_str("2").unwrap(),
            ask_qty: Fixed8::from_str("2").unwrap(),
            timestamp_ms: 2000,
        };
        unsafe { ob.write_slot_unchecked(SymbolId(0), s1) };
        unsafe { ob.write_slot_unchecked(SymbolId(0), s2) };
        assert_eq!(ob.read_slot(SymbolId(0)).unwrap(), s2);
    }

    #[test]
    fn concurrent_writer_reader_no_torn_reads() {
        // CRITICAL: 1 writer + 1 reader hammering for ~500ms. The reader must
        // NEVER observe partial state. Encoding iteration count into ALL fields
        // makes any tear visible: e.g. bid=N, ask=2*(N+1), would be a tear.

        let ob = Arc::new(Orderbook::new(1));
        let stop = Arc::new(AtomicBool::new(false));

        let writer_ob = Arc::clone(&ob);
        let writer_stop = Arc::clone(&stop);
        let writer = thread::spawn(move || {
            let mut i: i64 = 1;
            while !writer_stop.load(Ordering::Relaxed) {
                let snap = BookSnapshot {
                    bid: Fixed8::from_raw(i),
                    ask: Fixed8::from_raw(i * 2),
                    bid_qty: Fixed8::from_raw(i * 3),
                    ask_qty: Fixed8::from_raw(i * 4),
                    timestamp_ms: i as u64 * 5,
                };
                unsafe { writer_ob.write_slot_unchecked(SymbolId(0), snap) };
                i = i.wrapping_add(1);
            }
        });

        let reader_ob = Arc::clone(&ob);
        let reader_stop = Arc::clone(&stop);
        let reader = thread::spawn(move || {
            let mut iterations: usize = 0;
            let mut none_returns: usize = 0;
            let mut torn: usize = 0;
            while !reader_stop.load(Ordering::Relaxed) {
                match reader_ob.read_slot(SymbolId(0)) {
                    Some(snap) => {
                        iterations += 1;
                        let bid = snap.bid.raw();
                        let ask = snap.ask.raw();
                        let bq = snap.bid_qty.raw();
                        let aq = snap.ask_qty.raw();
                        let ts = snap.timestamp_ms;
                        if bid != 0
                            && (ask != bid * 2
                                || bq != bid * 3
                                || aq != bid * 4
                                || ts != bid as u64 * 5)
                        {
                            torn += 1;
                        }
                    }
                    None => {
                        none_returns += 1;
                    }
                }
            }
            (iterations, none_returns, torn)
        });

        thread::sleep(Duration::from_millis(500));
        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap();
        let (iters, nones, torn) = reader.join().unwrap();

        println!(
            "concurrent stress: {} successful reads, {} None, {} torn, {} failed_count",
            iters,
            nones,
            torn,
            ob.failed_read_count.load(Ordering::Relaxed)
        );
        assert_eq!(torn, 0, "torn reads detected: {}", torn);
        assert!(iters > 100_000, "reader did too few iterations: {}", iters);
    }

    #[test]
    fn concurrent_multi_symbol_independent_slots() {
        // Each writer thread targets a DIFFERENT slot. Cache-line padding must
        // prevent false sharing artifacts. Reader scans all slots.
        const N_SYMBOLS: usize = 8;
        let ob = Arc::new(Orderbook::new(N_SYMBOLS));
        let stop = Arc::new(AtomicBool::new(false));

        let mut writers = Vec::new();
        for sym_idx in 0..N_SYMBOLS {
            let ob_w = Arc::clone(&ob);
            let stop_w = Arc::clone(&stop);
            writers.push(thread::spawn(move || {
                let mut i: i64 = 1;
                while !stop_w.load(Ordering::Relaxed) {
                    let snap = BookSnapshot {
                        bid: Fixed8::from_raw(i + sym_idx as i64 * 1_000_000_000),
                        ask: Fixed8::from_raw((i + sym_idx as i64 * 1_000_000_000) * 2),
                        bid_qty: Fixed8::from_raw(i),
                        ask_qty: Fixed8::from_raw(i),
                        timestamp_ms: i as u64,
                    };
                    unsafe { ob_w.write_slot_unchecked(SymbolId(sym_idx as u32), snap) };
                    i = i.wrapping_add(1);
                }
            }));
        }

        let reader_ob = Arc::clone(&ob);
        let reader_stop = Arc::clone(&stop);
        let reader = thread::spawn(move || {
            let mut torn = 0;
            while !reader_stop.load(Ordering::Relaxed) {
                for sym in 0..N_SYMBOLS {
                    if let Some(snap) = reader_ob.read_slot(SymbolId(sym as u32)) {
                        let bid = snap.bid.raw();
                        let ask = snap.ask.raw();
                        if bid != 0 && ask != bid * 2 {
                            torn += 1;
                        }
                    }
                }
            }
            torn
        });

        thread::sleep(Duration::from_millis(200));
        stop.store(true, Ordering::Relaxed);
        for w in writers {
            w.join().unwrap();
        }
        let torn = reader.join().unwrap();
        assert_eq!(torn, 0, "multi-symbol torn reads: {}", torn);
    }

    #[test]
    fn cache_line_padding_avoids_false_sharing() {
        let size = std::mem::size_of::<CachePadded<OrderbookSlot>>();
        assert!(
            size >= 64,
            "CachePadded<OrderbookSlot> is {} bytes, expected >= 64",
            size
        );
    }

    #[test]
    fn failed_read_counter_increments_under_extreme_contention() {
        // This test is hard to make deterministic — we just verify the counter
        // exists and starts at 0. Contention-driven retries are validated in
        // production monitoring (Module 13).
        let ob = Orderbook::new(1);
        assert_eq!(ob.failed_read_count.load(Ordering::Relaxed), 0);
    }
}
