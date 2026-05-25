//! Binance `@bookTicker` WebSocket frame parsing.
//!
//! Frame schema (combined stream):
//! ```json
//! {
//!   "stream": "btcusdt@bookTicker",
//!   "data": {
//!     "u": 12345678,
//!     "s": "BTCUSDT",
//!     "b": "100500.00",
//!     "B": "1.50000000",
//!     "a": "100501.00",
//!     "A": "0.80000000"
//!   }
//! }
//! ```
//!
//! For raw single-stream (no combined wrapper), the schema is just the inner
//! `data` object. We support both.
//!
//! Hot path uses `simd-json` for ~5-10x speedup vs `serde_json`. The parser
//! takes a `&mut [u8]` buffer (simd-json mutates in place during tape build)
//! and returns a `BookTickerUpdate` struct with `Fixed8` fields.

use crate::error::{AppError, AppResult};
use crate::fixed8::Fixed8;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};

/// Process-global counter of qty fields capped to Fixed8::MAX on overflow.
/// Read via `qty_capped_count()` — exposed in telemetry tick to detect
/// anomalies (sudden spike on a non-shitcoin = real bug).
static QTY_CAPPED_COUNT: AtomicU64 = AtomicU64::new(0);

/// Read the current qty-capped counter. Used by main.rs telemetry.
pub fn qty_capped_count() -> u64 {
    QTY_CAPPED_COUNT.load(Ordering::Relaxed)
}

/// One bookTicker update parsed from a WebSocket frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookTickerUpdate {
    pub symbol: String,
    pub bid: Fixed8,
    pub bid_qty: Fixed8,
    pub ask: Fixed8,
    pub ask_qty: Fixed8,
    /// Update id from Binance (`u` field). Monotonic per stream.
    pub update_id: u64,
    /// True if any qty field (bid_qty or ask_qty) overflowed Fixed8 and was
    /// capped to MAX. Drain task uses this to drive per-symbol invalid
    /// kill-switch after N consecutive cap events (chronic cap = symbol
    /// produces only false-positive opportunities for retail budgets).
    pub was_qty_capped: bool,
}

/// Parse REST `/api/v3/ticker/bookTicker` response — same fields as the WS
/// frame but the response is an ARRAY of objects (no stream wrapper).
/// Used at boot and after reconnects for orderbook resync.
///
/// **Per-symbol fault tolerance**: if any single entry fails to parse (e.g.
/// shitcoin qty > Fixed8 max ~92 billion, malformed numeric), we skip just
/// that entry and continue. Returning a partial snapshot is far more useful
/// than aborting the entire resync. The caller can compare returned len vs
/// input array len to detect skipped entries.
pub fn parse_bookticker_rest_snapshot(buf: &mut [u8]) -> AppResult<Vec<BookTickerUpdate>> {
    use simd_json::prelude::*;

    let value: simd_json::BorrowedValue =
        simd_json::to_borrowed_value(buf).map_err(|e| AppError::Parse(format!("simd-json: {}", e)))?;

    let arr = value
        .as_array()
        .ok_or_else(|| AppError::Parse("expected JSON array".into()))?;

    let mut out = Vec::with_capacity(arr.len());
    let mut skipped = 0usize;
    for item in arr {
        match parse_one_rest_entry(item) {
            Ok(upd) => out.push(upd),
            Err(_) => skipped += 1,
        }
    }
    if skipped > 0 {
        tracing::debug!(
            skipped = skipped,
            kept = out.len(),
            "REST snapshot parse: skipped entries (likely qty overflow on shitcoins or malformed fields)"
        );
    }
    Ok(out)
}

/// Parse a single REST snapshot entry. Errors do NOT abort the whole snapshot.
fn parse_one_rest_entry(item: &simd_json::BorrowedValue) -> AppResult<BookTickerUpdate> {
    use simd_json::prelude::*;
    let symbol = item
        .get_str("symbol")
        .ok_or_else(|| AppError::Parse("missing 'symbol'".into()))?
        .to_string();
    let bid = item
        .get_str("bidPrice")
        .ok_or_else(|| AppError::Parse("missing 'bidPrice'".into()))?;
    let bid_qty = item
        .get_str("bidQty")
        .ok_or_else(|| AppError::Parse("missing 'bidQty'".into()))?;
    let ask = item
        .get_str("askPrice")
        .ok_or_else(|| AppError::Parse("missing 'askPrice'".into()))?;
    let ask_qty = item
        .get_str("askQty")
        .ok_or_else(|| AppError::Parse("missing 'askQty'".into()))?;

    Ok(BookTickerUpdate {
        symbol,
        bid: Fixed8::from_str(bid)?,
        bid_qty: parse_qty_capped(bid_qty),
        ask: Fixed8::from_str(ask)?,
        ask_qty: parse_qty_capped(ask_qty),
        update_id: 0,
        was_qty_capped: false,
    })
}

/// Message sent from the WS reader tasks to the Producer drain loop.
/// Lets the drain centrally handle both successful updates and parse-failure
/// kill-switch marking, since the drain is the only path that knows the
/// universe (String → SymbolId mapping).
pub enum FrameMessage {
    Update(BookTickerUpdate),
    Invalid(String),
}

/// Outcome of WS frame parsing with symbol context preserved on error.
/// Used by ws_connection.rs to drive the symbol kill-switch in the orderbook.
pub enum FrameParseOutcome {
    /// Valid frame, ready to be written into the orderbook.
    Ok(BookTickerUpdate),
    /// Numeric field parse failed but the symbol identifier was extractable.
    /// Caller MUST call `Orderbook::mark_invalid(symbol_id)` to prevent the
    /// Consumer from using stale data for this symbol.
    SymbolInvalid { symbol: String, error: String },
    /// Frame is so malformed (e.g. JSON corrupted) that no symbol identifier
    /// could be extracted. Just log and ignore — no kill-switch action.
    Malformed { error: String },
}

/// Parse a Binance bookTicker WS frame, returning a `FrameParseOutcome` that
/// preserves the symbol identifier on numeric parse failures. This is the
/// preferred entry point for the WS handler — `parse_bookticker_frame` is
/// kept for tests and the REST snapshot path which has different semantics.
pub fn parse_bookticker_frame_with_symbol(buf: &mut [u8]) -> FrameParseOutcome {
    use simd_json::prelude::*;

    let value: simd_json::BorrowedValue = match simd_json::to_borrowed_value(buf) {
        Ok(v) => v,
        Err(e) => {
            return FrameParseOutcome::Malformed {
                error: format!("simd-json: {}", e),
            }
        }
    };

    let data = match value.get("data") {
        Some(d) => d,
        None => &value,
    };

    let symbol = match data.get_str("s") {
        Some(s) => s.to_string(),
        None => {
            return FrameParseOutcome::Malformed {
                error: "missing field 's'".into(),
            }
        }
    };

    let bid_str = match data.get_str("b") {
        Some(s) => s,
        None => {
            return FrameParseOutcome::SymbolInvalid {
                symbol,
                error: "missing field 'b'".into(),
            }
        }
    };
    let bid_qty_str = match data.get_str("B") {
        Some(s) => s,
        None => {
            return FrameParseOutcome::SymbolInvalid {
                symbol,
                error: "missing field 'B'".into(),
            }
        }
    };
    let ask_str = match data.get_str("a") {
        Some(s) => s,
        None => {
            return FrameParseOutcome::SymbolInvalid {
                symbol,
                error: "missing field 'a'".into(),
            }
        }
    };
    let ask_qty_str = match data.get_str("A") {
        Some(s) => s,
        None => {
            return FrameParseOutcome::SymbolInvalid {
                symbol,
                error: "missing field 'A'".into(),
            }
        }
    };

    let update_id: u64 = data
        .get_u64("u")
        .or_else(|| data.get_i64("u").map(|n| n as u64))
        .unwrap_or(0);

    let bid = match Fixed8::from_str(bid_str) {
        Ok(v) => v,
        Err(e) => {
            return FrameParseOutcome::SymbolInvalid {
                symbol,
                error: format!("bid: {}", e),
            }
        }
    };
    let ask = match Fixed8::from_str(ask_str) {
        Ok(v) => v,
        Err(e) => {
            return FrameParseOutcome::SymbolInvalid {
                symbol,
                error: format!("ask: {}", e),
            }
        }
    };
    // qty fields are capped + report flag for per-symbol kill-switch in drain.
    let (bid_qty, bid_capped) = parse_qty_capped_reported(bid_qty_str);
    let (ask_qty, ask_capped) = parse_qty_capped_reported(ask_qty_str);

    FrameParseOutcome::Ok(BookTickerUpdate {
        symbol,
        bid,
        bid_qty,
        ask,
        ask_qty,
        update_id,
        was_qty_capped: bid_capped || ask_capped,
    })
}

/// Parse a qty + report whether overflow capping was triggered.
fn parse_qty_capped_reported(s: &str) -> (Fixed8, bool) {
    match Fixed8::from_str(s) {
        Ok(v) => (v, false),
        Err(_) => {
            QTY_CAPPED_COUNT.fetch_add(1, Ordering::Relaxed);
            (Fixed8::MAX, true)
        }
    }
}

/// Parse a qty (B/A) field, capping to Fixed8::MAX on overflow.
///
/// Some shitcoins (SHIB, PEPE, BONK) have top-of-book qty in trillions,
/// exceeding Fixed8 max ~92 billion (i64 / 10^8). For retail budgets ($22),
/// max consumed qty is well below the cap (~150M SHIB at typical price), so
/// capping is safe — the bot will simply see "abundant liquidity" instead of
/// dropping the entire frame and starving the orderbook for those symbols.
///
/// Prices (b/a) are NOT capped — overflow there indicates a malformed frame
/// and must propagate as error. Top BTC/ETH prices are <200k USD, well within
/// Fixed8 range.
fn parse_qty_capped(s: &str) -> Fixed8 {
    match Fixed8::from_str(s) {
        Ok(v) => v,
        Err(_) => {
            QTY_CAPPED_COUNT.fetch_add(1, Ordering::Relaxed);
            Fixed8::MAX
        }
    }
}

/// Parse a Binance bookTicker WebSocket frame from a mut byte buffer.
/// The buffer is consumed (mutated by simd-json during tape build).
///
/// Accepts both combined-stream wrapper `{"stream":..., "data":{...}}` and
/// raw single-stream payloads `{...}`.
pub fn parse_bookticker_frame(buf: &mut [u8]) -> AppResult<BookTickerUpdate> {
    use simd_json::prelude::*;

    let value: simd_json::BorrowedValue =
        simd_json::to_borrowed_value(buf).map_err(|e| AppError::Parse(format!("simd-json: {}", e)))?;

    // Combined stream wrapper has "data". Raw stream is the data object directly.
    let data = match value.get("data") {
        Some(d) => d,
        None => &value,
    };

    let symbol = data
        .get_str("s")
        .ok_or_else(|| AppError::Parse("missing field 's'".into()))?
        .to_string();
    let bid = data
        .get_str("b")
        .ok_or_else(|| AppError::Parse("missing field 'b'".into()))?;
    let bid_qty = data
        .get_str("B")
        .ok_or_else(|| AppError::Parse("missing field 'B'".into()))?;
    let ask = data
        .get_str("a")
        .ok_or_else(|| AppError::Parse("missing field 'a'".into()))?;
    let ask_qty = data
        .get_str("A")
        .ok_or_else(|| AppError::Parse("missing field 'A'".into()))?;

    // `u` (update_id) is u64 in Binance schema. Some test fixtures may omit it.
    let update_id: u64 = data
        .get_u64("u")
        .or_else(|| data.get_i64("u").map(|n| n as u64))
        .unwrap_or(0);

    Ok(BookTickerUpdate {
        symbol,
        bid: Fixed8::from_str(bid)?,
        bid_qty: parse_qty_capped(bid_qty),
        ask: Fixed8::from_str(ask)?,
        ask_qty: parse_qty_capped(ask_qty),
        update_id,
        was_qty_capped: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_buf(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    #[test]
    fn parses_combined_stream_frame() {
        let mut buf = make_buf(
            r#"{"stream":"btcusdt@bookTicker","data":{"u":40000000,"s":"BTCUSDT","b":"100500.00000000","B":"1.50000000","a":"100501.00000000","A":"0.80000000"}}"#,
        );
        let upd = parse_bookticker_frame(&mut buf).unwrap();
        assert_eq!(upd.symbol, "BTCUSDT");
        assert_eq!(upd.bid, Fixed8::from_str("100500").unwrap());
        assert_eq!(upd.bid_qty, Fixed8::from_str("1.5").unwrap());
        assert_eq!(upd.ask, Fixed8::from_str("100501").unwrap());
        assert_eq!(upd.ask_qty, Fixed8::from_str("0.8").unwrap());
        assert_eq!(upd.update_id, 40000000);
    }

    #[test]
    fn parses_raw_single_stream_frame() {
        let mut buf = make_buf(
            r#"{"u":42,"s":"ETHUSDT","b":"3500.50","B":"2.5","a":"3500.51","A":"1.0"}"#,
        );
        let upd = parse_bookticker_frame(&mut buf).unwrap();
        assert_eq!(upd.symbol, "ETHUSDT");
        assert_eq!(upd.bid, Fixed8::from_str("3500.50").unwrap());
        assert_eq!(upd.update_id, 42);
    }

    #[test]
    fn parses_high_precision_decimals() {
        let mut buf = make_buf(
            r#"{"data":{"u":1,"s":"NOTUSDT","b":"0.00012345","B":"4204225.6","a":"0.00012346","A":"162588.8"}}"#,
        );
        let upd = parse_bookticker_frame(&mut buf).unwrap();
        assert_eq!(upd.bid, Fixed8::from_str("0.00012345").unwrap());
        assert_eq!(upd.bid_qty, Fixed8::from_str("4204225.6").unwrap());
    }

    #[test]
    fn rejects_missing_symbol() {
        let mut buf = make_buf(r#"{"data":{"u":1,"b":"100","B":"1","a":"101","A":"1"}}"#);
        assert!(parse_bookticker_frame(&mut buf).is_err());
    }

    #[test]
    fn rejects_invalid_decimal() {
        let mut buf = make_buf(r#"{"data":{"u":1,"s":"X","b":"abc","B":"1","a":"1","A":"1"}}"#);
        assert!(parse_bookticker_frame(&mut buf).is_err());
    }

    #[test]
    fn handles_9_decimal_input_with_truncation() {
        // Binance shouldn't ever send 9 decimals, but Fixed8 truncates with a
        // single warn log instead of failing. Defensive.
        let mut buf = make_buf(
            r#"{"data":{"u":1,"s":"X","b":"0.000000019","B":"1","a":"0.0001","A":"1"}}"#,
        );
        let upd = parse_bookticker_frame(&mut buf).unwrap();
        // 0.000000019 truncates to 0.00000001 (= Fixed8(1))
        assert_eq!(upd.bid.raw(), 1);
    }

    #[test]
    fn caps_oversized_qty_to_max() {
        // SHIB-like: 1.14 trillion tokens in top-of-book qty exceeds Fixed8 max
        // (~92 billion). Cap to MAX instead of dropping the frame.
        let mut buf = make_buf(
            r#"{"data":{"u":1,"s":"SHIBUSDT","b":"0.00001234","B":"1142457540146.0","a":"0.00001235","A":"1142457540146.0"}}"#,
        );
        let upd = parse_bookticker_frame(&mut buf).unwrap();
        assert_eq!(upd.bid, Fixed8::from_str("0.00001234").unwrap());
        assert_eq!(upd.bid_qty, Fixed8::MAX);
        assert_eq!(upd.ask_qty, Fixed8::MAX);
    }

    #[test]
    fn oversized_price_still_errors() {
        // Prices overflowing Fixed8 (>92B USD per token) indicates malformed
        // frame — must propagate as error, NOT cap silently.
        let mut buf = make_buf(
            r#"{"data":{"u":1,"s":"X","b":"99999999999.0","B":"1","a":"1","A":"1"}}"#,
        );
        assert!(parse_bookticker_frame(&mut buf).is_err());
    }

    #[test]
    fn frame_with_symbol_returns_ok_on_valid_frame() {
        let mut buf = make_buf(
            r#"{"data":{"u":42,"s":"BTCUSDT","b":"100500","B":"1.5","a":"100501","A":"0.8"}}"#,
        );
        match parse_bookticker_frame_with_symbol(&mut buf) {
            FrameParseOutcome::Ok(upd) => assert_eq!(upd.symbol, "BTCUSDT"),
            other => panic!("expected Ok, got {:?}", std::mem::discriminant(&other)),
        }
    }

    #[test]
    fn frame_with_symbol_returns_invalid_on_bad_price() {
        // Numeric bid field corrupted but symbol identifiable → SymbolInvalid
        let mut buf = make_buf(
            r#"{"data":{"u":42,"s":"BTCUSDT","b":"abc","B":"1","a":"101","A":"1"}}"#,
        );
        match parse_bookticker_frame_with_symbol(&mut buf) {
            FrameParseOutcome::SymbolInvalid { symbol, .. } => {
                assert_eq!(symbol, "BTCUSDT");
            }
            _ => panic!("expected SymbolInvalid"),
        }
    }

    #[test]
    fn frame_with_symbol_returns_malformed_on_missing_symbol() {
        let mut buf = make_buf(r#"{"data":{"u":1,"b":"100","B":"1","a":"101","A":"1"}}"#);
        match parse_bookticker_frame_with_symbol(&mut buf) {
            FrameParseOutcome::Malformed { .. } => {}
            _ => panic!("expected Malformed"),
        }
    }

    #[test]
    fn frame_with_symbol_caps_oversized_qty_as_ok() {
        // qty overflow is capped silently — frame still returns Ok
        let mut buf = make_buf(
            r#"{"data":{"u":1,"s":"SHIBUSDT","b":"0.00001","B":"1142457540146.0","a":"0.00002","A":"1"}}"#,
        );
        match parse_bookticker_frame_with_symbol(&mut buf) {
            FrameParseOutcome::Ok(upd) => assert_eq!(upd.bid_qty, Fixed8::MAX),
            _ => panic!("expected Ok with capped qty"),
        }
    }

    #[test]
    fn parses_minimal_update_id_zero_when_absent() {
        let mut buf = make_buf(r#"{"data":{"s":"X","b":"1","B":"1","a":"1","A":"1"}}"#);
        let upd = parse_bookticker_frame(&mut buf).unwrap();
        assert_eq!(upd.update_id, 0);
    }
}
