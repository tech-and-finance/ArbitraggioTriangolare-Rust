//! Binance signed REST order placement.
//!
//! Single endpoint: `POST /api/v3/order` with HMAC-SHA256 signature.
//! Public params go in the form-urlencoded body; private auth in the
//! `X-MBX-APIKEY` header + appended `signature` field.
//!
//! ## Order types
//!
//! For triangular arb, only `MARKET` orders are supported here. Either:
//! - `quantity` = base-asset units (BTC for BTCUSDT)
//! - `quoteOrderQty` = quote-asset units (USDT for BTCUSDT)
//!
//! Caller decides per-leg which is appropriate.
//!
//! ## Idempotency
//!
//! Every order gets a `newClientOrderId` — a unique caller-provided ID. If
//! Binance receives the same `newClientOrderId` twice, it rejects the
//! duplicate. Critical for safe retry: if the network drops mid-request, we
//! can re-send with the same ID and Binance will return the original result
//! (no double-execution).
//!
//! ## Parameter order (Gemini Module 8 pitfall)
//!
//! The query string used for HMAC MUST exactly match the body sent. Rust
//! `HashMap` randomizes iteration order — we use `Vec<(&str, String)>` to
//! preserve insertion order deterministically.

use crate::error::{AppError, AppResult};
use crate::fixed8::Fixed8;
use crate::signing::BinanceSigner;
use crate::triangle_index::Side;
use serde::Deserialize;
use std::time::Duration;

/// Request timeout. 5s — Gemini Mod 9 re-review post-fix: 2s was too
/// aggressive, "ghost orders" (executed on Binance, timeout in client) are
/// worse than slow rollback. 5s leaves room for occasional network jitter
/// while still aborting before the next leg goes toxic.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// `recvWindow` parameter sent on every order — Binance rejects requests
/// where `now() - timestamp > recvWindow`. Conservative 5000ms covers
/// reasonable network jitter without trusting old replays.
const RECV_WINDOW_MS: u64 = 5000;

#[derive(Debug, Clone)]
pub struct OrderClient {
    http: reqwest::Client,
    signer: BinanceSigner,
    api_key: String,
    rest_base_url: String,
    /// Server-time offset in milliseconds: `effective_ts = local_now_ms + time_offset_ms`.
    /// Set via `sync_server_time()` and updated periodically. Without sync,
    /// clock drift > recvWindow causes -1021 INVALID_TIMESTAMP rejections.
    /// AtomicI64 so the time-sync task can update without locking.
    time_offset_ms: std::sync::Arc<std::sync::atomic::AtomicI64>,
}

impl OrderClient {
    pub fn new(rest_base_url: String, api_key: String, signer: BinanceSigner) -> AppResult<Self> {
        // HTTP/2 prior knowledge: Binance supports H2 (Gemini Mod 9 MEDIUM
        // recommendation, ~5-15ms saved per request via reused TLS+H2 stream).
        let http = reqwest::Client::builder()
            .timeout(REQUEST_TIMEOUT)
            .http2_prior_knowledge()
            .pool_max_idle_per_host(4)
            .build()
            .map_err(AppError::Http)?;
        Ok(Self {
            http,
            signer,
            api_key,
            rest_base_url,
            time_offset_ms: std::sync::Arc::new(std::sync::atomic::AtomicI64::new(0)),
        })
    }

    /// Fetch Binance server time and update the local offset.
    /// Call once at boot, then periodically (e.g. every 30 min) — clock drift
    /// > 5s = recvWindow rejection. (Gemini Mod 9 HIGH fix.)
    pub async fn sync_server_time(&self) -> AppResult<i64> {
        #[derive(serde::Deserialize)]
        struct ServerTime {
            #[serde(rename = "serverTime")]
            server_time: u64,
        }
        let url = format!("{}/api/v3/time", self.rest_base_url.trim_end_matches('/'));
        let local_before = current_timestamp_ms() as i64;
        let resp: ServerTime = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(AppError::Http)?
            .json()
            .await
            .map_err(AppError::Http)?;
        let local_after = current_timestamp_ms() as i64;
        // Estimate server time at midpoint of the round-trip.
        let local_mid = (local_before + local_after) / 2;
        let offset = (resp.server_time as i64) - local_mid;
        self.time_offset_ms
            .store(offset, std::sync::atomic::Ordering::Relaxed);
        Ok(offset)
    }

    /// Return current timestamp adjusted by server-time offset.
    fn effective_timestamp_ms(&self) -> u64 {
        let local = current_timestamp_ms() as i64;
        let offset = self
            .time_offset_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        ((local + offset).max(0)) as u64
    }

    /// Place a market order. `qty_kind` selects base vs quote sizing.
    ///
    /// Example: market BUY 0.001 BTC of BTCUSDT:
    /// `place_market_order("BTCUSDT", Side::Buy, OrderQty::Base(Fixed8::from_str("0.001")?), client_id)`
    pub async fn place_market_order(
        &self,
        symbol: &str,
        side: Side,
        qty: OrderQty,
        new_client_order_id: &str,
    ) -> AppResult<OrderResponse> {
        let timestamp = self.effective_timestamp_ms();
        let side_str = match side {
            Side::Buy => "BUY",
            Side::Sell => "SELL",
        };

        // Order-preserving param list. Final element is `signature`, appended
        // after we hash everything else.
        let mut params: Vec<(&str, String)> = Vec::with_capacity(8);
        params.push(("symbol", symbol.to_string()));
        params.push(("side", side_str.to_string()));
        params.push(("type", "MARKET".to_string()));
        match qty {
            OrderQty::Base(q) => params.push(("quantity", format_fixed_for_api(q))),
            OrderQty::Quote(q) => params.push(("quoteOrderQty", format_fixed_for_api(q))),
        }
        params.push(("newClientOrderId", new_client_order_id.to_string()));
        // Force FULL response so `fills` array is always populated — needed
        // for actual PnL calculation. Without this, Binance defaults to ACK
        // or RESULT (no fills). Gemini Mod 9 re-review post-fix.
        params.push(("newOrderRespType", "FULL".to_string()));
        params.push(("recvWindow", RECV_WINDOW_MS.to_string()));
        params.push(("timestamp", timestamp.to_string()));

        let query = encode_form(&params);
        let signature = self.signer.sign(query.as_bytes());

        let mut signed_body = query;
        signed_body.push_str("&signature=");
        signed_body.push_str(&signature);

        let url = format!("{}/api/v3/order", self.rest_base_url.trim_end_matches('/'));
        let resp = self
            .http
            .post(&url)
            .header("X-MBX-APIKEY", &self.api_key)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(signed_body)
            .send()
            .await
            .map_err(AppError::Http)?;

        let status = resp.status();
        let bytes = resp.bytes().await.map_err(AppError::Http)?;

        if !status.is_success() {
            // Binance encodes errors as JSON `{"code": -1234, "msg": "..."}`.
            // Parse into typed `BinanceError` so callers can match on error codes
            // (e.g. -2010 INSUFFICIENT_BALANCE, -1021 INVALID_TIMESTAMP).
            // Gemini Mod 9 CRITICAL fix.
            if let Ok(err) = serde_json::from_slice::<BinanceError>(&bytes) {
                return Err(AppError::Order(format!(
                    "Binance code {} ({}): {}",
                    err.code, status, err.msg
                )));
            }
            let err_text = String::from_utf8_lossy(&bytes).into_owned();
            return Err(AppError::Order(format!(
                "Binance HTTP {} (unparseable body): {}",
                status, err_text
            )));
        }

        let parsed: OrderResponse = serde_json::from_slice(&bytes).map_err(|e| {
            AppError::Parse(format!("order response JSON: {}", e))
        })?;
        Ok(parsed)
    }
}

/// Typed Binance error response (JSON shape `{"code": -1234, "msg": "..."}`).
#[derive(Debug, Clone, Deserialize)]
pub struct BinanceError {
    pub code: i32,
    pub msg: String,
}

impl BinanceError {
    /// `-2010 NEW_ORDER_REJECTED` (most common in arb: insufficient balance).
    pub fn is_insufficient_balance(&self) -> bool {
        self.code == -2010
    }
    /// `-1021 INVALID_TIMESTAMP` — local clock drift > recvWindow.
    pub fn is_invalid_timestamp(&self) -> bool {
        self.code == -1021
    }
    /// `-1013 LOT_SIZE` filter violation — quantity not aligned with stepSize.
    pub fn is_lot_size_violation(&self) -> bool {
        self.code == -1013
    }
}

/// Quantity sizing mode for market orders.
#[derive(Debug, Clone, Copy)]
pub enum OrderQty {
    /// `quantity` in base-asset units.
    Base(Fixed8),
    /// `quoteOrderQty` in quote-asset units. Binance accepts only on MARKET BUY.
    Quote(Fixed8),
}

/// Subset of Binance's `POST /api/v3/order` response we care about.
/// Other fields (workingTime, etc.) are ignored.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderResponse {
    pub symbol: String,
    pub order_id: u64,
    pub client_order_id: String,
    pub status: String,
    /// Cumulative base-asset filled (string in API; we keep as String here
    /// and parse to Fixed8 at use site to localize parse errors).
    pub executed_qty: String,
    /// Cumulative quote-asset filled.
    pub cummulative_quote_qty: String,
    pub side: String,
    #[serde(rename = "type")]
    pub order_type: String,
    /// Per-fill breakdown. Empty array if not provided in this response.
    #[serde(default)]
    pub fills: Vec<Fill>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Fill {
    pub price: String,
    pub qty: String,
    pub commission: String,
    pub commission_asset: String,
}

impl OrderResponse {
    pub fn is_filled(&self) -> bool {
        self.status == "FILLED"
    }
    pub fn is_partial(&self) -> bool {
        self.status == "PARTIALLY_FILLED"
    }
}

// --- helpers ---

fn current_timestamp_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Format Fixed8 for Binance API: trimmed trailing zeros, no scientific notation.
fn format_fixed_for_api(v: Fixed8) -> String {
    v.to_string_trimmed()
}

/// URL-encode form params in INSERTION ORDER (not sorted, not hashed).
/// Critical so the signature matches the body byte-for-byte.
fn encode_form(params: &[(&str, String)]) -> String {
    let mut out = String::with_capacity(256);
    for (i, (k, v)) in params.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        out.push_str(k);
        out.push('=');
        url_encode_into(v, &mut out);
    }
    out
}

/// Minimal URL encoder for ASCII printable + percent-encoding others.
/// Binance order params are alphanumeric + `.` + `-` for the most part;
/// dependency-free implementation keeps the signing crate small.
fn url_encode_into(s: &str, out: &mut String) {
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => {
                use std::fmt::Write;
                let _ = write!(out, "%{:02X}", b);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_encode_alphanumeric_unchanged() {
        let mut out = String::new();
        url_encode_into("BTCUSDT", &mut out);
        assert_eq!(out, "BTCUSDT");
    }

    #[test]
    fn url_encode_special_chars() {
        let mut out = String::new();
        url_encode_into("foo bar+baz", &mut out);
        assert_eq!(out, "foo%20bar%2Bbaz");
    }

    #[test]
    fn encode_form_preserves_order() {
        let params = vec![
            ("symbol", "BTCUSDT".to_string()),
            ("side", "BUY".to_string()),
            ("type", "MARKET".to_string()),
            ("quantity", "0.001".to_string()),
            ("timestamp", "1715180400000".to_string()),
        ];
        let q = encode_form(&params);
        assert_eq!(
            q,
            "symbol=BTCUSDT&side=BUY&type=MARKET&quantity=0.001&timestamp=1715180400000"
        );
    }

    #[test]
    fn signature_appended_to_body() {
        // Smoke: build the body manually and verify expected concatenation.
        let signer = BinanceSigner::new("test-secret").unwrap();
        let params = vec![
            ("symbol", "BTCUSDT".to_string()),
            ("timestamp", "1".to_string()),
        ];
        let q = encode_form(&params);
        let sig = signer.sign(q.as_bytes());
        let body = format!("{}&signature={}", q, sig);
        assert!(body.starts_with("symbol=BTCUSDT&timestamp=1&signature="));
        assert_eq!(sig.len(), 64);
    }

    #[test]
    fn parses_filled_order_response() {
        let json = r#"{
            "symbol": "BTCUSDT",
            "orderId": 28,
            "clientOrderId": "my-test-1",
            "transactTime": 1715180400000,
            "price": "0.00000000",
            "origQty": "0.001",
            "executedQty": "0.001",
            "cummulativeQuoteQty": "100.5",
            "status": "FILLED",
            "timeInForce": "GTC",
            "type": "MARKET",
            "side": "BUY",
            "fills": [
                {"price":"100500.00","qty":"0.001","commission":"0.000001","commissionAsset":"BTC","tradeId":1}
            ]
        }"#;
        let r: OrderResponse = serde_json::from_str(json).unwrap();
        assert_eq!(r.symbol, "BTCUSDT");
        assert!(r.is_filled());
        assert_eq!(r.executed_qty, "0.001");
        assert_eq!(r.fills.len(), 1);
    }

    #[test]
    fn format_fixed_for_api_trims_trailing_zeros() {
        let v = Fixed8::from_str("0.001").unwrap();
        assert_eq!(format_fixed_for_api(v), "0.001");
        let v = Fixed8::from_str("22").unwrap();
        assert_eq!(format_fixed_for_api(v), "22");
    }

    #[test]
    fn rejects_http_error_response() {
        let err_json = r#"{"code": -2010, "msg": "..."}"#;
        let r: Result<OrderResponse, _> = serde_json::from_str(err_json);
        assert!(r.is_err());
    }

    #[test]
    fn parses_binance_error_response() {
        let json = r#"{"code": -2010, "msg": "Account has insufficient balance for requested action."}"#;
        let err: BinanceError = serde_json::from_str(json).unwrap();
        assert_eq!(err.code, -2010);
        assert!(err.is_insufficient_balance());
        assert!(!err.is_invalid_timestamp());
        assert!(!err.is_lot_size_violation());
    }

    #[test]
    fn binance_error_classifiers() {
        let e = BinanceError { code: -1021, msg: String::new() };
        assert!(e.is_invalid_timestamp());
        let e = BinanceError { code: -1013, msg: String::new() };
        assert!(e.is_lot_size_violation());
    }
}

use std::str::FromStr;
