//! Binance WebSocket connection layer.
//!
//! Opens a persistent TLS WebSocket to Binance combined-stream endpoint,
//! receives `@bookTicker` frames, parses them with `simd-json`, and pushes
//! `BookTickerUpdate`s to a crossbeam channel for the Producer thread.
//!
//! ## Reconnection
//!
//! On any I/O error or connection close: exponential backoff 5s → 60s,
//! reset to 5s on successful reconnect. Dropped frames during reconnect
//! gap should be followed by a REST `bookTicker` snapshot resync to avoid
//! stale orderbook state — implemented in Module 6 (Producer thread).
//!
//! ## Stream URL
//!
//! Combined stream format:
//! `wss://stream.binance.com:9443/stream?streams=btcusdt@bookTicker/ethusdt@bookTicker/...`
//!
//! Binance hard-caps combined streams at 1024 per connection. For our 1300
//! symbols universe, we open 2 connections (managed by Producer thread).

use crate::bookticker::{
    parse_bookticker_frame, parse_bookticker_frame_with_symbol, BookTickerUpdate,
    FrameMessage, FrameParseOutcome,
};
use crate::error::{AppError, AppResult};
use crossbeam_channel::Sender;
use fastwebsockets::{Frame, OpCode, WebSocket};
use http_body_util::Empty;
use hyper::body::Bytes;
use hyper::header::{CONNECTION, UPGRADE};
use hyper::Request;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_rustls::rustls::{self, pki_types::ServerName};
use tokio_rustls::TlsConnector;
use tracing::{debug, info, warn};

/// Idle timeout: if no frame arrives in this window, the connection is
/// considered "zombie" (TCP up, but Binance silently stopped pushing
/// — happens via NAT/middlebox dropping packets without RST).
/// Binance pushes bookTicker very frequently (~10 msg/sec aggregated),
/// so 15s of silence is well past natural quiet periods.
const READ_IDLE_TIMEOUT: Duration = Duration::from_secs(15);

/// Max parse-error log lines per connection. After this, errors are counted
/// silently (avoids log GB-flood on a Binance schema change).
const MAX_PARSE_ERROR_LOGS: u64 = 10;

/// Streams per combined-stream connection. The doc says 1024 but the URL
/// limit (~8KB Request-URI) caps it lower in practice. Each stream is
/// `<symbol>@bookTicker`; worst case (long-symbol shitcoins like
/// `1000000PEPEUSDT@bookTicker`) ≈ 26 chars. 250 × 26 + commas ≈ 6.7KB safe.
/// Empirically tested 2026-05-10: 400 streams produced 1 HTTP 414/min on
/// chunks with long-symbol shitcoins. 350 still risky for worst-case chunk
/// distribution. 250 = 6 WS connections for 1392 symbols (vs 4 at 350),
/// extra 2 sockets cost ~negligible RAM in Rust.
pub const MAX_STREAMS_PER_CONNECTION: usize = 250;

/// Variant that fires a `reconnect_signal` AFTER the first connection succeeds
/// each reconnect cycle (i.e. NOT on the initial boot connection — only on
/// re-establishment after disconnect). Producer uses this signal to trigger
/// REST resync, fixing the "phantom prices" CRITICAL bug.
pub async fn run_websocket_loop_with_reconnect_signal(
    host: &str,
    streams: Vec<String>,
    tx: Sender<FrameMessage>,
    reconnect_signal: Sender<()>,
) -> AppResult<()> {
    if streams.is_empty() {
        return Err(AppError::Config("no streams to subscribe".into()));
    }
    if streams.len() > MAX_STREAMS_PER_CONNECTION {
        return Err(AppError::Config(format!(
            "{} streams exceeds Binance per-connection cap ({}). Split into multiple connections.",
            streams.len(),
            MAX_STREAMS_PER_CONNECTION
        )));
    }

    let mut backoff_secs: u64 = 5;
    let backoff_max: u64 = 60;
    let mut connection_count: u32 = 0;

    loop {
        match connect_and_pump(host, &streams, &tx).await {
            Ok(()) => {
                info!("WebSocket loop exited cleanly (channel closed). Stopping.");
                return Ok(());
            }
            Err(e) => {
                connection_count += 1;
                let jitter_ms = pseudo_jitter_ms();
                warn!(
                    error = %e,
                    backoff_secs = backoff_secs,
                    jitter_ms = jitter_ms,
                    connection_count = connection_count,
                    "WebSocket connection failed; reconnecting after backoff+jitter"
                );
                tokio::time::sleep(
                    Duration::from_secs(backoff_secs) + Duration::from_millis(jitter_ms),
                )
                .await;
                // Fire reconnect signal AFTER sleep so Producer triggers REST
                // resync at the moment we're about to re-establish (best
                // moment to refresh stale prices).
                let _ = reconnect_signal.try_send(());
                backoff_secs = (backoff_secs * 2).min(backoff_max);
            }
        }
    }
}

/// Open a single WS connection subscribing to the given `streams` (each
/// formatted as `<lowercase_symbol>@bookTicker`). Receives frames, parses,
/// and forwards `BookTickerUpdate` over `tx`.
///
/// Loops with exponential backoff on disconnect. Never returns under normal
/// operation — caller spawns this on its own task and shuts down by dropping
/// the receiver end of `tx` (send fails → function exits gracefully).
pub async fn run_websocket_loop(
    host: &str,
    streams: Vec<String>,
    tx: Sender<FrameMessage>,
) -> AppResult<()> {
    if streams.is_empty() {
        return Err(AppError::Config("no streams to subscribe".into()));
    }
    if streams.len() > MAX_STREAMS_PER_CONNECTION {
        return Err(AppError::Config(format!(
            "{} streams exceeds Binance per-connection cap ({}). Split into multiple connections.",
            streams.len(),
            MAX_STREAMS_PER_CONNECTION
        )));
    }

    let mut backoff_secs: u64 = 5;
    let backoff_max: u64 = 60;

    loop {
        match connect_and_pump(host, &streams, &tx).await {
            Ok(()) => {
                info!("WebSocket loop exited cleanly (channel closed). Stopping.");
                return Ok(());
            }
            Err(e) => {
                // Add jitter (0-1000ms) to avoid thundering-herd reconnect when
                // many bot instances disconnect simultaneously (post-Binance
                // maintenance, etc.) — would otherwise risk IP rate-limit ban.
                let jitter_ms = pseudo_jitter_ms();
                warn!(
                    error = %e,
                    backoff_secs = backoff_secs,
                    jitter_ms = jitter_ms,
                    "WebSocket connection failed; reconnecting after backoff+jitter"
                );
                tokio::time::sleep(
                    Duration::from_secs(backoff_secs) + Duration::from_millis(jitter_ms),
                )
                .await;
                backoff_secs = (backoff_secs * 2).min(backoff_max);
            }
        }
    }
}

/// Cheap jitter source: nano-time low bits modulo 1000. Don't need crypto-grade
/// randomness — just enough to desync co-located bot instances reconnecting
/// at the same wall-clock instant.
fn pseudo_jitter_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| (d.subsec_nanos() as u64) % 1000)
        .unwrap_or(0)
}

/// Single connection lifecycle: TLS handshake, WS upgrade, frame pump.
/// Returns `Ok(())` only when the channel is closed (Sender::send fails);
/// any other terminal condition is an `Err`.
async fn connect_and_pump(
    host: &str,
    streams: &[String],
    tx: &Sender<FrameMessage>,
) -> AppResult<()> {
    let url_path = format!("/stream?streams={}", streams.join("/"));
    debug!(host = host, n_streams = streams.len(), "Connecting WS");

    // 1. TCP connect. Binance combined-stream uses port 9443, NOT standard 443.
    let addr = format!("{}:9443", host);
    let tcp = TcpStream::connect(&addr)
        .await
        .map_err(|e| AppError::WebSocket(format!("tcp connect {}: {}", addr, e)))?;
    tcp.set_nodelay(true)
        .map_err(|e| AppError::WebSocket(format!("set_nodelay: {}", e)))?;

    // 2. TLS handshake via rustls (webpki-roots trust store).
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let tls_config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(tls_config));
    let server_name = ServerName::try_from(host.to_string())
        .map_err(|e| AppError::WebSocket(format!("invalid SNI {}: {}", host, e)))?;
    let tls_stream = connector
        .connect(server_name, tcp)
        .await
        .map_err(|e| AppError::WebSocket(format!("tls handshake: {}", e)))?;

    // 3. HTTP/1.1 upgrade to WebSocket.
    let req = Request::builder()
        .method("GET")
        .uri(&url_path)
        .header("Host", host)
        .header(UPGRADE, "websocket")
        .header(CONNECTION, "upgrade")
        .header(
            "Sec-WebSocket-Key",
            fastwebsockets::handshake::generate_key(),
        )
        .header("Sec-WebSocket-Version", "13")
        .body(Empty::<Bytes>::new())
        .map_err(|e| AppError::WebSocket(format!("build req: {}", e)))?;

    let (ws, _) = fastwebsockets::handshake::client(&TokioExecutor, req, tls_stream)
        .await
        .map_err(|e| AppError::WebSocket(format!("ws handshake: {}", e)))?;

    info!(host = host, n_streams = streams.len(), "WS connected");
    pump_frames(ws, tx).await
}

/// Read frames in a loop, parse, forward. Returns Ok(()) when sender is closed.
///
/// Includes:
/// - **Read idle timeout** (zombie-connection guard): if no frame arrives in
///   `READ_IDLE_TIMEOUT`, return Err so the outer loop reconnects. Without
///   this, a hung TCP connection (NAT drop, middlebox silent-drop) would keep
///   the bot "alive" forever without receiving market data.
/// - **Parse error rate-limit**: log first N parse failures only, count the
///   rest silently (defensive against Binance schema change → log flood).
///
/// TODO(Modulo 13): assemble fragmented frames (`!frame.fin` + Continuation
/// opcode). bookTicker payloads are tiny (<300 bytes) so fragmentation is
/// extremely rare in practice, but defensive code path needed for prod-grade.
async fn pump_frames<S>(
    mut ws: WebSocket<S>,
    tx: &Sender<FrameMessage>,
) -> AppResult<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let parse_error_count = AtomicU64::new(0);

    loop {
        // Wrap read in idle timeout. On expiry, drop connection so outer loop
        // reconnects.
        let frame = match tokio::time::timeout(READ_IDLE_TIMEOUT, ws.read_frame()).await {
            Ok(Ok(f)) => f,
            Ok(Err(e)) => {
                return Err(AppError::WebSocket(format!("read_frame: {}", e)));
            }
            Err(_) => {
                return Err(AppError::WebSocket(format!(
                    "read idle timeout ({}s) — connection appears zombie",
                    READ_IDLE_TIMEOUT.as_secs()
                )));
            }
        };

        match frame.opcode {
            OpCode::Text | OpCode::Binary => {
                // TODO(Modulo 13): replace per-frame Vec alloc with a thread-local
                // reusable buffer to reduce heap pressure (Gemini Modulo 5
                // review: "24h memory fragmentation killer").
                let mut payload = frame.payload.to_vec();
                match parse_bookticker_frame_with_symbol(&mut payload) {
                    FrameParseOutcome::Ok(upd) => {
                        if tx.send(FrameMessage::Update(upd)).is_err() {
                            // Receiver dropped — clean shutdown.
                            return Ok(());
                        }
                    }
                    FrameParseOutcome::SymbolInvalid { symbol, error } => {
                        let n = parse_error_count.fetch_add(1, Ordering::Relaxed);
                        if n < MAX_PARSE_ERROR_LOGS {
                            warn!(
                                symbol = %symbol,
                                error = %error,
                                count = n + 1,
                                "symbol parse failed — marking invalid"
                            );
                        }
                        if tx.send(FrameMessage::Invalid(symbol)).is_err() {
                            return Ok(());
                        }
                    }
                    FrameParseOutcome::Malformed { error } => {
                        let n = parse_error_count.fetch_add(1, Ordering::Relaxed);
                        if n < MAX_PARSE_ERROR_LOGS {
                            warn!(error = %error, count = n + 1, "frame malformed (skipping)");
                        } else if n == MAX_PARSE_ERROR_LOGS {
                            warn!(
                                "parse error log limit reached ({}); subsequent failures \
                                 silenced (counter: parse_error_count)",
                                MAX_PARSE_ERROR_LOGS
                            );
                        }
                    }
                }
            }
            OpCode::Close => {
                info!("Server sent Close frame");
                return Err(AppError::WebSocket("server closed".into()));
            }
            OpCode::Ping => {
                ws.write_frame(Frame::pong(frame.payload))
                    .await
                    .map_err(|e| AppError::WebSocket(format!("write pong: {}", e)))?;
            }
            OpCode::Pong | OpCode::Continuation => {
                // ignore
            }
        }
    }
}

/// Spawn helper for fastwebsockets::handshake::client (it requires an Executor
/// for the upgrade phase). We delegate to tokio.
struct TokioExecutor;

impl<Fut> hyper::rt::Executor<Fut> for TokioExecutor
where
    Fut: std::future::Future + Send + 'static,
    Fut::Output: Send + 'static,
{
    fn execute(&self, fut: Fut) {
        tokio::task::spawn(fut);
    }
}

/// Build the @bookTicker stream identifier for a Binance symbol (lowercase + suffix).
pub fn make_stream_id(symbol: &str) -> String {
    format!("{}@bookTicker", symbol.to_lowercase())
}

/// Helper: split a list of symbols into chunks of `MAX_STREAMS_PER_CONNECTION`.
/// Producer thread spawns one connection per chunk.
pub fn chunk_streams(symbols: &[String]) -> Vec<Vec<String>> {
    symbols
        .chunks(MAX_STREAMS_PER_CONNECTION)
        .map(|c| c.iter().map(|s| make_stream_id(s)).collect())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn make_stream_id_lowercases() {
        assert_eq!(make_stream_id("BTCUSDT"), "btcusdt@bookTicker");
        assert_eq!(make_stream_id("ETHBTC"), "ethbtc@bookTicker");
    }

    #[test]
    fn chunk_streams_respects_cap() {
        let symbols: Vec<String> = (0..2050).map(|i| format!("SYM{}USDT", i)).collect();
        let chunks = chunk_streams(&symbols);
        assert_eq!(chunks.len(), 3); // 1024 + 1024 + 2
        assert_eq!(chunks[0].len(), 1024);
        assert_eq!(chunks[1].len(), 1024);
        assert_eq!(chunks[2].len(), 2);
        assert_eq!(chunks[0][0], "sym0usdt@bookTicker");
    }

    #[test]
    fn chunk_streams_under_cap_single_chunk() {
        let symbols: Vec<String> = (0..100).map(|i| format!("S{}", i)).collect();
        let chunks = chunk_streams(&symbols);
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].len(), 100);
    }
}
