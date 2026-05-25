//! Standalone debug runner for the WebSocket connection layer.
//! Run with: cargo run --example ws_debug --release
//!
//! Prints every step (TCP connect, TLS handshake, WS upgrade, frame parse)
//! to stdout so we can diagnose where the connection silently fails.

use std::sync::Arc;
use std::time::Duration;

use http_body_util::Empty;
use hyper::body::Bytes;
use hyper::header::{CONNECTION, UPGRADE};
use hyper::Request;
use tokio::net::TcpStream;
use tokio_rustls::rustls::{self, pki_types::ServerName};
use tokio_rustls::TlsConnector;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let host = "stream.binance.com";
    let port = 9443u16;
    let path = "/stream?streams=btcusdt@bookTicker/ethusdt@bookTicker";

    println!("[1] TCP connect to {}:{} ...", host, port);
    let tcp = TcpStream::connect((host, port)).await?;
    tcp.set_nodelay(true)?;
    println!("    OK, local={:?} peer={:?}", tcp.local_addr()?, tcp.peer_addr()?);

    println!("[2] TLS handshake ...");
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let tls_config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(tls_config));
    let server_name = ServerName::try_from(host.to_string())?;
    let tls_stream = match tokio::time::timeout(
        Duration::from_secs(10),
        connector.connect(server_name, tcp),
    )
    .await
    {
        Ok(Ok(s)) => {
            println!("    OK");
            s
        }
        Ok(Err(e)) => {
            println!("    TLS error: {}", e);
            return Err(e.into());
        }
        Err(_) => {
            println!("    TLS handshake TIMED OUT after 10s");
            return Err("tls timeout".into());
        }
    };

    println!("[3] HTTP/1.1 WebSocket upgrade ...");
    let req = Request::builder()
        .method("GET")
        .uri(path)
        .header("Host", host)
        .header(UPGRADE, "websocket")
        .header(CONNECTION, "upgrade")
        .header(
            "Sec-WebSocket-Key",
            fastwebsockets::handshake::generate_key(),
        )
        .header("Sec-WebSocket-Version", "13")
        .body(Empty::<Bytes>::new())?;
    println!("    Request: {:?}", req);

    let (mut ws, response) = match tokio::time::timeout(
        Duration::from_secs(10),
        fastwebsockets::handshake::client(&TokioExecutor, req, tls_stream),
    )
    .await
    {
        Ok(Ok(x)) => x,
        Ok(Err(e)) => {
            println!("    WS handshake error: {:?}", e);
            return Err(e.into());
        }
        Err(_) => {
            println!("    WS handshake TIMED OUT");
            return Err("ws handshake timeout".into());
        }
    };
    println!("    OK, server response status={}", response.status());

    println!("[4] Reading frames ...");
    for i in 0..5 {
        let frame = match tokio::time::timeout(Duration::from_secs(15), ws.read_frame()).await {
            Ok(Ok(f)) => f,
            Ok(Err(e)) => {
                println!("    [{}] read_frame error: {}", i, e);
                return Err(e.into());
            }
            Err(_) => {
                println!("    [{}] read TIMED OUT (15s, no frame)", i);
                return Err("read timeout".into());
            }
        };
        let payload_str = String::from_utf8_lossy(&frame.payload);
        let preview = if payload_str.len() > 200 {
            format!("{}...", &payload_str[..200])
        } else {
            payload_str.to_string()
        };
        println!(
            "    [{}] opcode={:?} fin={} payload_len={} preview={}",
            i,
            frame.opcode,
            frame.fin,
            frame.payload.len(),
            preview
        );
    }

    println!("[5] Closing");
    Ok(())
}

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
