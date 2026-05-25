//! Telegram bot notifier — non-blocking opportunity + trade announcements.
//!
//! ## Non-blocking design
//!
//! `send_message()` returns immediately; the actual HTTP POST is fired-and-forgotten
//! on a tokio task. Hot-path code (Consumer / TradeExecutor) MUST NEVER block on
//! a Telegram round-trip — at 4-5s of network latency to telegram.org, that
//! would stall the whole bot.
//!
//! ## Rate limiting
//!
//! Telegram bot API rate-limits aggressively: ~30 msg/sec global, ~1 msg/sec
//! per chat. Bot bans for 1 hour if you spam. We enforce a soft local limit
//! of 1 message every `min_interval_ms` (default 2000ms = 2s); excess
//! messages are dropped (counter `dropped_rate_limited` exposed for monitoring).
//!
//! ## Auth
//!
//! Token = `https://api.telegram.org/bot<TOKEN>/sendMessage`. Token + chat_id
//! come from env vars (Secrets struct in config.rs).

use crate::error::AppResult;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{debug, warn};

/// Default min interval between messages (ms). 2000ms = safely below the 1/sec
/// per-chat Telegram limit even with clock jitter.
pub const DEFAULT_MIN_INTERVAL_MS: u64 = 2000;

#[derive(Debug, Clone)]
pub struct TelegramNotifier {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    http: reqwest::Client,
    bot_token: String,
    chat_id: String,
    min_interval_ms: u64,
    /// Last successful send timestamp (Unix ms). Atomic so multiple async
    /// callers can rate-limit without a Mutex.
    last_sent_ms: AtomicI64,
    /// Cumulative count of messages dropped by local rate limit.
    dropped_rate_limited: AtomicU64,
    /// Cumulative count of HTTP errors (non-200 from Telegram API).
    send_errors: AtomicU64,
    /// Disabled flag — when true, every send_message() short-circuits to a no-op.
    enabled: bool,
}

impl TelegramNotifier {
    /// Build a notifier. If either `bot_token` or `chat_id` is empty, the
    /// notifier is constructed in DISABLED mode (sends become no-ops, no
    /// HTTP traffic). This lets the rest of the bot run without Telegram
    /// configured (e.g. dry-run, smoke tests).
    pub fn new(bot_token: String, chat_id: String, min_interval_ms: u64) -> AppResult<Self> {
        let enabled = !bot_token.is_empty() && !chat_id.is_empty();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(crate::error::AppError::Http)?;
        Ok(Self {
            inner: Arc::new(Inner {
                http,
                bot_token,
                chat_id,
                min_interval_ms,
                last_sent_ms: AtomicI64::new(0),
                dropped_rate_limited: AtomicU64::new(0),
                send_errors: AtomicU64::new(0),
                enabled,
            }),
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.inner.enabled
    }

    pub fn dropped_count(&self) -> u64 {
        self.inner.dropped_rate_limited.load(Ordering::Relaxed)
    }

    pub fn error_count(&self) -> u64 {
        self.inner.send_errors.load(Ordering::Relaxed)
    }

    /// Fire-and-forget message send. Returns immediately; the HTTP POST runs
    /// on a spawned tokio task. Caller is the one who must be inside a tokio
    /// runtime (Consumer is sync-only, but TradeExecutor is async — Telegram
    /// notifications go through the executor side).
    ///
    /// Honors local rate limit: if too soon since last send, increments
    /// `dropped_rate_limited` and returns without sending.
    pub fn send_message(&self, text: String) {
        if !self.inner.enabled {
            return;
        }

        let now = current_unix_ms();
        let last = self.inner.last_sent_ms.load(Ordering::Relaxed);
        if now < last + (self.inner.min_interval_ms as i64) {
            self.inner.dropped_rate_limited.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if self
            .inner
            .last_sent_ms
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            self.inner.dropped_rate_limited.fetch_add(1, Ordering::Relaxed);
            return;
        }

        // Hardening Gemini Mod 11 re-review post-fix:
        // 1. Escape Markdown special chars so `_*[` in numeric fields don't
        //    break Telegram parser → 400 Bad Request → silent message loss.
        // 2. Truncate to 4000 chars (Telegram hard limit 4096; 96 byte margin
        //    for emoji multibyte + ellipsis).
        let safe_text = sanitize_for_telegram(text);

        let inner = Arc::clone(&self.inner);
        tokio::spawn(async move {
            if let Err(e) = post_telegram(&inner, &safe_text).await {
                inner.send_errors.fetch_add(1, Ordering::Relaxed);
                warn!(error = %e, "Telegram send failed");
            } else {
                debug!(len = safe_text.len(), "Telegram message sent");
            }
        });
    }
}

/// Escape Telegram MarkdownV1 special chars + truncate to 4000 chars.
/// Markdown chars that can break parsing if unmatched: `_`, `*`, `` ` ``, `[`.
/// We backslash-escape them. Resulting text renders as plain-text-ish but
/// guaranteed to parse without 400 errors.
fn sanitize_for_telegram(text: String) -> String {
    const MAX_LEN: usize = 4000;
    let mut out = String::with_capacity(text.len() + 16);
    for c in text.chars() {
        match c {
            '_' | '*' | '`' | '[' => {
                out.push('\\');
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    if out.len() > MAX_LEN {
        // Char-boundary safe truncation: find the last char boundary <= MAX_LEN-3.
        let mut cut = MAX_LEN.saturating_sub(3);
        while !out.is_char_boundary(cut) && cut > 0 {
            cut -= 1;
        }
        out.truncate(cut);
        out.push_str("...");
    }
    out
}

async fn post_telegram(inner: &Inner, text: &str) -> Result<(), reqwest::Error> {
    let url = format!(
        "https://api.telegram.org/bot{}/sendMessage",
        inner.bot_token
    );
    let body = serde_json::json!({
        "chat_id": inner.chat_id,
        "text": text,
        "parse_mode": "Markdown",
        "disable_web_page_preview": true,
    });
    let resp = inner.http.post(&url).json(&body).send().await?;
    resp.error_for_status()?;
    Ok(())
}

fn current_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_when_token_empty() {
        let n = TelegramNotifier::new("".into(), "chat".into(), 2000).unwrap();
        assert!(!n.is_enabled());
        // No-op: shouldn't increment anything.
        n.send_message("hello".into());
        assert_eq!(n.dropped_count(), 0);
    }

    #[test]
    fn disabled_when_chat_empty() {
        let n = TelegramNotifier::new("token".into(), "".into(), 2000).unwrap();
        assert!(!n.is_enabled());
    }

    #[test]
    fn enabled_when_both_configured() {
        let n = TelegramNotifier::new("token".into(), "chat".into(), 2000).unwrap();
        assert!(n.is_enabled());
    }

    /// Rate-limit logic without actually sending HTTP. We verify that 2 calls
    /// in quick succession increment the dropped counter (the second is gated).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rate_limit_drops_second_send() {
        // We use a fake URL that won't resolve so the spawn doesn't actually post,
        // but the rate-limit logic runs synchronously before the spawn.
        let n = TelegramNotifier::new("fake-token".into(), "fake-chat".into(), 2000).unwrap();
        assert!(n.is_enabled());

        n.send_message("first".into());
        // Immediately after — should be rate-limited.
        n.send_message("second-too-soon".into());

        // First spawned task may still be in flight, but the local rate-limit
        // CAS happens synchronously inside send_message.
        assert_eq!(
            n.dropped_count(),
            1,
            "second send must have been rate-limited"
        );
    }
}
