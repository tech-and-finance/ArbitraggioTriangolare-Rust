//! Fixed-point decimal arithmetic at 8-decimal precision (Binance standard).
//!
//! `Fixed8(i64)` represents a decimal number as `value × 10^-8`. Operations
//! use i128 intermediates to avoid overflow on multiplication.
//!
//! ## Why not `rust_decimal`?
//!
//! `rust_decimal` is 96-bit and ~20-50x slower per operation than i64.
//! Binance qty/price/stepSize precision is fixed at 8 decimals (e.g.
//! `stepSize = "0.00000001"`), so 10^8 scale is sufficient and exact.
//!
//! ## Why not `f64`?
//!
//! Float drift breaks LOT_SIZE truncation: a single 0.00000001 error and
//! Binance rejects the order with INSUFFICIENT_BALANCE / INVALID_QTY.
//!
//! ## Rounding mode
//!
//! All operations that introduce remainder (mul, div, truncate_to_step) use
//! **TRUNCATE toward zero** (Python `Decimal.ROUND_DOWN`). This matches the
//! Python reference `quantity // step` exactly.
//!
//! ## Range
//!
//! Max `Fixed8` value ≈ 9.22 × 10^10 (92 billion at 8 decimals). Sufficient
//! for any Binance price/qty.

use crate::error::{AppError, AppResult};
use std::fmt;
use std::ops::{Add, Div, Mul, Sub};

/// Decimal scale: 1.0 == `Fixed8(SCALE)`. Must match Binance qty/price precision.
pub const SCALE: i64 = 100_000_000; // 10^8

/// Number of decimals (`SCALE.log10()` as a const).
pub const DECIMALS: u32 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct Fixed8(pub i64);

impl Fixed8 {
    pub const ZERO: Fixed8 = Fixed8(0);
    pub const ONE: Fixed8 = Fixed8(SCALE);
    pub const MAX: Fixed8 = Fixed8(i64::MAX);
    pub const MIN: Fixed8 = Fixed8(i64::MIN);

    /// Construct from raw scaled integer (e.g. `from_raw(150)` = 0.00000150).
    #[inline]
    pub const fn from_raw(scaled: i64) -> Self {
        Fixed8(scaled)
    }

    /// Construct from a whole-integer value (e.g. `from_int(22)` = 22.00000000).
    /// Returns Err if overflow.
    #[inline]
    pub fn from_int(n: i64) -> AppResult<Self> {
        n.checked_mul(SCALE).map(Fixed8).ok_or(AppError::Overflow)
    }

    /// Get the underlying scaled i64.
    #[inline]
    pub const fn raw(self) -> i64 {
        self.0
    }

    /// True if value is zero.
    #[inline]
    pub const fn is_zero(self) -> bool {
        self.0 == 0
    }

    /// True if value is strictly positive.
    #[inline]
    pub const fn is_positive(self) -> bool {
        self.0 > 0
    }

    /// True if value is strictly negative.
    #[inline]
    pub const fn is_negative(self) -> bool {
        self.0 < 0
    }

    /// Checked addition. Returns None on overflow.
    #[inline]
    pub fn checked_add(self, rhs: Self) -> Option<Self> {
        self.0.checked_add(rhs.0).map(Fixed8)
    }

    /// Checked subtraction. Returns None on overflow.
    #[inline]
    pub fn checked_sub(self, rhs: Self) -> Option<Self> {
        self.0.checked_sub(rhs.0).map(Fixed8)
    }

    /// Checked multiplication with TRUNCATE rounding.
    /// Uses i128 intermediate to avoid overflow on a*b before scale division.
    #[inline]
    pub fn checked_mul(self, rhs: Self) -> Option<Self> {
        let prod = (self.0 as i128).checked_mul(rhs.0 as i128)?;
        let scaled = prod / (SCALE as i128); // TRUNCATE toward zero
        if scaled > i64::MAX as i128 || scaled < i64::MIN as i128 {
            return None;
        }
        Some(Fixed8(scaled as i64))
    }

    /// Checked division with TRUNCATE rounding.
    /// `a / b` = `(a * SCALE / b)` to preserve scale.
    #[inline]
    pub fn checked_div(self, rhs: Self) -> Option<Self> {
        if rhs.0 == 0 {
            return None;
        }
        let num = (self.0 as i128).checked_mul(SCALE as i128)?;
        let scaled = num / (rhs.0 as i128); // TRUNCATE toward zero
        if scaled > i64::MAX as i128 || scaled < i64::MIN as i128 {
            return None;
        }
        Some(Fixed8(scaled as i64))
    }

    /// Truncate to a multiple of `step` (Binance LOT_SIZE compliance).
    /// Equivalent to Python `(self // step) * step`.
    /// Returns Err if `step <= 0`.
    pub fn truncate_to_step(self, step: Fixed8) -> AppResult<Fixed8> {
        if step.0 <= 0 {
            return Err(AppError::Parse("step must be positive".into()));
        }
        // floor division toward zero — matches Python `//` for non-negative
        // operands. For negative self we follow truncate-toward-zero (Python's
        // `//` truncates toward -inf, but Binance qty is always non-negative
        // so this distinction is academic for this use case).
        let truncated = (self.0 / step.0) * step.0;
        Ok(Fixed8(truncated))
    }
}

// --- Arithmetic ops ---
//
// CRITICAL: in release with `overflow-checks = false` raw `+`/`-` would
// silently wrap on i64 overflow. For finance this is unacceptable
// (10 BTC vs 0.001 BTC = bankroll-killing race condition). All op traits
// route through `checked_*` and expect-on-overflow.
//
// Hot path code MUST use `checked_*` directly to handle overflow without
// panic — the panic in op traits is a last-resort safety net for code
// paths where overflow is impossible by design.
impl Add for Fixed8 {
    type Output = Fixed8;
    #[inline]
    fn add(self, rhs: Fixed8) -> Fixed8 {
        self.checked_add(rhs).expect("Fixed8 add overflow")
    }
}

impl Sub for Fixed8 {
    type Output = Fixed8;
    #[inline]
    fn sub(self, rhs: Fixed8) -> Fixed8 {
        self.checked_sub(rhs).expect("Fixed8 sub overflow")
    }
}

impl Mul for Fixed8 {
    type Output = Fixed8;
    #[inline]
    fn mul(self, rhs: Fixed8) -> Fixed8 {
        self.checked_mul(rhs).expect("Fixed8 mul overflow")
    }
}

impl Div for Fixed8 {
    type Output = Fixed8;
    #[inline]
    fn div(self, rhs: Fixed8) -> Fixed8 {
        self.checked_div(rhs).expect("Fixed8 div by zero or overflow")
    }
}

// --- Parsing & formatting (must round-trip exact) ---

impl std::str::FromStr for Fixed8 {
    type Err = AppError;

    /// Parse a decimal string to `Fixed8`. Accepts:
    ///   "22"          -> 22.00000000
    ///   "0.00012345"  -> 0.00012345
    ///   "-3.14"       -> -3.14000000
    ///   "0.000000001" -> 0.00000000 + WARN log (truncate to 8 decimals)
    ///
    /// Decimals beyond the 8th are TRUNCATED (toward zero) with a `tracing::warn`
    /// log on the FIRST occurrence per process. Binance API responses are
    /// guaranteed ≤8 decimals, but if Binance ever changes the format, the bot
    /// degrades gracefully instead of crashing mid-trade.
    fn from_str(s: &str) -> AppResult<Self> {
        let s = s.trim();
        if s.is_empty() {
            return Err(AppError::Parse("empty string".into()));
        }

        let (negative, body) = match s.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, s.strip_prefix('+').unwrap_or(s)),
        };

        let (int_part, frac_part) = match body.split_once('.') {
            Some((i, f)) => (i, f),
            None => (body, ""),
        };

        if int_part.is_empty() && frac_part.is_empty() {
            return Err(AppError::Parse(format!("invalid number: {}", s)));
        }
        if !int_part.chars().all(|c| c.is_ascii_digit()) || !frac_part.chars().all(|c| c.is_ascii_digit()) {
            return Err(AppError::Parse(format!("non-digit in: {}", s)));
        }

        // Truncate beyond DECIMALS with a warn on first occurrence.
        let frac_truncated: &str = if frac_part.len() > DECIMALS as usize {
            log_truncate_once(s);
            &frac_part[..DECIMALS as usize]
        } else {
            frac_part
        };

        let int_val: i64 = if int_part.is_empty() {
            0
        } else {
            int_part
                .parse::<i64>()
                .map_err(|_| AppError::Parse(format!("integer part overflow: {}", s)))?
        };

        // Pad frac to DECIMALS digits, then parse.
        let mut padded = String::with_capacity(DECIMALS as usize);
        padded.push_str(frac_truncated);
        for _ in frac_truncated.len()..(DECIMALS as usize) {
            padded.push('0');
        }
        let frac_val: i64 = if padded.is_empty() {
            0
        } else {
            padded
                .parse::<i64>()
                .map_err(|_| AppError::Parse(format!("frac part: {}", s)))?
        };

        let raw = int_val
            .checked_mul(SCALE)
            .and_then(|v| v.checked_add(frac_val))
            .ok_or_else(|| AppError::Parse(format!("overflow: {}", s)))?;

        Ok(Fixed8(if negative { -raw } else { raw }))
    }
}

/// Emit a warn log on first encounter of >8-decimal input. Subsequent occurrences
/// are silent (counter increments only) to avoid log flood if Binance changes
/// its serialization format.
fn log_truncate_once(s: &str) {
    use std::sync::atomic::{AtomicBool, Ordering};
    static FIRED: AtomicBool = AtomicBool::new(false);
    if !FIRED.swap(true, Ordering::Relaxed) {
        tracing::warn!(
            input = s,
            "Fixed8::from_str: input has >8 decimals, truncating. \
             Future occurrences silenced. Investigate if Binance changed \
             serialization format."
        );
    }
}

impl fmt::Display for Fixed8 {
    /// Always emit DECIMALS digits after the decimal point. No trailing-zero trim
    /// (so output is always 8 decimals, matching Binance API responses).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let v = self.0;
        let abs = v.unsigned_abs();
        let int_part = abs / (SCALE as u64);
        let frac_part = abs % (SCALE as u64);
        if v < 0 {
            write!(f, "-{}.{:0width$}", int_part, frac_part, width = DECIMALS as usize)
        } else {
            write!(f, "{}.{:0width$}", int_part, frac_part, width = DECIMALS as usize)
        }
    }
}

impl Fixed8 {
    /// Format as decimal string with trailing zeros stripped — matches Python
    /// `Decimal('0.5')` → "0.5", `Decimal('22')` → "22". Useful for
    /// snapshot-test parity vs Python reference output.
    ///
    /// Note: a value with NO fractional part (e.g. `Fixed8(22 * SCALE)`)
    /// becomes "22" (no trailing dot), matching Python `Decimal` str format.
    pub fn to_string_trimmed(&self) -> String {
        let full = self.to_string(); // always has ".XXXXXXXX"
        let trimmed = full.trim_end_matches('0');
        let trimmed = trimmed.trim_end_matches('.');
        trimmed.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn parses_integer() {
        assert_eq!(Fixed8::from_str("22").unwrap(), Fixed8(22 * SCALE));
        assert_eq!(Fixed8::from_str("0").unwrap(), Fixed8::ZERO);
        assert_eq!(Fixed8::from_str("-3").unwrap(), Fixed8(-3 * SCALE));
    }

    #[test]
    fn parses_decimal() {
        assert_eq!(Fixed8::from_str("0.00012345").unwrap(), Fixed8(12345));
        assert_eq!(Fixed8::from_str("0.001772").unwrap(), Fixed8(177200));
        assert_eq!(Fixed8::from_str("100500.00").unwrap(), Fixed8(10_050_000_000_000));
    }

    #[test]
    fn parses_negative() {
        assert_eq!(Fixed8::from_str("-0.5").unwrap(), Fixed8(-50_000_000));
        assert_eq!(Fixed8::from_str("-0.00000001").unwrap(), Fixed8(-1));
    }

    #[test]
    fn truncates_too_many_decimals_silently() {
        // 9th decimal silently dropped (warn on first occurrence)
        assert_eq!(Fixed8::from_str("0.000000019").unwrap(), Fixed8(1)); // 0.00000001
        assert_eq!(Fixed8::from_str("1.123456789").unwrap(), Fixed8(112_345_678));
        assert_eq!(Fixed8::from_str("0.000000001").unwrap(), Fixed8(0));
    }

    #[test]
    fn rejects_garbage() {
        assert!(Fixed8::from_str("").is_err());
        assert!(Fixed8::from_str("abc").is_err());
        assert!(Fixed8::from_str("1.2.3").is_err());
        assert!(Fixed8::from_str("--5").is_err());
    }

    #[test]
    fn display_round_trips() {
        let cases = ["0.00012345", "22.00000000", "-3.14000000", "0.00000001"];
        for s in cases {
            let f = Fixed8::from_str(s).unwrap();
            assert_eq!(f.to_string(), s, "round-trip failed for {}", s);
        }
    }

    #[test]
    fn add_sub_basic() {
        let a = Fixed8::from_str("1.5").unwrap();
        let b = Fixed8::from_str("0.5").unwrap();
        assert_eq!((a + b).to_string(), "2.00000000");
        assert_eq!((a - b).to_string(), "1.00000000");
    }

    #[test]
    fn mul_truncates_toward_zero() {
        // 0.001772 * 22 = 0.038984 (exact, no truncation needed at 8 decimals)
        let r = Fixed8::from_str("0.001772").unwrap();
        let b = Fixed8::from_str("22").unwrap();
        assert_eq!((r * b).to_string(), "0.03898400");
    }

    #[test]
    fn mul_with_truncation() {
        // 0.00000001 * 0.00000001 = 0.0000000000000001 → truncate to 0.00000000
        let tiny = Fixed8::from_raw(1); // 0.00000001
        assert_eq!((tiny * tiny).to_string(), "0.00000000");
    }

    #[test]
    fn div_basic() {
        let a = Fixed8::from_str("1").unwrap();
        let b = Fixed8::from_str("3").unwrap();
        // 1/3 = 0.33333333... truncate to 0.33333333
        assert_eq!((a / b).to_string(), "0.33333333");
    }

    #[test]
    fn div_by_zero_panics_via_op() {
        let a = Fixed8::from_str("1").unwrap();
        assert!(a.checked_div(Fixed8::ZERO).is_none());
    }

    #[test]
    fn truncate_to_step_basic() {
        // 1.23456789, step 0.001 → 1.23400000
        let v = Fixed8::from_str("1.23456789").unwrap();
        let step = Fixed8::from_str("0.001").unwrap();
        assert_eq!(v.truncate_to_step(step).unwrap().to_string(), "1.23400000");
    }

    #[test]
    fn truncate_to_step_already_aligned() {
        let v = Fixed8::from_str("100").unwrap();
        let step = Fixed8::from_str("1").unwrap();
        assert_eq!(v.truncate_to_step(step).unwrap(), v);
    }

    #[test]
    fn truncate_to_step_zero_step_errors() {
        let v = Fixed8::from_str("1").unwrap();
        assert!(v.truncate_to_step(Fixed8::ZERO).is_err());
    }

    #[test]
    fn known_python_decimal_cases() {
        // 22 * (1 + 0.001772) = 22.038984 (gain on $22 with 0.1772% net profit)
        let budget = Fixed8::from_str("22").unwrap();
        let profit_ratio = Fixed8::from_str("0.001772").unwrap();
        let one = Fixed8::ONE;
        let final_amount = budget * (one + profit_ratio);
        assert_eq!(final_amount.to_string(), "22.03898400");
    }

    #[test]
    fn checked_ops_no_overflow_panic() {
        // i64::MAX raw = 92,233,720,368.54775807 ~ 92 billion at 8 decimals
        let big = Fixed8::MAX;
        let two = Fixed8::from_str("2").unwrap();
        assert!(big.checked_mul(two).is_none());
        assert!(big.checked_add(big).is_none());
    }

    #[test]
    fn idr_scale_round_trip_no_overflow() {
        // Validates Fixed8 handles large-quote-price pairs like SOLIDR
        // (price ~1.6M IDR/SOL). Confirms NO Fixed8 overflow bug in the
        // SOL->IDR->USDT round-trip — disproves the 2026-05-13 false hypothesis.
        let qty_sol = Fixed8::from_str("0.24149924").unwrap(); // ~0.24 SOL after fee
        let price_idr = Fixed8::from_str("1594320").unwrap(); // SOLIDR bid
        let out_idr = qty_sol.checked_mul(price_idr).expect("must not overflow");
        // 0.24149924 * 1594320 = 385027.069... → Fixed8 truncates to 385027.06831680
        let expected = Fixed8::from_raw(38502706831680); // exact i128 truncation result
        assert_eq!(out_idr, expected,
            "SOLIDR product mismatch: got {} raw {}", out_idr, out_idr.raw());

        // Divide back to USDT via USDTIDR
        let price_usdt_idr = Fixed8::from_str("17504").unwrap();
        let back_usdt = out_idr.checked_div(price_usdt_idr).expect("must not overflow");
        // 385027.069 / 17504 = 21.997. Allow ±0.01 tolerance for Fixed8 truncation chain.
        let exp_low = Fixed8::from_str("21.99").unwrap();
        let exp_high = Fixed8::from_str("22.01").unwrap();
        assert!(back_usdt >= exp_low && back_usdt <= exp_high,
            "USDT round-back produced {} raw {}, expected 21.99-22.01", back_usdt, back_usdt.raw());
    }

    #[test]
    fn fixed8_max_safe_idr_value_at_92b_boundary() {
        // Documents the design limit: Fixed8 max ≈ 92.2 billion in human units.
        // For IDR-quoted pairs this means MAX representable IDR notional ≈ 92.2 GIDR,
        // i.e. ~$5.27M USD-equivalent at 17504 IDR/USDT. Sufficient for retail.
        let qty = Fixed8::from_str("1000").unwrap(); // 1000 units (e.g. 1000 SOL)
        let price = Fixed8::from_str("1600000").unwrap(); // 1.6M IDR/unit
        // Product: 1000 * 1.6M = 1.6e9 IDR. Raw: 1.6e9 * 1e8 = 1.6e17 (within i64).
        let r = qty.checked_mul(price).expect("1k * 1.6M IDR must fit in Fixed8");
        assert_eq!(r, Fixed8::from_str("1600000000").unwrap());

        // Edge: 100k * 1M IDR/unit = 1e11 IDR. Raw 1e19 > i64::MAX (9.22e18) → returns None.
        let big_qty = Fixed8::from_str("100000").unwrap();
        let big_price = Fixed8::from_str("1000000").unwrap();
        assert!(big_qty.checked_mul(big_price).is_none(),
            "1e5 * 1e6 IDR should overflow Fixed8 representation (1e11 IDR > 92.2 GIDR max)");
    }

    #[test]
    fn to_string_trimmed_strips_zeros() {
        assert_eq!(Fixed8::from_str("0.5").unwrap().to_string_trimmed(), "0.5");
        assert_eq!(Fixed8::from_str("22").unwrap().to_string_trimmed(), "22");
        assert_eq!(Fixed8::from_str("0.001772").unwrap().to_string_trimmed(), "0.001772");
        assert_eq!(Fixed8::ZERO.to_string_trimmed(), "0");
        assert_eq!(Fixed8::from_str("-3.14").unwrap().to_string_trimmed(), "-3.14");
    }

    #[test]
    fn add_overflow_panics_via_op_trait() {
        // CRITICAL: Add op must panic on overflow, not wrap silently.
        // (Tested in debug; release-with-checks=false would also panic via expect().)
        let big = Fixed8::MAX;
        let r = std::panic::catch_unwind(|| {
            let _ = big + Fixed8::ONE;
        });
        assert!(r.is_err(), "Add overflow MUST panic, never wrap");
    }

    #[test]
    fn sub_underflow_panics_via_op_trait() {
        let neg_max = Fixed8::MIN;
        let r = std::panic::catch_unwind(|| {
            let _ = neg_max - Fixed8::ONE;
        });
        assert!(r.is_err(), "Sub underflow MUST panic, never wrap");
    }

    #[test]
    fn parses_explicit_plus_sign() {
        assert_eq!(Fixed8::from_str("+0.5").unwrap(), Fixed8(50_000_000));
        assert_eq!(Fixed8::from_str("+22").unwrap(), Fixed8(22 * SCALE));
    }

    #[test]
    fn truncate_negative_qty_toward_zero() {
        // -1.23456789, step 0.001 → -1.234 (toward zero)
        // Python `quantity // step` for negative would go toward -inf (-1.235),
        // but Binance qty is always >= 0, so this distinction doesn't bite us
        // in the simulate_trade path. Documented for future awareness.
        let v = Fixed8::from_str("-1.23456789").unwrap();
        let step = Fixed8::from_str("0.001").unwrap();
        assert_eq!(v.truncate_to_step(step).unwrap().to_string(), "-1.23400000");
    }
}
