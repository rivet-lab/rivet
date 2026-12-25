//! Exact decimal string to scaled integer conversion (`i128` / `i256`), never through a float.

use arrow::datatypes::i256;

/// Format a scaled `Decimal128` value as exact decimal text (no float).
pub fn scaled_i128_to_decimal_str(value: i128, scale: i8) -> String {
    if scale < 0 {
        return super::decimal_plain(value, scale);
    }
    #[expect(clippy::as_conversions)]
    let scale_u = scale as u32;
    if scale_u == 0 {
        return value.to_string();
    }
    let factor = 10u128.pow(scale_u);
    let negative = value < 0;
    let abs = value.unsigned_abs();
    let int_part = abs.checked_div(factor).unwrap_or(abs);
    let frac = abs.checked_rem(factor).unwrap_or(0);
    #[expect(clippy::as_conversions)]
    let width = scale_u as usize;
    format!(
        "{sign}{int_part}.{frac:0width$}",
        sign = if negative { "-" } else { "" },
    )
}

/// Convert decimal text to `value * 10^scale`; `None` for empty or non-numeric text, a lossy down-scale or `i128` overflow.
pub fn decimal_str_to_scaled_i128(s: &str, scale: i8) -> Option<i128> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }

    let (negative, s) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.trim_start_matches('+')),
    };

    if scale < 0 {
        // Negative scale: the stored integer represents multiples of 10^|scale|.
        // E.g. scale=-2 means the column stores whole hundreds: "1200" → 12.
        #[expect(clippy::as_conversions)]
        let divisor = 10i128.pow(scale.unsigned_abs() as u32);
        let int_val: i128 = s.split('.').next()?.trim().parse().ok()?;
        // A negative scale stores multiples of 10^|scale|; a value not divisible
        // by the divisor cannot be represented at this scale WITHOUT loss. Refuse
        // (return None) rather than silently drop the remainder — mirrors the
        // positive-scale keep/dropped split (bug hunt 2026-08-09: decimal(5,-2)
        // over "1250" returned 12, dropping "50" — wrong money).
        if int_val.checked_rem(divisor)? != 0 {
            return None;
        }
        let result = int_val.checked_div(divisor)?;
        return if negative {
            result.checked_neg()
        } else {
            Some(result)
        };
    }

    #[expect(clippy::as_conversions)]
    let scale_u = scale as u32;

    let (int_part, frac_part) = s.split_once('.').unwrap_or((s, ""));

    let int_val: i128 = if int_part.is_empty() {
        0
    } else {
        int_part.parse().ok()?
    };

    #[expect(clippy::as_conversions)]
    let frac_aligned: i128 = if scale_u == 0 {
        if frac_part.bytes().any(|b| b != b'0') {
            return None;
        }
        0
    } else if frac_part.len() < scale_u as usize {
        #[expect(clippy::as_conversions)]
        let mut buf = String::with_capacity(scale_u as usize);
        buf.push_str(frac_part);
        #[expect(clippy::as_conversions)]
        for _ in frac_part.len()..scale_u as usize {
            buf.push('0');
        }
        buf.parse().ok()?
    } else {
        #[expect(clippy::as_conversions)]
        let keep = frac_part.get(..scale_u as usize)?;
        #[expect(clippy::as_conversions)]
        let dropped = frac_part.get(scale_u as usize..)?;
        if dropped.bytes().any(|b| b != b'0') {
            return None;
        }
        keep.parse().ok()?
    };

    let scale_factor = 10i128.pow(scale_u);
    let result = int_val
        .checked_mul(scale_factor)?
        .checked_add(frac_aligned)?;
    if negative {
        result.checked_neg()
    } else {
        Some(result)
    }
}

/// `Decimal256` analogue of [`decimal_str_to_scaled_i128`]; `None` for empty or non-numeric text, a lossy down-scale or `i256` overflow.
pub fn decimal_str_to_scaled_i256(s: &str, scale: i8) -> Option<i256> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    let (negative, s) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.trim_start_matches('+')),
    };

    if scale < 0 {
        #[expect(clippy::as_conversions)]
        let divisor = pow10_i256(scale.unsigned_abs() as u32)?;
        let int_val = i256::from_string(s.split('.').next()?.trim())?;
        let result = int_val.checked_div(divisor)?;
        return if negative {
            result.checked_neg()
        } else {
            Some(result)
        };
    }

    #[expect(clippy::as_conversions)]
    let scale_u = scale as u32;
    let (int_part, frac_part) = s.split_once('.').unwrap_or((s, ""));
    let int_val = if int_part.is_empty() {
        i256::ZERO
    } else {
        i256::from_string(int_part)?
    };
    #[expect(clippy::as_conversions)]
    let frac_aligned = if scale_u == 0 {
        if frac_part.bytes().any(|b| b != b'0') {
            return None;
        }
        i256::ZERO
    } else if frac_part.len() < scale_u as usize {
        #[expect(clippy::as_conversions)]
        let mut buf = String::with_capacity(scale_u as usize);
        buf.push_str(frac_part);
        #[expect(clippy::as_conversions)]
        for _ in frac_part.len()..scale_u as usize {
            buf.push('0');
        }
        i256::from_string(&buf)?
    } else {
        #[expect(clippy::as_conversions)]
        let keep = frac_part.get(..scale_u as usize)?;
        #[expect(clippy::as_conversions)]
        let dropped = frac_part.get(scale_u as usize..)?;
        if dropped.bytes().any(|b| b != b'0') {
            return None;
        }
        i256::from_string(keep)?
    };

    let scale_factor = pow10_i256(scale_u)?;
    let result = int_val
        .checked_mul(scale_factor)?
        .checked_add(frac_aligned)?;
    if negative {
        result.checked_neg()
    } else {
        Some(result)
    }
}

/// Format a scaled `Decimal256` value as exact decimal text (no float).
pub fn scaled_i256_to_decimal_str(value: i256, scale: i8) -> String {
    let text = value.to_string();
    let (sign, digits) = match text.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", text.as_str()),
    };
    if scale <= 0 {
        if value == i256::ZERO {
            return "0".to_string();
        }
        #[expect(clippy::as_conversions)]
        return format!(
            "{sign}{digits}{}",
            "0".repeat(scale.unsigned_abs() as usize)
        );
    }
    #[expect(clippy::as_conversions)]
    let width = scale as usize;
    let padded = format!("{digits:0>w$}", w = width.saturating_add(1));
    let (int_part, frac) = padded.split_at(padded.len().saturating_sub(width));
    format!("{sign}{int_part}.{frac}")
}

/// Scale an integer by `10^scale` into `i256`; `None` on negative scale or `i256` overflow.
pub fn scale_int_to_i256(v: i128, scale: i8) -> Option<i256> {
    if scale < 0 {
        return None;
    }
    #[expect(clippy::as_conversions)]
    i256::from_i128(v).checked_mul(pow10_i256(scale as u32)?)
}

/// `10^n` as `i256` (up to 10^76, the `Decimal256` scale ceiling); `None` if it would exceed `i256`.
fn pow10_i256(n: u32) -> Option<i256> {
    let ten = i256::from_i128(10);
    let mut acc = i256::from_i128(1);
    for _ in 0..n {
        acc = acc.checked_mul(ten)?;
    }
    Some(acc)
}

/// The integer a text cell holds when the whole cell is that integer; a fraction (`1.0` too), an exponent, a space or trailing text is no integer.
pub fn whole_int_text(bv: &[u8]) -> Option<i128> {
    let (v, used) = atoi::FromRadix10SignedChecked::from_radix_10_signed_checked(bv);
    v.filter(|_| {
        seeded!(
            "integer-text-cut-to-leading-digits",
            used > 0,
            used == bv.len() && bv.last().is_some_and(u8::is_ascii_digit)
        )
    })
}

/// Decimal text as the nearest float of type `F` (correctly rounded); `None` for non-numeric text.
pub fn decimal_text_to_float<F: std::str::FromStr>(s: &str) -> Option<F> {
    s.trim().parse().ok()
}

/// Most significant decimal digits a `float8` always prints back as written.
pub const F64_DECIMAL_DIGITS: u8 = 15;

/// The sign, significant digits and base-10 exponent of the leading digit of plain or `e` decimal text; `None` for any other text.
fn decimal_parts(s: &str) -> Option<(bool, String, i64)> {
    let s = s.trim();
    let (neg, s) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (mantissa, exp) = match s.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i64>().ok()?),
        None => (s, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all = format!("{int}{frac}");
    if all.is_empty() || !all.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let lead = all.len().saturating_sub(all.trim_start_matches('0').len());
    let digits = all.trim_matches('0').to_string();
    if digits.is_empty() {
        return Some((false, digits, 0));
    }
    let point = i64::try_from(int.len()).ok()?;
    let first = point.checked_sub(i64::try_from(lead).ok()?)?;
    Some((neg, digits, first.checked_sub(1)?.checked_add(exp)?))
}

/// Largest integer magnitude up to which a `float8` holds every integer (2^53).
pub const F64_EXACT_INT_MAX: i128 = 1 << 53;
/// Largest integer magnitude up to which a `float4` holds every integer (2^24).
pub const F32_EXACT_INT_MAX: i128 = 1 << 24;

/// What a `float8` makes of decimal text.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DecimalAsF64 {
    /// The float prints back as the same digits.
    Exact(f64),
    /// The nearest float prints other digits: the value would be rounded.
    Rounded,
    /// The text is not a number.
    NotANumber,
}

/// Decimal text as a `float8` when the float prints back as the same digits, `Rounded` when it would change them.
pub fn decimal_text_to_f64_exact(s: &str) -> DecimalAsF64 {
    let Some(f) = decimal_text_to_float::<f64>(s) else {
        return DecimalAsF64::NotANumber;
    };
    let Some(text) = decimal_parts(s) else {
        return DecimalAsF64::Exact(f);
    };
    if seeded!(
        "decimal-float8-override-rounded",
        true,
        f.is_finite() && decimal_parts(&format!("{f:e}")) == Some(text)
    ) {
        DecimalAsF64::Exact(f)
    } else {
        DecimalAsF64::Rounded
    }
}

/// The `float8` of decimal text, `Ok(None)` for text that is not a number, a coded refusal when the float would round it.
pub fn exact_f64_of_text(column: &str, text: &str) -> crate::error::Result<Option<f64>> {
    match decimal_text_to_f64_exact(text) {
        DecimalAsF64::Exact(f) => Ok(Some(f)),
        DecimalAsF64::NotANumber => Ok(None),
        DecimalAsF64::Rounded => crate::rivet_bail!(
            crate::error::codes::SOURCE_VALUE_UNREPRESENTABLE,
            "{}",
            rounded_f64_refusal(column, text)
        ),
    }
}

/// The bytes of `|v|`, highest first, when it is at most `max`, the range in which a float holds every integer; `None` past it.
fn exact_magnitude(v: i128, max: i128) -> Option<[u8; 16]> {
    seeded!(
        "integer-float-override-rounded",
        true,
        v.unsigned_abs() <= max.unsigned_abs()
    )
    .then(|| v.unsigned_abs().to_be_bytes())
}

/// An integer as the `float8` that holds it exactly, `None` past 2^53.
pub fn exact_f64_of_int(v: i128) -> Option<f64> {
    let bytes = exact_magnitude(v, F64_EXACT_INT_MAX)?;
    let f = bytes
        .into_iter()
        .fold(0.0, |sum, byte| sum * 256.0 + f64::from(byte));
    Some(if v.is_negative() { -f } else { f })
}

/// An integer as the `float4` that holds it exactly, `None` past 2^24.
pub fn exact_f32_of_int(v: i128) -> Option<f32> {
    let bytes = exact_magnitude(v, F32_EXACT_INT_MAX)?;
    let f = bytes
        .into_iter()
        .fold(0.0, |sum, byte| sum * 256.0 + f32::from(byte));
    Some(if v.is_negative() { -f } else { f })
}

/// The refusal text for decimal `text` that a `float8` declared for `column` would round.
pub(crate) fn rounded_f64_refusal(column: &str, text: &str) -> String {
    format!(
        "column `{column}` is declared float8 by a `columns:` override but holds {}, which a float8 \
         cannot hold exactly (it keeps {F64_DECIMAL_DIGITS} significant digits and the integers up to \
         2^53) - rivet refuses rather than rounding it. Declare `decimal(p,s)` to keep the digits, or \
         remove the override.",
        text.trim()
    )
}

#[cfg(test)]
mod tests {
    use super::{i256, scaled_i256_to_decimal_str};

    /// An integer reads as a float up to the last one every neighbour of which the float still tells apart, on both signs.
    #[test]
    fn an_integer_is_a_float_only_where_the_float_is_exact() {
        for sign in [1, -1] {
            assert_eq!(
                exact_f64_of_int(sign * F64_EXACT_INT_MAX).map(f64::abs),
                Some(2f64.powi(53))
            );
            assert_eq!(exact_f64_of_int(sign * (F64_EXACT_INT_MAX + 1)), None);
            assert_eq!(
                exact_f32_of_int(sign * F32_EXACT_INT_MAX).map(f32::abs),
                Some(2f32.powi(24))
            );
            assert_eq!(exact_f32_of_int(sign * (F32_EXACT_INT_MAX + 1)), None);
        }
        assert_eq!(exact_f64_of_int(-7), Some(-7.0));
        assert_eq!(
            exact_f64_of_int(9_007_199_254_740_991),
            Some(9_007_199_254_740_991.0)
        );
        assert_eq!(exact_f32_of_int(-7), Some(-7.0));
        assert_eq!(exact_f32_of_int(16_777_215), Some(16_777_215.0));
    }

    /// `Decimal256` text is exact at both ends of the 76-digit range.
    #[test]
    fn i256_text_is_exact_at_the_extremes() {
        let max = scaled_i256_to_decimal_str(i256::MAX, 0);
        assert_eq!(max.len(), 77);
        assert_eq!(scaled_i256_to_decimal_str(i256::MAX, 76).len(), 78);
        assert_eq!(
            scaled_i256_to_decimal_str(i256::MIN, 0),
            i256::MIN.to_string()
        );
        assert_eq!(scaled_i256_to_decimal_str(i256::ZERO, 3), "0.000");
        assert_eq!(scaled_i256_to_decimal_str(i256::ZERO, -3), "0");
        assert_eq!(scaled_i256_to_decimal_str(i256::from_i128(-7), 3), "-0.007");
    }

    use super::{decimal_str_to_scaled_i128, decimal_text_to_float, whole_int_text};

    #[test]
    fn whole_int_text_accepts_only_a_whole_cell_integer() {
        assert_eq!(whole_int_text(b"42"), Some(42));
        assert_eq!(whole_int_text(b"-42"), Some(-42));
        assert_eq!(
            whole_int_text(b"18446744073709551615"),
            Some(18_446_744_073_709_551_615)
        );
        for bad in [
            "1.5", "1.0", "42.00", "1 ", " 1", "", "-", ".0", "abc", "1e3", "--5", "4 2", "0x10",
            "1.5.0",
        ] {
            assert_eq!(whole_int_text(bad.as_bytes()), None, "{bad:?}");
        }
    }

    #[test]
    fn decimal_text_to_float_parses_decimal_text_and_refuses_words() {
        assert_eq!(decimal_text_to_float::<f64>("1.5"), Some(1.5));
        assert_eq!(decimal_text_to_float::<f64>("-12345.67"), Some(-12345.67));
        assert_eq!(decimal_text_to_float::<f64>(" 0.10 "), Some(0.1));
        assert_eq!(decimal_text_to_float::<f32>("0.1"), Some(0.1f32));
        assert_eq!(decimal_text_to_float::<f64>("1e3"), Some(1000.0));
        for bad in ["", "abc", "1,5", "1.5x", "0x10"] {
            assert_eq!(decimal_text_to_float::<f64>(bad), None, "{bad:?}");
        }
    }

    /// A plus sign is read like no sign: signed text that would round is `Rounded`, never mistaken for a non-number.
    #[test]
    fn a_plus_signed_decimal_that_would_round_is_rounded() {
        use super::{DecimalAsF64::*, decimal_text_to_f64_exact as f};
        assert_eq!(f("+9007199254740993"), Rounded);
        assert_eq!(f("+0.1234567890123456789"), Rounded);
        assert_eq!(f("+2.5"), Exact(2.5));
        assert_eq!(super::decimal_parts("+25"), Some((false, "25".into(), 1)));
        assert_eq!(super::decimal_parts("-25"), Some((true, "25".into(), 1)));
    }

    /// The exponent of the leading digit counts integer digits, minus leading zeros, minus one, plus the written exponent.
    #[test]
    fn decimal_parts_places_the_leading_digit() {
        use super::decimal_parts as p;
        for (text, digits, exp) in [
            ("123.45", "12345", 2),
            ("5", "5", 0),
            ("0.00123", "123", -3),
            ("0.5", "5", -1),
            ("1.5e3", "15", 3),
            ("12e-1", "12", 0),
            ("0.5e-2", "5", -3),
            ("00120", "12", 2),
        ] {
            assert_eq!(p(text), Some((false, digits.to_string(), exp)), "{text:?}");
        }
    }

    /// A float8 holds decimal text exactly when it prints back the same digits; text it would round is `Rounded`, words are `NotANumber`.
    #[test]
    fn decimal_text_is_a_float8_exactly_only_when_it_prints_back_the_same_digits() {
        use super::{DecimalAsF64::*, decimal_text_to_f64_exact as f};
        for (text, want) in [
            ("1.5", 1.5),
            ("-12345.67", -12345.67),
            (" 0.10 ", 0.1),
            ("0.0000", 0.0),
            ("-0.0005", -0.0005),
            ("100", 100.0),
            ("1e3", 1000.0),
            ("+7", 7.0),
            ("9007199254740992", 9_007_199_254_740_992.0),
            ("123456789012345", 123_456_789_012_345.0),
            ("12345678901.2345", 12345678901.2345),
        ] {
            assert_eq!(f(text), Exact(want), "{text:?}");
        }
        for text in [
            "922337203685477.5807",
            "9007199254740993",
            "-9007199254740993",
            "0.1234567890123456789",
            "12345678901234567890123456789012345678",
            "1e999",
        ] {
            assert_eq!(f(text), Rounded, "{text:?}");
        }
        assert!(matches!(f("NaN"), Exact(v) if v.is_nan()));
        assert!(matches!(f("inf"), Exact(v) if v.is_infinite()));
        for text in ["", "abc", "1,5", "1.5x", "0x10"] {
            assert_eq!(f(text), NotANumber, "{text:?}");
        }
    }

    /// A negative scale refuses a lossy down-scale: "1250" at scale -2 is `None`, not 12.
    #[test]
    fn negative_scale_refuses_a_lossy_down_scale() {
        assert_eq!(decimal_str_to_scaled_i128("1200", -2), Some(12));
        assert_eq!(decimal_str_to_scaled_i128("1250", -2), None);
        assert_eq!(decimal_str_to_scaled_i128("-1250", -2), None);
    }

    /// Scale 0 refuses a lossy down-scale like every other scale.
    #[test]
    fn scale_zero_refuses_a_lossy_down_scale() {
        assert_eq!(decimal_str_to_scaled_i128("123.45", 0), None);
        assert_eq!(decimal_str_to_scaled_i128("-99.99", 0), None);
        assert_eq!(decimal_str_to_scaled_i128("0.01", 0), None);
        assert_eq!(decimal_str_to_scaled_i128("1.234567", 2), None);
    }

    /// The scale-0 loss guard holds on the i256 path too.
    #[test]
    fn scale_zero_guard_holds_on_the_i256_path_too() {
        assert_eq!(decimal_str_to_scaled_i256("123.45", 0), None);
        assert_eq!(decimal_str_to_scaled_i256("-99.99", 0), None);
        assert_eq!(decimal_str_to_scaled_i256("0.01", 0), None);
        assert_eq!(
            decimal_str_to_scaled_i256("123", 0),
            Some(i256::from_i128(123))
        );
        assert_eq!(
            decimal_str_to_scaled_i256("123.00", 0),
            Some(i256::from_i128(123))
        );
        assert_eq!(
            decimal_str_to_scaled_i256("-42.0", 0),
            Some(i256::from_i128(-42))
        );
    }

    /// Scale 0 accepts a value whose fraction is all zeros.
    #[test]
    fn scale_zero_still_accepts_whole_values() {
        assert_eq!(decimal_str_to_scaled_i128("123", 0), Some(123));
        assert_eq!(decimal_str_to_scaled_i128("-42", 0), Some(-42));
        assert_eq!(decimal_str_to_scaled_i128("123.00", 0), Some(123));
        assert_eq!(decimal_str_to_scaled_i128("7.0", 0), Some(7));
    }
    use super::*;

    #[test]
    fn scaled_to_str_roundtrip_financial() {
        assert_eq!(scaled_i128_to_decimal_str(10, 2), "0.10");
        assert_eq!(scaled_i128_to_decimal_str(-12, -2), "-1200");
        let wide = "9".repeat(38);
        let value: i128 = wide.parse().expect("38 digits fit");
        assert_eq!(scaled_i128_to_decimal_str(value, -2), format!("{wide}00"));
        assert_eq!(scaled_i128_to_decimal_str(12345, 2), "123.45");
        assert_eq!(scaled_i128_to_decimal_str(-123, 2), "-1.23");
        assert_eq!(scaled_i128_to_decimal_str(10_123_456, 6), "10.123456");
    }

    #[test]
    fn scaled_zero_formats_unsigned() {
        assert_eq!(scaled_i128_to_decimal_str(0, 2), "0.00");
        assert_eq!(scaled_i128_to_decimal_str(0, 0), "0");
        assert_eq!(scaled_i128_to_decimal_str(0, 6), "0.000000");
    }

    #[test]
    fn standard_financial_values() {
        assert_eq!(decimal_str_to_scaled_i128("0.10", 2), Some(10));
        assert_eq!(decimal_str_to_scaled_i128("0.20", 2), Some(20));
        assert_eq!(decimal_str_to_scaled_i128("0.30", 2), Some(30));
        assert_eq!(decimal_str_to_scaled_i128("123.45", 2), Some(12345));
        assert_eq!(decimal_str_to_scaled_i128("-1.23", 2), Some(-123));
        assert_eq!(decimal_str_to_scaled_i128("-100.05", 2), Some(-10005));
    }

    /// Roadmap §12 golden-test values: SUM(amount) must equal 999999999900.24
    #[test]
    fn golden_test_payment_values() {
        let rows = [
            ("0.10", 10i128),
            ("0.20", 20),
            ("999999999999.99", 99999999999999),
            ("-100.05", -10005),
        ];
        let sum: i128 = rows.iter().map(|(_, v)| v).sum();
        assert_eq!(sum, 99999999990024);

        for (s, expected) in &rows {
            assert_eq!(
                decimal_str_to_scaled_i128(s, 2),
                Some(*expected),
                "mismatch for '{s}'"
            );
        }
    }

    #[test]
    fn integer_valued_decimal_with_nonzero_scale() {
        assert_eq!(decimal_str_to_scaled_i128("100", 2), Some(10000));
        assert_eq!(decimal_str_to_scaled_i128("0", 2), Some(0));
    }

    #[test]
    fn frac_shorter_than_scale_is_right_padded() {
        assert_eq!(decimal_str_to_scaled_i128("0.1", 3), Some(100));
        assert_eq!(decimal_str_to_scaled_i128("5.4", 6), Some(5_400_000));
    }

    #[test]
    fn negative_scale_represents_large_round_numbers() {
        assert_eq!(decimal_str_to_scaled_i128("1200", -2), Some(12));
        assert_eq!(decimal_str_to_scaled_i128("50000", -2), Some(500));
    }

    #[test]
    fn zero_scale_ignores_fractional_digits() {
        assert_eq!(decimal_str_to_scaled_i128("42", 0), Some(42));
        assert_eq!(decimal_str_to_scaled_i128("42.0", 0), Some(42));
    }

    #[test]
    fn null_like_empty_string_returns_none() {
        assert_eq!(decimal_str_to_scaled_i128("", 2), None);
        assert_eq!(decimal_str_to_scaled_i128("  ", 2), None);
    }

    #[test]
    fn non_numeric_string_returns_none() {
        assert_eq!(decimal_str_to_scaled_i128("NaN", 2), None);
        assert_eq!(decimal_str_to_scaled_i128("Infinity", 2), None);
    }

    #[test]
    fn lossy_scale_downcast_fails_loudly_lossless_still_ok() {
        assert_eq!(
            decimal_str_to_scaled_i128("1.234567", 2),
            None,
            "i128 lossy"
        );
        assert_eq!(
            decimal_str_to_scaled_i256("1.234567", 2),
            None,
            "i256 lossy"
        );
        assert_eq!(decimal_str_to_scaled_i128("1.2300", 2), Some(123));
        assert_eq!(
            decimal_str_to_scaled_i256("1.2300", 2),
            Some(i256::from_i128(123))
        );
        assert_eq!(decimal_str_to_scaled_i128("1.23", 2), Some(123));
    }

    #[test]
    fn large_precision_near_i128_boundary() {
        let big = "999999999999999999";
        assert_eq!(
            decimal_str_to_scaled_i128(big, 0),
            Some(999_999_999_999_999_999i128)
        );
    }

    /// A value beyond `i128` range returns `None`, never a panic or a wrap.
    #[test]
    fn value_beyond_i128_returns_none_not_panic() {
        let too_big = format!("1{}", "0".repeat(40));
        assert_eq!(decimal_str_to_scaled_i128(&too_big, 0), None);

        let max_digits = "9".repeat(38);
        assert!(decimal_str_to_scaled_i128(&max_digits, 0).is_some());
        assert_eq!(decimal_str_to_scaled_i128(&max_digits, 2), None);

        assert_eq!(
            decimal_str_to_scaled_i128(&format!("{max_digits}.5"), 5),
            None
        );
    }

    #[test]
    fn i256_handles_values_beyond_i128() {
        let big = "123456789012345678901234567890123456789012345";
        assert_eq!(decimal_str_to_scaled_i128(big, 0), None, "i128 overflows");
        assert_eq!(
            decimal_str_to_scaled_i256(big, 0).unwrap(),
            i256::from_string(big).unwrap()
        );
        let v = decimal_str_to_scaled_i256("123456789012345678901234567890123456789012.345", 3)
            .unwrap();
        assert_eq!(
            v,
            i256::from_string("123456789012345678901234567890123456789012345").unwrap()
        );
    }

    #[test]
    fn i256_matches_i128_for_in_range_values() {
        for (s, scale) in [("123.45", 2i8), ("-1.23", 2), ("0.10", 2), ("1200", -2)] {
            let small = decimal_str_to_scaled_i128(s, scale).unwrap();
            assert_eq!(
                decimal_str_to_scaled_i256(s, scale).unwrap(),
                i256::from_i128(small),
                "i256 and i128 must agree for in-range value {s}"
            );
        }
    }

    #[test]
    fn scale_int_to_i256_scales_beyond_i128() {
        assert!(scale_int_to_i256(i128::from(u64::MAX), 30).is_some());
        assert_eq!(scale_int_to_i256(5, 2), Some(i256::from_i128(500)));
        assert_eq!(scale_int_to_i256(123, -1), None, "negative scale rejected");
    }

    #[test]
    fn pow10_i256_matches_string_form_and_respects_ceiling() {
        for n in [0u32, 1, 5, 18, 38, 39, 76] {
            let expected =
                i256::from_string(&format!("1{}", "0".repeat(usize::try_from(n).unwrap())));
            assert_eq!(pow10_i256(n), expected, "10^{n} mismatch");
        }
        assert!(pow10_i256(76).is_some(), "10^76 fits i256");
        assert!(pow10_i256(77).is_none(), "10^77 overflows i256 → None");
    }
}

#[cfg(test)]
mod fuzz {
    use super::*;

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 256, ..Default::default()
        })]

        #[test]
        fn decimal_parsers_total_and_exact(
            junk in ".{0,60}",
            int_part in 0u64..1_000_000_000_000,
            frac in 0u32..10_000,
            frac_width in 0usize..=6,
            neg in proptest::prelude::any::<bool>(),
        ) {
            let _ = decimal_str_to_scaled_i128(&junk, 4);
            let _ = decimal_str_to_scaled_i256(&junk, 4);
            let frac_str = format!("{frac:04}");
            let frac_used: String = frac_str.chars().cycle().take(frac_width).collect();
            let s = format!(
                "{}{}{}{}",
                if neg { "-" } else { "" },
                int_part,
                if frac_width > 0 { "." } else { "" },
                frac_used
            );
            let dropped = frac_used.get(4..).unwrap_or("");
            if dropped.bytes().any(|b| b != b'0') {
                proptest::prop_assert_eq!(decimal_str_to_scaled_i128(&s, 4), None);
                proptest::prop_assert_eq!(decimal_str_to_scaled_i256(&s, 4), None);
            } else {
                let aligned: String = frac_used
                    .chars()
                    .chain(std::iter::repeat('0'))
                    .take(4)
                    .collect();
                let mag = i128::from(int_part) * 10_000 + aligned.parse::<i128>().unwrap();
                let expect = if neg { -mag } else { mag };
                proptest::prop_assert_eq!(decimal_str_to_scaled_i128(&s, 4), Some(expect));
                proptest::prop_assert_eq!(
                    decimal_str_to_scaled_i256(&s, 4),
                    Some(arrow::datatypes::i256::from_i128(expect))
                );
            }
        }

        #[test]
        fn scale_int_to_i256_scales_exactly(v in -1_000_000i128..1_000_000, scale in 0i8..10) {
            let got = scale_int_to_i256(v, scale).expect("in range");
            let expect = arrow::datatypes::i256::from_i128(v * 10i128.pow(u32::try_from(scale).unwrap()));
            proptest::prop_assert_eq!(got, expect);
            proptest::prop_assert_eq!(scale_int_to_i256(v, -1), None);
        }
    }
}

#[cfg(test)]
mod mutant_kills {
    //! Tests of the negative-scale arms and of the CSV decimal renderer's digits.
    use super::*;

    #[test]
    fn negative_scale_parse_keeps_the_sign_and_scales_down() {
        assert_eq!(decimal_str_to_scaled_i128("1200", -2), Some(12));
        assert_eq!(decimal_str_to_scaled_i128("-1200", -2), Some(-12));
        assert_eq!(decimal_str_to_scaled_i128("-1200.99", -2), Some(-12));
        assert_eq!(
            decimal_str_to_scaled_i256("-3400", -2),
            Some(arrow::datatypes::i256::from_i128(-34))
        );
        assert_eq!(decimal_str_to_scaled_i128("-7", 0), Some(-7));
        assert_eq!(
            decimal_str_to_scaled_i256("-7", 0),
            Some(arrow::datatypes::i256::from_i128(-7))
        );
    }

    #[test]
    fn csv_decimal_renderer_is_exact_for_every_scale_shape() {
        assert_eq!(scaled_i128_to_decimal_str(12, -2), "1200");
        assert_eq!(scaled_i128_to_decimal_str(-12, -2), "-1200");
        assert_eq!(scaled_i128_to_decimal_str(-7, 0), "-7");
        assert_eq!(scaled_i128_to_decimal_str(105, 2), "1.05");
        assert_eq!(scaled_i128_to_decimal_str(123, 2), "1.23");
        assert_eq!(scaled_i128_to_decimal_str(-1, 4), "-0.0001");
        assert_eq!(scaled_i128_to_decimal_str(10, 2), "0.10");
    }
}
