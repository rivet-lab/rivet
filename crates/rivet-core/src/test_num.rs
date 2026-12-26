//! Integer to float conversions for tests, rounded to nearest as the hardware conversion rounds.

/// `n` as an `f64`, nearest value; panics when `n` does not fit 64 bits of magnitude.
pub fn f64_of<T>(n: T) -> f64
where
    T: TryInto<i128>,
    T::Error: std::fmt::Debug,
{
    let wide: i128 = n.try_into().unwrap_or_else(|e| test_panic!("{e:?}"));
    let magnitude = u64::try_from(wide.unsigned_abs()).unwrap_or_else(|e| test_panic!("{e:?}"));
    let hi = u32::try_from(magnitude >> 32).unwrap_or_else(|e| test_panic!("{e:?}"));
    let lo = u32::try_from(magnitude & 0xFFFF_FFFF).unwrap_or_else(|e| test_panic!("{e:?}"));
    let value = f64::from(hi) * 4_294_967_296.0 + f64::from(lo);
    if wide < 0 { -value } else { value }
}
