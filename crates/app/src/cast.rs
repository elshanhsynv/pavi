//! Lossy number conversions for screen math and progress, named so each use
//! is deliberate. They do what `as` does: toward zero, negative and NaN to 0,
//! too large saturates. Integer conversions that must not lose anything use
//! `try_from` where they happen instead.

/// `value` as a whole count of rows, pixels or bins.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "saturating toward zero is what screen measures want"
)]
pub(crate) fn count(value: f64) -> u64 {
    value as u64
}

/// `value` as an index or length.
pub(crate) fn index(value: f64) -> usize {
    usize::try_from(count(value)).unwrap_or(usize::MAX)
}

/// `value` narrowed to egui's `f32`.
#[expect(
    clippy::cast_possible_truncation,
    reason = "screen positions and 0-to-1 shares need no more than f32"
)]
pub(crate) fn narrow(value: f64) -> f32 {
    value as f32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturates_toward_zero() {
        assert_eq!(count(2.9), 2);
        assert_eq!(count(-3.0), 0);
        assert_eq!(count(f64::NAN), 0);
        assert_eq!(count(1e30), u64::MAX);
        assert_eq!(index(7.5), 7);
        assert!((narrow(0.25) - 0.25).abs() < f32::EPSILON);
    }
}
