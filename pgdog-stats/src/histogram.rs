//! Fixed-bucket latency histogram. Bounds are process-wide and set once at startup.

use std::{ops::AddAssign, sync::OnceLock, time::Duration};

use pgdog_config::General;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Maximum number of explicit bucket bounds. Caps series cardinality.
pub const MAX_BUCKETS: usize = 20;

/// Default bucket bounds, in milliseconds (100µs to 30s).
pub const DEFAULT_BOUNDS_MS: [f64; 12] = General::DEFAULT_QUERY_TIME_BUCKETS;

/// Process-wide bucket bounds, set once at startup.
static BOUNDS: OnceLock<Bounds> = OnceLock::new();

/// Set the process-wide bounds, or return the ones already set.
pub fn set_bounds(bounds: Bounds) -> Result<(), &'static Bounds> {
    BOUNDS
        .set(bounds)
        .map_err(|_| BOUNDS.get().expect("a failed set means BOUNDS is full"))
}

/// Process-wide bucket bounds, defaulting to [`DEFAULT_BOUNDS_MS`].
pub fn bounds() -> &'static Bounds {
    BOUNDS.get_or_init(Bounds::default)
}

/// Ascending upper bounds of histogram buckets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    bounds: [Duration; MAX_BUCKETS],
    len: usize,
}

impl Default for Bounds {
    fn default() -> Self {
        Self::defaults()
    }
}

/// Why a configured ladder can't be used.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BoundsError {
    /// Not positive, not finite, or larger than [`Duration::MAX`].
    Invalid(f64),
    /// More bounds than [`MAX_BUCKETS`] allows.
    TooMany(usize),
    /// No bounds.
    Empty,
}

impl std::fmt::Display for BoundsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(value) => write!(
                f,
                "bound {value} is not a positive, finite number of milliseconds"
            ),
            Self::TooMany(got) => write!(f, "has {got} bounds, at most {MAX_BUCKETS} are allowed"),
            Self::Empty => write!(f, "is empty; remove the setting to use the defaults"),
        }
    }
}

impl std::error::Error for BoundsError {}

impl Bounds {
    /// Build bounds from milliseconds. Sorts and dedups; any invalid value is an error.
    pub fn try_from_millis(millis: &[f64]) -> Result<Self, BoundsError> {
        if millis.is_empty() {
            return Err(BoundsError::Empty);
        }

        if millis.len() > MAX_BUCKETS {
            return Err(BoundsError::TooMany(millis.len()));
        }

        let mut values = millis
            .iter()
            .copied()
            .map(|ms| {
                if !ms.is_finite() || ms <= 0.0 {
                    return Err(BoundsError::Invalid(ms));
                }
                // Past Duration::MAX.
                Duration::try_from_secs_f64(ms / 1_000.0).map_err(|_| BoundsError::Invalid(ms))
            })
            .collect::<Result<Vec<_>, _>>()?;

        values.sort_unstable();
        values.dedup();

        let mut bounds = [Duration::ZERO; MAX_BUCKETS];
        bounds[..values.len()].copy_from_slice(&values);

        Ok(Self {
            bounds,
            len: values.len(),
        })
    }

    /// The built-in bounds.
    fn defaults() -> Self {
        Self::try_from_millis(&DEFAULT_BOUNDS_MS).expect("DEFAULT_BOUNDS_MS is a valid ladder")
    }

    /// Upper bounds, ascending.
    pub fn as_slice(&self) -> &[Duration] {
        &self.bounds[..self.len]
    }

    /// Number of explicit bounds, excluding the implicit `+Inf` bucket.
    pub fn len(&self) -> usize {
        self.len
    }

    /// No explicit bounds are configured.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Upper bounds in seconds, the base unit used when exporting metrics.
    pub fn seconds(&self) -> Vec<f64> {
        self.as_slice().iter().map(Duration::as_secs_f64).collect()
    }

    /// Bucket index for a sample (`le` is inclusive). `len()` means `+Inf`.
    fn index_of(&self, sample: Duration) -> usize {
        self.as_slice().partition_point(|bound| *bound < sample)
    }
}

/// Duration histogram. Counts are per-bucket, not cumulative, so merging is element-wise.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema)]
pub struct Histogram {
    /// Per-bucket counts. Index [`MAX_BUCKETS`] is always `+Inf`.
    buckets: [u64; MAX_BUCKETS + 1],
    /// Sum of all observed samples.
    sum: Duration,
    /// Number of observed samples.
    count: u64,
}

impl Histogram {
    /// Record a sample using the process-wide [`bounds`].
    #[inline]
    pub fn observe(&mut self, sample: Duration) {
        self.observe_with(sample, bounds());
    }

    /// Record a sample against explicit bounds.
    #[inline]
    pub fn observe_with(&mut self, sample: Duration, bounds: &Bounds) {
        let index = bounds.index_of(sample);
        let index = if index < bounds.len() {
            index
        } else {
            MAX_BUCKETS
        };

        self.buckets[index] = self.buckets[index].saturating_add(1);
        self.sum = self.sum.saturating_add(sample);
        self.count = self.count.saturating_add(1);
    }

    /// Number of observed samples.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// Sum of all observed samples.
    pub fn sum(&self) -> Duration {
        self.sum
    }

    /// No samples have been observed.
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Per-bucket counts for `bounds`, `+Inf` last (length `bounds.len() + 1`).
    pub fn buckets(&self, bounds: &Bounds) -> Vec<u64> {
        let mut counts = Vec::with_capacity(bounds.len() + 1);
        counts.extend_from_slice(&self.buckets[..bounds.len()]);
        counts.push(self.buckets[MAX_BUCKETS]);
        // Must cover every recorded slot, or `_bucket` and `_count` disagree.
        debug_assert_eq!(counts.iter().sum::<u64>(), self.count);
        counts
    }
}

impl AddAssign for Histogram {
    fn add_assign(&mut self, rhs: Self) {
        for (bucket, rhs) in self.buckets.iter_mut().zip(rhs.buckets.iter()) {
            *bucket = bucket.saturating_add(*rhs);
        }

        self.sum = self.sum.saturating_add(rhs.sum);
        self.count = self.count.saturating_add(rhs.count);
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn test_bounds() -> Bounds {
        Bounds::try_from_millis(&[1.0, 10.0, 100.0]).expect("valid ladder")
    }

    #[test]
    fn bounds_are_sorted_and_deduplicated() {
        let bounds = Bounds::try_from_millis(&[10.0, 1.0, 10.0, 100.0]).expect("valid ladder");

        assert_eq!(bounds.len(), 3);
        assert_eq!(
            bounds.as_slice(),
            [
                Duration::from_millis(1),
                Duration::from_millis(10),
                Duration::from_millis(100),
            ]
        );
    }

    #[test]
    fn the_default_ladder_is_usable() {
        // `Bounds::defaults` panics otherwise.
        assert!(Bounds::try_from_millis(&DEFAULT_BOUNDS_MS).is_ok());
        assert_eq!(Bounds::default().len(), DEFAULT_BOUNDS_MS.len());
    }

    #[test]
    fn a_single_bad_bound_rejects_the_whole_ladder() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0, 0.0] {
            match Bounds::try_from_millis(&[1.0, bad, 100.0]) {
                // NaN != NaN, so match instead of assert_eq!.
                Err(BoundsError::Invalid(value)) => assert!(
                    value == bad || (value.is_nan() && bad.is_nan()),
                    "rejected {bad} but reported {value}"
                ),
                other => panic!("{bad} should have been rejected, got {other:?}"),
            }
        }
    }

    #[test]
    fn a_bound_too_large_for_a_duration_is_rejected() {
        // 1e30 ms exceeds Duration::MAX.
        assert_eq!(
            Bounds::try_from_millis(&[1e30, 5.0]),
            Err(BoundsError::Invalid(1e30))
        );
    }

    #[test]
    fn more_bounds_than_the_maximum_are_rejected() {
        let millis = (1..=(MAX_BUCKETS as u64 + 10))
            .map(|ms| ms as f64)
            .collect::<Vec<_>>();

        assert_eq!(
            Bounds::try_from_millis(&millis),
            Err(BoundsError::TooMany(MAX_BUCKETS + 10))
        );

        // Exactly at the cap is fine.
        let millis = (1..=MAX_BUCKETS as u64)
            .map(|ms| ms as f64)
            .collect::<Vec<_>>();
        assert_eq!(
            Bounds::try_from_millis(&millis).map(|b| b.len()),
            Ok(MAX_BUCKETS)
        );
    }

    #[test]
    fn an_empty_ladder_is_rejected() {
        assert_eq!(Bounds::try_from_millis(&[]), Err(BoundsError::Empty));
    }

    #[test]
    fn bounds_errors_name_the_offending_value() {
        assert_eq!(
            BoundsError::Invalid(-1.0).to_string(),
            "bound -1 is not a positive, finite number of milliseconds"
        );
        assert_eq!(
            BoundsError::TooMany(25).to_string(),
            format!("has 25 bounds, at most {MAX_BUCKETS} are allowed")
        );
        assert_eq!(
            BoundsError::Empty.to_string(),
            "is empty; remove the setting to use the defaults"
        );
    }

    #[test]
    fn bounds_are_inclusive_of_upper_bound() {
        let bounds = test_bounds();

        // Exactly on a bound belongs to that bound's bucket, not the next.
        assert_eq!(bounds.index_of(Duration::from_millis(1)), 0);
        assert_eq!(bounds.index_of(Duration::from_micros(999)), 0);
        assert_eq!(bounds.index_of(Duration::from_micros(1001)), 1);
        assert_eq!(bounds.index_of(Duration::from_millis(100)), 2);
        // Past the last bound: the +Inf bucket.
        assert_eq!(bounds.index_of(Duration::from_millis(101)), 3);
    }

    #[test]
    fn observe_counts_sum_and_buckets() {
        let bounds = test_bounds();
        let mut histogram = Histogram::default();

        histogram.observe_with(Duration::from_micros(500), &bounds);
        histogram.observe_with(Duration::from_millis(5), &bounds);
        histogram.observe_with(Duration::from_millis(50), &bounds);
        histogram.observe_with(Duration::from_secs(1), &bounds);

        assert_eq!(histogram.count(), 4);
        assert_eq!(
            histogram.sum(),
            Duration::from_micros(500) + Duration::from_millis(55) + Duration::from_secs(1)
        );
        // One per bucket, including the +Inf overflow.
        assert_eq!(histogram.buckets(&bounds), vec![1, 1, 1, 1]);
    }

    #[test]
    fn buckets_length_matches_bounds() {
        let bounds = test_bounds();
        let histogram = Histogram::default();

        assert_eq!(histogram.buckets(&bounds).len(), bounds.len() + 1);
        assert!(histogram.is_empty());
    }

    #[test]
    fn overflow_bucket_is_independent_of_bound_count() {
        // The +Inf slot is fixed regardless of bound count.
        let narrow = Bounds::try_from_millis(&[1.0]).expect("valid ladder");
        let mut histogram = Histogram::default();

        histogram.observe_with(Duration::from_secs(10), &narrow);

        assert_eq!(histogram.buckets(&narrow), vec![0, 1]);
    }

    #[test]
    fn add_assign_merges_element_wise() {
        let bounds = test_bounds();
        let mut a = Histogram::default();
        let mut b = Histogram::default();

        a.observe_with(Duration::from_micros(500), &bounds);
        a.observe_with(Duration::from_millis(5), &bounds);
        b.observe_with(Duration::from_millis(5), &bounds);
        b.observe_with(Duration::from_secs(1), &bounds);

        let mut merged = a;
        merged += b;

        assert_eq!(merged.count(), 4);
        assert_eq!(merged.buckets(&bounds), vec![1, 2, 0, 1]);
        assert_eq!(merged.sum(), a.sum() + b.sum());
    }

    #[test]
    fn seconds_converts_bounds() {
        let bounds = Bounds::try_from_millis(&[0.1, 1.0, 1_000.0]).expect("valid ladder");

        assert_eq!(bounds.seconds(), vec![0.0001, 0.001, 1.0]);
    }
}
