//! Distribution buckets: the boundaries and upper bounds Peep registers, and
//! the counts recorded into them.

use crate::error::StorageError;
use crate::heap_size::HeapSize;
use crate::tally::{Count, Total};
use std::mem::size_of;
use std::ops::Range;

/// Every registered distribution's finite buckets, back to back: each bucket's
/// exclusive boundary its values fall below, and the upper bound a scrape keys
/// it by. Peep sorts a distribution's buckets by boundary, with no repeated
/// boundary or upper bound.
pub struct Bounds {
    boundaries: Box<[f64]>,
    upper_bounds: Box<[f64]>,
}

/// One distribution's buckets among the `Bounds`.
#[derive(Clone, Copy)]
pub struct Buckets {
    start: u32,
    len: u32,
}

impl Buckets {
    fn range(self) -> Range<usize> {
        self.start as usize..self.start as usize + self.len as usize
    }
}

impl Bounds {
    /// The bucket a value belongs to among `buckets`; the last, at their
    /// number of boundaries, is the overflow bucket.
    #[inline]
    fn bucket(&self, buckets: Buckets, value: f64) -> usize {
        // SAFETY: only `BoundsBuilder::add` makes a `Buckets`, each within the
        // boundaries it builds, and `Metrics` keeps both together.
        let boundaries = unsafe { self.boundaries.get_unchecked(buckets.range()) };
        boundaries.partition_point(|&boundary| boundary <= value)
    }

    pub fn upper_bounds(&self, buckets: Buckets) -> &[f64] {
        &self.upper_bounds[buckets.range()]
    }
}

impl HeapSize for Bounds {
    fn heap_size(&self) -> usize {
        (self.boundaries.len() + self.upper_bounds.len()) * size_of::<f64>()
    }
}

/// The `Bounds` of the distributions being registered. Distributions usually
/// share their buckets, so each distinct set is stored once.
#[derive(Default)]
pub struct BoundsBuilder {
    boundaries: Vec<f64>,
    upper_bounds: Vec<f64>,
    distinct: Vec<Buckets>,
}

impl BoundsBuilder {
    /// Adds a distribution's `buckets`, each a boundary and an upper bound.
    pub fn add(&mut self, buckets: Vec<(f64, f64)>) -> Result<Buckets, StorageError> {
        let (boundaries, upper_bounds): (Vec<f64>, Vec<f64>) = buckets.into_iter().unzip();

        let matches = |seen: &&Buckets| {
            self.boundaries[seen.range()] == *boundaries
                && self.upper_bounds[seen.range()] == *upper_bounds
        };

        if let Some(seen) = self.distinct.iter().find(matches) {
            return Ok(*seen);
        }

        let too_many = || StorageError::BadArgument("too many distribution buckets");
        let buckets = Buckets {
            start: u32::try_from(self.boundaries.len()).map_err(|_| too_many())?,
            len: u32::try_from(boundaries.len()).map_err(|_| too_many())?,
        };

        self.boundaries.extend(boundaries);
        self.upper_bounds.extend(upper_bounds);
        self.distinct.push(buckets);
        Ok(buckets)
    }

    pub fn build(self) -> Bounds {
        Bounds {
            boundaries: self.boundaries.into(),
            upper_bounds: self.upper_bounds.into(),
        }
    }
}

/// One aggregate's counts: one per bucket, the overflow bucket last, and the
/// sum of the values recorded.
pub struct Cell {
    buckets: Box<[Count]>,
    sum: Total,
}

impl Cell {
    pub fn new(buckets: Buckets) -> Self {
        Cell {
            buckets: (0..=buckets.len).map(|_| Count::new(0)).collect(),
            sum: Total::new(0),
        }
    }

    /// Records a value, given as the float it is bucketed by and the integer
    /// it adds to the sum.
    #[inline]
    pub fn record(&self, bounds: &Bounds, buckets: Buckets, (value, rounded): (f64, i64)) {
        self.buckets[bounds.bucket(buckets, value)].add(1);
        self.sum.add(rounded);
    }
}

impl HeapSize for Cell {
    fn heap_size(&self) -> usize {
        self.buckets.len() * size_of::<Count>()
    }
}

/// An aggregate's counts summed across schedulers.
pub struct Totals {
    buckets: Vec<u64>,
    sum: i64,
}

impl Totals {
    /// One per bucket, the overflow bucket last.
    pub fn counts(&self) -> &[u64] {
        &self.buckets
    }

    pub fn sum(&self) -> i64 {
        self.sum
    }

    pub fn new(cell: &Cell) -> Self {
        Totals {
            buckets: cell.buckets.iter().map(Count::get).collect(),
            sum: cell.sum.get(),
        }
    }

    pub fn add(&mut self, cell: &Cell) {
        for (total, count) in self.buckets.iter_mut().zip(cell.buckets.iter()) {
            *total = total.wrapping_add(count.get());
        }
        self.sum = self.sum.wrapping_add(cell.sum.get());
    }
}
