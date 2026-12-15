//! Distribution buckets: the boundaries and upper bounds Peep registers, and
//! the counts recorded into them.

use crate::heap_size::HeapSize;
use crate::tally::{Count, Total};
use std::mem::size_of;
use std::sync::Arc;

/// A distribution's finite buckets, each the exclusive boundary its values
/// fall below and the upper bound a scrape keys it by. Peep sorts them by
/// boundary, with no repeated boundary or upper bound.
pub struct Layout {
    boundaries: Box<[f64]>,
    upper_bounds: Box<[f64]>,
}

impl Layout {
    /// The bucket a value belongs to; `boundaries.len()` is the overflow
    /// bucket.
    fn bucket(&self, value: f64) -> usize {
        self.boundaries
            .partition_point(|&boundary| boundary <= value)
    }

    pub fn upper_bounds(&self) -> &[f64] {
        &self.upper_bounds
    }
}

impl HeapSize for Layout {
    fn heap_size(&self) -> usize {
        (self.boundaries.len() + self.upper_bounds.len()) * size_of::<f64>()
    }
}

/// The layouts registered so far. Distributions usually share a layout, so
/// each distinct one is built once and shared.
#[derive(Default)]
pub struct Layouts {
    layouts: Vec<Arc<Layout>>,
}

impl Layouts {
    /// The layout for `buckets`, each a boundary and an upper bound.
    pub fn intern(&mut self, buckets: Vec<(f64, f64)>) -> Arc<Layout> {
        let (boundaries, upper_bounds): (Vec<f64>, Vec<f64>) = buckets.into_iter().unzip();

        let matches = |layout: &&Arc<Layout>| {
            *layout.boundaries == *boundaries && *layout.upper_bounds == *upper_bounds
        };

        if let Some(layout) = self.layouts.iter().find(matches) {
            return Arc::clone(layout);
        }

        let layout = Arc::new(Layout {
            boundaries: boundaries.into(),
            upper_bounds: upper_bounds.into(),
        });
        self.layouts.push(Arc::clone(&layout));
        layout
    }
}

impl HeapSize for Layouts {
    fn heap_size(&self) -> usize {
        self.layouts
            .iter()
            .map(|layout| size_of::<Layout>() + layout.heap_size())
            .sum()
    }
}

/// One aggregate's counts: one per bucket, the overflow bucket last, and the sum
/// of the values recorded.
pub struct Cell {
    buckets: Box<[Count]>,
    sum: Total,
}

impl Cell {
    pub fn new(layout: &Layout) -> Self {
        Cell {
            buckets: (0..=layout.boundaries.len())
                .map(|_| Count::new(0))
                .collect(),
            sum: Total::new(0),
        }
    }

    /// Records a value, given as the float it is bucketed by and the integer
    /// it adds to the sum.
    #[inline]
    pub fn record(&self, layout: &Layout, (value, rounded): (f64, i64)) {
        self.buckets[layout.bucket(value)].add(1);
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
    pub fn new(cell: &Cell) -> Self {
        Totals {
            buckets: cell.buckets.iter().map(Count::get).collect(),
            sum: cell.sum.get(),
        }
    }

    /// One per bucket, the overflow bucket last.
    pub fn counts(&self) -> &[u64] {
        &self.buckets
    }

    pub fn sum(&self) -> i64 {
        self.sum
    }

    pub fn add(&mut self, cell: &Cell) {
        for (total, count) in self.buckets.iter_mut().zip(cell.buckets.iter()) {
            *total = total.wrapping_add(count.get());
        }
        self.sum = self.sum.wrapping_add(cell.sum.get());
    }
}
