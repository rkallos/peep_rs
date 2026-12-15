//! One metric's series under one tags map, and the types of value it holds.

use crate::distribution;
use crate::measurement::Measurement;
use crate::tally::Total;
use parking_lot::Mutex;
use std::mem::size_of;
use std::time::Instant;

/// A `last_value` timestamp and measurement. The OS clock rather than
/// `enif_monotonic_time`, which adds ERTS's time correction: ordering samples
/// needs only a clock that is monotonic across threads.
pub type LastValue = Mutex<(Instant, Measurement)>;

/// One metric's series under one tags map.
pub enum Series {
    Total(Total),
    /// Boxed, being the largest and the least common.
    LastValue(Box<LastValue>),
    Distribution(distribution::Cell),
}

impl Series {
    pub fn sample(&self) -> Sample<'_> {
        match self {
            Series::Total(total) => Sample::Count(total.get()),
            Series::LastValue(last) => Sample::LastValue(*last.lock()),
            Series::Distribution(cell) => Sample::Distribution(cell),
        }
    }

    /// The memory the series owns outside itself.
    pub fn heap_size(&self) -> usize {
        match self {
            Series::Total(_) => 0,
            Series::LastValue(_) => size_of::<LastValue>(),
            Series::Distribution(cell) => cell.heap_size(),
        }
    }
}

/// The value of a series, of one of the types a `Series` holds.
pub trait Stored: Sized {
    fn of(series: &Series) -> Option<&Self>;

    fn into_series(self) -> Series;
}

impl Stored for Total {
    #[inline]
    fn of(series: &Series) -> Option<&Self> {
        match series {
            Series::Total(total) => Some(total),
            _ => None,
        }
    }

    fn into_series(self) -> Series {
        Series::Total(self)
    }
}

impl Stored for LastValue {
    #[inline]
    fn of(series: &Series) -> Option<&Self> {
        match series {
            Series::LastValue(last) => Some(last),
            _ => None,
        }
    }

    fn into_series(self) -> Series {
        Series::LastValue(Box::new(self))
    }
}

impl Stored for distribution::Cell {
    #[inline]
    fn of(series: &Series) -> Option<&Self> {
        match series {
            Series::Distribution(cell) => Some(cell),
            _ => None,
        }
    }

    fn into_series(self) -> Series {
        Series::Distribution(self)
    }
}

/// A series' value on one scheduler, as a scrape reads it.
pub enum Sample<'a> {
    Count(i64),
    LastValue((Instant, Measurement)),
    Distribution(&'a distribution::Cell),
}
