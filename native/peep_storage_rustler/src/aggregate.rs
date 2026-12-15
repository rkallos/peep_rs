//! Aggregates: one metric's samples under one tags map, combined into one
//! value, and the types that value can be.

use crate::distribution::Histogram;
use crate::heap_size::HeapSize;
use crate::measurement::Measurement;
use crate::tally::Total;
use parking_lot::Mutex;
use std::mem::size_of;
use std::time::Instant;

/// A `last_value` timestamp and measurement. The OS clock rather than
/// `enif_monotonic_time`, which adds ERTS's time correction: ordering samples
/// needs only a clock that is monotonic across threads.
pub type LastValue = Mutex<(Instant, Measurement)>;

/// One metric's samples under one tags map, combined into one value.
pub enum Aggregate {
    Total(Total),
    /// Boxed, being the largest and the least common.
    LastValue(Box<LastValue>),
    Histogram(Histogram),
}

impl HeapSize for Aggregate {
    fn heap_size(&self) -> usize {
        match self {
            Aggregate::Total(_) => 0,
            Aggregate::LastValue(_) => size_of::<LastValue>(),
            Aggregate::Histogram(histogram) => histogram.heap_size(),
        }
    }
}

/// A type of aggregate, of those an `Aggregate` holds.
pub trait AggregateType: Sized {
    fn of(aggregate: &Aggregate) -> Option<&Self>;

    fn into_aggregate(self) -> Aggregate;
}

impl AggregateType for Total {
    #[inline]
    fn of(aggregate: &Aggregate) -> Option<&Self> {
        match aggregate {
            Aggregate::Total(total) => Some(total),
            _ => None,
        }
    }

    fn into_aggregate(self) -> Aggregate {
        Aggregate::Total(self)
    }
}

impl AggregateType for LastValue {
    #[inline]
    fn of(aggregate: &Aggregate) -> Option<&Self> {
        match aggregate {
            Aggregate::LastValue(last) => Some(last),
            _ => None,
        }
    }

    fn into_aggregate(self) -> Aggregate {
        Aggregate::LastValue(Box::new(self))
    }
}

impl AggregateType for Histogram {
    #[inline]
    fn of(aggregate: &Aggregate) -> Option<&Self> {
        match aggregate {
            Aggregate::Histogram(histogram) => Some(histogram),
            _ => None,
        }
    }

    fn into_aggregate(self) -> Aggregate {
        Aggregate::Histogram(self)
    }
}
