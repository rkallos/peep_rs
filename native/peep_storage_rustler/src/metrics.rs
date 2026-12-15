//! The registered metrics, and recording their samples.

use crate::aggregate::LastValue;
use crate::distribution::{Bounds, BoundsBuilder, Buckets, Histogram};
use crate::error::StorageError;
use crate::heap_size::HeapSize;
use crate::measurement::Measurement;
use crate::peep::MetricDef;
use crate::shard::EventWriter;
use crate::tally::Total;
use rustler::Term;
use std::mem::size_of;
use std::time::Instant;

/// The registered metrics, indexed by Peep's metric id.
pub struct Metrics {
    kinds: Box<[Kind]>,
    bounds: Bounds,
}

/// What a metric stores.
pub enum Kind {
    Counter,
    Sum,
    LastValue,
    Distribution(Buckets),
}

impl Metrics {
    /// The metrics Peep registered, in metric id order.
    pub fn new(defs: Vec<MetricDef>) -> Result<Self, StorageError> {
        let mut bounds = BoundsBuilder::default();

        let kinds = defs
            .into_iter()
            .map(|def| Kind::new(def, &mut bounds))
            .collect::<Result<_, _>>()?;

        Ok(Metrics {
            kinds,
            bounds: bounds.build(),
        })
    }

    pub fn kinds(&self) -> impl Iterator<Item = &Kind> {
        self.kinds.iter()
    }

    pub fn len(&self) -> usize {
        self.kinds.len()
    }

    /// The upper bounds of a distribution's buckets.
    pub fn upper_bounds(&self, buckets: Buckets) -> &[f64] {
        self.bounds.upper_bounds(buckets)
    }

    /// Stores one sample of metric `id` under the event's tags map at
    /// `tag_idx`. The tags map is resolved only once the value is valid, so a
    /// rejected sample stores no tags.
    #[inline]
    pub fn record(
        &self,
        writer: &mut EventWriter,
        id: usize,
        value: Term,
        tag_idx: usize,
    ) -> Result<(), StorageError> {
        match self.kinds.get(id) {
            Some(Kind::Counter) => writer.upsert(id, tag_idx, 1, Total::new, Total::add),
            Some(Kind::Sum) => {
                let delta = value
                    .decode()
                    .map_err(|_| StorageError::BadMeasurement("sum value must be an integer"))?;

                writer.upsert(id, tag_idx, delta, Total::new, Total::add)
            }
            Some(Kind::LastValue) => {
                // A shard's samples are timestamped one insert at a time, so
                // the sample is never older than the one it replaces.
                let sample = (Instant::now(), Measurement::decode(value)?);
                let apply = |last: &LastValue, sample| *last.lock() = sample;

                writer.upsert(id, tag_idx, sample, LastValue::new, apply)
            }
            Some(Kind::Distribution(buckets)) => {
                let measurement = Measurement::decode(value)?;
                let sample = (measurement.as_f64(), measurement.rounded()?);
                let make = |sample| {
                    let histogram = Histogram::new(*buckets);
                    histogram.record(&self.bounds, *buckets, sample);
                    histogram
                };
                let apply = |histogram: &Histogram, sample| {
                    histogram.record(&self.bounds, *buckets, sample);
                };

                writer.upsert(id, tag_idx, sample, make, apply)
            }
            None => Err(StorageError::UnknownMetricId(id)),
        }
    }
}

impl HeapSize for Metrics {
    fn heap_size(&self) -> usize {
        self.kinds.len() * size_of::<Kind>() + self.bounds.heap_size()
    }
}

impl Kind {
    fn new(def: MetricDef, bounds: &mut BoundsBuilder) -> Result<Self, StorageError> {
        Ok(match def {
            MetricDef::Counter => Kind::Counter,
            MetricDef::Sum => Kind::Sum,
            MetricDef::LastValue => Kind::LastValue,
            MetricDef::Distribution(buckets) => Kind::Distribution(bounds.add(buckets)?),
        })
    }
}
