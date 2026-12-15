//! The registered metrics, and recording their samples.

use crate::distribution::{self, Layout, Layouts};
use crate::error::StorageError;
use crate::measurement::Measurement;
use crate::peep::MetricDef;
use crate::series::LastValue;
use crate::shard::Batch;
use crate::tally::Total;
use rustler::Term;
use std::mem::size_of;
use std::sync::Arc;
use std::time::Instant;

/// The registered metrics, indexed by Peep's metric id.
pub struct Metrics {
    kinds: Box<[Kind]>,
    layouts: Layouts,
}

/// What a metric stores.
pub enum Kind {
    Counter,
    Sum,
    LastValue,
    Distribution(Arc<Layout>),
}

impl Metrics {
    /// The metrics Peep registered, in metric id order.
    pub fn new(defs: Vec<MetricDef>) -> Self {
        let mut layouts = Layouts::default();

        let kinds = defs
            .into_iter()
            .map(|def| Kind::new(def, &mut layouts))
            .collect();

        Metrics { kinds, layouts }
    }

    pub fn kinds(&self) -> impl Iterator<Item = &Kind> {
        self.kinds.iter()
    }

    pub fn len(&self) -> usize {
        self.kinds.len()
    }

    /// Stores one sample of metric `id` under the batch's tags map at
    /// `tag_idx`. The tags map is resolved only once the value is valid, so a
    /// rejected sample stores no tags.
    #[inline]
    pub fn record(
        &self,
        batch: &mut Batch,
        id: usize,
        value: Term,
        tag_idx: usize,
    ) -> Result<(), StorageError> {
        match self.kinds.get(id) {
            Some(Kind::Counter) => batch.upsert(id, tag_idx, 1, Total::new, Total::add),
            Some(Kind::Sum) => {
                let delta = value
                    .decode()
                    .map_err(|_| StorageError::BadMeasurement("sum value must be an integer"))?;

                batch.upsert(id, tag_idx, delta, Total::new, Total::add)
            }
            Some(Kind::LastValue) => {
                // A shard's samples are timestamped one insert at a time, so
                // the sample is never older than the one it replaces.
                let sample = (Instant::now(), Measurement::decode(value)?);
                let apply = |last: &LastValue, sample| *last.lock() = sample;

                batch.upsert(id, tag_idx, sample, LastValue::new, apply)
            }
            Some(Kind::Distribution(layout)) => {
                let measurement = Measurement::decode(value)?;
                let sample = (measurement.as_f64(), measurement.rounded()?);
                let make = |sample| {
                    let cell = distribution::Cell::new(layout);
                    cell.record(layout, sample);
                    cell
                };
                let apply = |cell: &distribution::Cell, sample| cell.record(layout, sample);

                batch.upsert(id, tag_idx, sample, make, apply)
            }
            None => Err(StorageError::UnknownMetricId(id)),
        }
    }

    pub fn memory(&self) -> usize {
        self.kinds.len() * size_of::<Kind>() + self.layouts.memory()
    }
}

impl Kind {
    fn new(def: MetricDef, layouts: &mut Layouts) -> Self {
        match def {
            MetricDef::Counter => Kind::Counter,
            MetricDef::Sum => Kind::Sum,
            MetricDef::LastValue => Kind::LastValue,
            MetricDef::Distribution(buckets) => Kind::Distribution(layouts.intern(buckets)),
        }
    }

    /// A distribution's buckets.
    pub fn layout(&self) -> Option<&Layout> {
        match self {
            Kind::Distribution(layout) => Some(layout),
            _ => None,
        }
    }
}
