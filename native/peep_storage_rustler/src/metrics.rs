//! The registered metrics, and their series' values as a scrape reads and
//! merges them.

use crate::atoms;
use crate::distribution::{self, Layout, Layouts, Totals};
use crate::error::StorageError;
use crate::measurement::Measurement;
use crate::shard::Batch;
use crate::tally::Total;
use parking_lot::Mutex;
use rustler::types::tuple::get_tuple;
use rustler::{Atom, Encoder as _, Env, Term};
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

/// A `last_value` timestamp and measurement. The OS clock rather than
/// `enif_monotonic_time`, which adds ERTS's time correction: ordering samples
/// needs only a clock that is monotonic across threads.
pub type LastValue = Mutex<(Instant, Measurement)>;

impl Metrics {
    /// Decodes Peep's tuple of metric structs, in metric id order.
    pub fn decode(ids_to_metrics: Term) -> Result<Self, StorageError> {
        let mut layouts = Layouts::default();

        let kinds = get_tuple(ids_to_metrics)
            .map_err(|_| StorageError::BadArgument("ids_to_metrics must be a tuple"))?
            .into_iter()
            .map(|metric| Kind::decode(metric, &mut layouts))
            .collect::<Result<_, _>>()?;

        Ok(Metrics { kinds, layouts })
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
    fn decode(metric: Term, layouts: &mut Layouts) -> Result<Self, StorageError> {
        let struct_name: Atom = metric
            .map_get(rustler::types::atom::__struct__())
            .map_err(|_| StorageError::BadArgument("metric must be a struct"))?
            .decode()
            .map_err(|_| StorageError::BadArgument("__struct__ must be an atom"))?;

        if struct_name == atoms::metric_counter() {
            Ok(Kind::Counter)
        } else if struct_name == atoms::metric_sum() {
            Ok(Kind::Sum)
        } else if struct_name == atoms::metric_last_value() {
            Ok(Kind::LastValue)
        } else if struct_name == atoms::metric_distribution() {
            let buckets = metric.map_get(atoms::peep_buckets()).map_err(|_| {
                StorageError::BadArgument("Distribution metric must carry :peep_buckets")
            })?;

            Ok(Kind::Distribution(layouts.intern(buckets)?))
        } else {
            Err(StorageError::BadArgument("unrecognized metric struct"))
        }
    }

    /// Encodes this metric's merged series. A distribution's encoder makes
    /// its bucket keys in `env` up front, to share them across series.
    pub fn encoder<'a>(&self, env: Env<'a>) -> SeriesEncoder<'a> {
        SeriesEncoder {
            buckets: match self {
                Kind::Distribution(layout) => Some(distribution::Encoder::new(env, layout)),
                _ => None,
            },
        }
    }
}

/// A series' value on one scheduler, as a scrape reads it.
pub enum Sample<'a> {
    Count(i64),
    LastValue((Instant, Measurement)),
    Distribution(&'a distribution::Cell),
}

/// A series' value merged across schedulers.
pub enum Merged {
    Count(i64),
    LastValue((Instant, Measurement)),
    Distribution(Totals),
}

impl Merged {
    pub fn new(sample: Sample) -> Self {
        match sample {
            Sample::Count(count) => Merged::Count(count),
            Sample::LastValue(last) => Merged::LastValue(last),
            Sample::Distribution(cell) => Merged::Distribution(Totals::new(cell)),
        }
    }

    /// Counts and sums add, and the newer last value wins. A metric's samples
    /// are all of one kind, so mismatched kinds don't occur.
    pub fn add(&mut self, sample: Sample) {
        match (self, sample) {
            (Merged::Count(total), Sample::Count(count)) => *total = total.wrapping_add(count),
            (Merged::LastValue(newest), Sample::LastValue(last)) => {
                if last.0 > newest.0 {
                    *newest = last;
                }
            }
            (Merged::Distribution(totals), Sample::Distribution(cell)) => totals.add(cell),
            _ => {}
        }
    }
}

pub struct SeriesEncoder<'a> {
    buckets: Option<distribution::Encoder<'a>>,
}

impl<'a> SeriesEncoder<'a> {
    pub fn encode(&mut self, env: Env<'a>, merged: &Merged) -> Result<Term<'a>, StorageError> {
        match (merged, &mut self.buckets) {
            (Merged::Count(total), _) => Ok(total.encode(env)),
            (Merged::LastValue((_, value)), _) => Ok(value.encode(env)),
            (Merged::Distribution(totals), Some(buckets)) => buckets.encode(env, totals),
            (Merged::Distribution(_), None) => {
                Err(StorageError::MapBuildFailed("distribution without buckets"))
            }
        }
    }
}
