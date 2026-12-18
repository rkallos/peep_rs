//! `insert_metrics`: storing an event's samples in their metrics' aggregates.

use crate::aggregate::LastValue;
use crate::distribution::Histogram;
use crate::error::StorageError;
use crate::metrics::{Kind, Metrics};
use crate::peep;
use crate::shard::EventWriter;
use crate::tally::Total;
use rustler::Term;
use std::time::Instant;

/// Stores one sample of metric `id` under the event's tags map at `tag_idx`.
/// The tags map is resolved only once the value is valid, so a rejected
/// sample stores no tags.
#[inline]
pub fn record(
    metrics: &Metrics,
    writer: &mut EventWriter,
    id: usize,
    value: Term,
    tag_idx: usize,
) -> Result<(), StorageError> {
    match metrics.kind(id) {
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
            let sample = (Instant::now(), peep::measurement(value)?);
            let apply = |last: &LastValue, sample| *last.lock() = sample;

            writer.upsert(id, tag_idx, sample, LastValue::new, apply)
        }
        Some(Kind::Distribution(buckets)) => {
            let measurement = peep::measurement(value)?;
            let rounded = measurement.rounded().ok_or(StorageError::BadMeasurement(
                "distribution value does not fit in 64 bits",
            ))?;
            let sample = (measurement.as_f64(), rounded);
            let make = |sample| {
                let histogram = Histogram::new(*buckets);
                histogram.record(metrics.bounds(), *buckets, sample);
                histogram
            };
            let apply = |histogram: &Histogram, sample| {
                histogram.record(metrics.bounds(), *buckets, sample);
            };

            writer.upsert(id, tag_idx, sample, make, apply)
        }
        None => Err(StorageError::UnknownMetricId(id)),
    }
}
