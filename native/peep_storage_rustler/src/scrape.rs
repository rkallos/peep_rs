//! `get_all_metrics`: every scheduler's rows merged by tags map, and encoded
//! as Erlang maps of each metric's aggregates.

use crate::aggregate::Aggregate;
use crate::distribution::Histogram;
use crate::error::StorageError;
use crate::measurement::Measurement;
use crate::metrics::{Kind, Metrics};
use crate::peep::{aggregates_map, metrics_map, BucketMaps, MetricTerms};
use crate::shard::Shards;
use rustler::{Encoder as _, Env, Term};
use std::time::Instant;

/// A map from each metric in `metric_terms` with at least one aggregate to
/// its aggregates.
pub fn get_all_metrics<'a>(
    env: Env<'a>,
    shards: &Shards,
    metrics: &Metrics,
    metric_terms: &MetricTerms<'a>,
) -> Result<Term<'a>, StorageError> {
    let merged = shards.merge(env, Merged::first, Merged::add);

    // Each metric's tags maps and its encoded aggregates under them.
    let mut encoded: Vec<(Vec<Term>, Vec<Term>)> =
        (0..metrics.len()).map(|_| Default::default()).collect();
    // Each distribution's bucket maps, made when it first encodes an aggregate.
    let mut bucket_maps: Vec<Option<BucketMaps>> = (0..metrics.len()).map(|_| None).collect();
    let kinds: Vec<_> = metrics.kinds().collect();

    for (tags, aggregates) in merged.iter() {
        for (metric, merged) in aggregates {
            let (Some(kind), Some((keys, values)), Some(bucket_maps)) = (
                kinds.get(*metric),
                encoded.get_mut(*metric),
                bucket_maps.get_mut(*metric),
            ) else {
                continue;
            };
            let value = match (merged, kind) {
                (Merged::Total(total), _) => total.encode(env),
                (Merged::LastValue((_, value)), _) => value.encode(env),
                (Merged::Histogram(histogram), Kind::Distribution(buckets)) => bucket_maps
                    .get_or_insert_with(|| BucketMaps::new(env, metrics.upper_bounds(*buckets)))
                    .encode(env, histogram.counts(), histogram.sum())?,
                (Merged::Histogram(_), _) => {
                    return Err(StorageError::MapBuildFailed("distribution without buckets"))
                }
            };

            keys.push(tags);
            values.push(value);
        }
    }

    let mut keys = Vec::new();
    let mut values = Vec::new();

    for (metric_term, (tags, aggregates)) in metric_terms.iter().zip(&encoded) {
        if !tags.is_empty() {
            keys.push(metric_term);
            values.push(aggregates_map(env, tags, aggregates)?);
        }
    }

    metrics_map(env, &keys, &values)
}

/// An aggregate merged with the same aggregate on the other schedulers.
/// Counts and sums add, and the newer last value wins.
enum Merged {
    Total(i64),
    LastValue((Instant, Measurement)),
    Histogram(Histogram<u64, i64>),
}

impl Merged {
    /// The merged value of an aggregate, from the first scheduler it is on.
    fn first(aggregate: &Aggregate) -> Self {
        match aggregate {
            Aggregate::Total(total) => Merged::Total(total.get()),
            Aggregate::LastValue(last) => Merged::LastValue(*last.lock()),
            Aggregate::Histogram(histogram) => Merged::Histogram(histogram.merged()),
        }
    }

    /// A metric's aggregates are all of its type, so mismatched types don't
    /// occur.
    fn add(&mut self, aggregate: &Aggregate) {
        match (self, aggregate) {
            (Merged::Total(merged), Aggregate::Total(total)) => {
                *merged = merged.wrapping_add(total.get());
            }
            (Merged::LastValue(newest), Aggregate::LastValue(last)) => {
                let last = *last.lock();
                if last.0 > newest.0 {
                    *newest = last;
                }
            }
            (Merged::Histogram(merged), Aggregate::Histogram(histogram)) => merged.add(histogram),
            _ => {}
        }
    }
}
