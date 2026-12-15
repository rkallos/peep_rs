//! `get_all_metrics`: every scheduler's rows merged by tags map, and encoded
//! as Erlang maps of each metric's aggregates.

use crate::aggregate::Aggregate;
use crate::distribution::Totals;
use crate::error::StorageError;
use crate::measurement::Measurement;
use crate::metrics::{Kind, Metrics};
use crate::peep::{aggregates_map, metrics_map, BucketMaps, MetricTerms};
use crate::rows::RowRef;
use crate::shard::Shards;
use crate::tags::CopiedTags;
use hashbrown::HashTable;
use rustler::{Encoder as _, Env, Term};
use std::time::Instant;

/// A tags map's aggregates merged across schedulers.
struct MergedRow<'a> {
    /// The tags map, copied into the scrape's environment.
    tags: CopiedTags<'a>,
    /// Each aggregate, with its metric's id.
    aggregates: Vec<(usize, Merged)>,
}

/// A map from each metric in `metric_terms` with at least one aggregate to
/// its aggregates.
pub fn get_all_metrics<'a>(
    env: Env<'a>,
    shards: &Shards,
    metrics: &Metrics,
    metric_terms: &MetricTerms<'a>,
) -> Result<Term<'a>, StorageError> {
    let merged = merge(env, shards);

    // Each metric's tags maps and its encoded aggregates under them.
    let mut encoded: Vec<(Vec<Term>, Vec<Term>)> =
        (0..metrics.len()).map(|_| Default::default()).collect();
    // Each distribution's bucket maps, made when it first encodes an aggregate.
    let mut bucket_maps: Vec<Option<BucketMaps>> = (0..metrics.len()).map(|_| None).collect();
    let kinds: Vec<_> = metrics.kinds().collect();

    for row in &merged {
        let tags = row.tags.term();

        for (metric, merged) in &row.aggregates {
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
                (Merged::Distribution(totals), Kind::Distribution(layout)) => bucket_maps
                    .get_or_insert_with(|| BucketMaps::new(env, layout.upper_bounds()))
                    .encode(env, totals.counts(), totals.sum())?,
                (Merged::Distribution(_), _) => {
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

/// Every scheduler's rows, merged by tags map. A tags map is copied into
/// `env` the first time a scheduler has it.
fn merge<'a>(env: Env<'a>, shards: &Shards) -> HashTable<MergedRow<'a>> {
    let mut merged: HashTable<MergedRow> = HashTable::new();

    for rows in shards.readers() {
        // Blocks are read in the order they lie in memory, not the order
        // their hashes put them in.
        let mut in_order: Vec<RowRef> = rows.iter().collect();
        in_order.sort_unstable_by_key(|row| row.address());

        for row in in_order.iter().copied() {
            let aggregates = row.aggregates();
            if aggregates.len() == 0 {
                continue;
            }

            // The same on every scheduler, unlike the hash a row is found by.
            let hash = row.tags().hash();
            let into = match merged.find_mut(hash, |seen| row.tags().matches(seen.tags.term())) {
                Some(seen) => seen,
                None => merged
                    .insert_unique(
                        hash,
                        MergedRow {
                            tags: rows.copy(env, row.tags()),
                            aggregates: Vec::with_capacity(aggregates.len()),
                        },
                        |seen| seen.tags.hash(),
                    )
                    .into_mut(),
            };

            for (metric, aggregate) in aggregates {
                match into.aggregates.iter_mut().find(|(seen, _)| *seen == metric) {
                    Some((_, merged)) => merged.add(aggregate),
                    None => into.aggregates.push((metric, Merged::first(aggregate))),
                }
            }
        }
    }

    merged
}

/// An aggregate merged with the same aggregate on the other schedulers.
/// Counts and sums add, and the newer last value wins.
enum Merged {
    Total(i64),
    LastValue((Instant, Measurement)),
    Distribution(Totals),
}

impl Merged {
    /// The merged value of an aggregate, from the first scheduler it is on.
    fn first(aggregate: &Aggregate) -> Self {
        match aggregate {
            Aggregate::Total(total) => Merged::Total(total.get()),
            Aggregate::LastValue(last) => Merged::LastValue(*last.lock()),
            Aggregate::Distribution(cell) => Merged::Distribution(Totals::new(cell)),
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
            (Merged::Distribution(totals), Aggregate::Distribution(cell)) => totals.add(cell),
            _ => {}
        }
    }
}
