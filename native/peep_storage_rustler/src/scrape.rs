//! `get_all_metrics`: every scheduler's rows merged by tags map, and encoded
//! as Erlang maps of each metric's series.

use crate::distribution::{self, Totals};
use crate::error::StorageError;
use crate::measurement::Measurement;
use crate::metrics::{Kind, Metrics};
use crate::rows::RowRef;
use crate::series::Sample;
use crate::shard::Shards;
use crate::tags::CopiedTags;
use hashbrown::HashTable;
use rustler::{Encoder as _, Env, Term};
use std::time::Instant;

/// A tags map's series merged across schedulers.
struct MergedRow<'a> {
    /// The tags map, copied into the scrape's environment.
    tags: CopiedTags<'a>,
    /// Each series, with its metric's id.
    series: Vec<(usize, Merged)>,
}

/// A map from each metric in `metric_terms` with at least one series to its
/// series. `metric_terms` are the metrics Peep registered, in the same order.
pub fn get_all_metrics<'a>(
    env: Env<'a>,
    shards: &Shards,
    metrics: &Metrics,
    metric_terms: &[Term<'a>],
) -> Result<Term<'a>, StorageError> {
    let merged = merge(env, shards);

    // Each metric's tags maps and the values of its series under them.
    let mut series: Vec<(Vec<Term>, Vec<Term>)> =
        (0..metrics.len()).map(|_| Default::default()).collect();
    let mut encoders: Vec<Option<SeriesEncoder>> = (0..metrics.len()).map(|_| None).collect();
    let kinds: Vec<_> = metrics.kinds().collect();

    for row in &merged {
        let tags = row.tags.term();

        for (metric, value) in &row.series {
            let (Some(kind), Some((keys, values)), Some(encoder)) = (
                kinds.get(*metric),
                series.get_mut(*metric),
                encoders.get_mut(*metric),
            ) else {
                continue;
            };
            let encoder = encoder.get_or_insert_with(|| SeriesEncoder::new(env, kind));

            keys.push(tags);
            values.push(encoder.encode(env, value)?);
        }
    }

    let mut keys = Vec::new();
    let mut values = Vec::new();

    for (metric_term, (tags, series)) in metric_terms.iter().zip(&series) {
        if !tags.is_empty() {
            keys.push(*metric_term);
            values.push(
                Term::map_from_term_arrays(env, tags, series)
                    .map_err(|_| StorageError::MapBuildFailed("series map"))?,
            );
        }
    }

    Term::map_from_term_arrays(env, &keys, &values)
        .map_err(|_| StorageError::MapBuildFailed("duplicate metric definitions"))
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
            let samples = row.samples();
            if samples.len() == 0 {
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
                            series: Vec::with_capacity(samples.len()),
                        },
                        |seen| seen.tags.hash(),
                    )
                    .into_mut(),
            };

            for (metric, sample) in samples {
                match into.series.iter_mut().find(|(seen, _)| *seen == metric) {
                    Some((_, value)) => value.add(sample),
                    None => into.series.push((metric, Merged::new(sample))),
                }
            }
        }
    }

    merged
}

/// A series' value merged across schedulers.
enum Merged {
    Count(i64),
    LastValue((Instant, Measurement)),
    Distribution(Totals),
}

impl Merged {
    fn new(sample: Sample) -> Self {
        match sample {
            Sample::Count(count) => Merged::Count(count),
            Sample::LastValue(last) => Merged::LastValue(last),
            Sample::Distribution(cell) => Merged::Distribution(Totals::new(cell)),
        }
    }

    /// Counts and sums add, and the newer last value wins. A metric's samples
    /// are all of one kind, so mismatched kinds don't occur.
    fn add(&mut self, sample: Sample) {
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

struct SeriesEncoder<'a> {
    buckets: Option<distribution::Encoder<'a>>,
}

impl<'a> SeriesEncoder<'a> {
    /// Encodes a metric's merged series. A distribution's encoder makes its
    /// bucket keys in `env` up front, to share them across series.
    fn new(env: Env<'a>, kind: &Kind) -> Self {
        SeriesEncoder {
            buckets: kind
                .layout()
                .map(|layout| distribution::Encoder::new(env, layout)),
        }
    }

    fn encode(&mut self, env: Env<'a>, merged: &Merged) -> Result<Term<'a>, StorageError> {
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
