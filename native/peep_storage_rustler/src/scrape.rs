//! `get_all_metrics`: every scheduler's rows merged by tags map, and encoded
//! as Erlang maps of each metric's series.

use crate::error::StorageError;
use crate::metrics::{Merged, Metrics, SeriesEncoder};
use crate::rows::RowRef;
use crate::shard::Shards;
use crate::tags::TagsKey;
use hashbrown::HashTable;
use rustler::{Env, Term};

/// A tags map's series merged across schedulers.
struct MergedRow {
    /// The tags map, copied into the scrape's environment.
    key: TagsKey,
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
        let tags = row.key.term(env);

        for (metric, value) in &row.series {
            let (Some(kind), Some((keys, values)), Some(encoder)) = (
                kinds.get(*metric),
                series.get_mut(*metric),
                encoders.get_mut(*metric),
            ) else {
                continue;
            };
            let encoder = encoder.get_or_insert_with(|| kind.encoder(env));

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
fn merge(env: Env, shards: &Shards) -> HashTable<MergedRow> {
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
            let hash = row.key().hash();
            let into = match merged.find_mut(hash, |seen| seen.key == *row.key()) {
                Some(seen) => seen,
                None => merged
                    .insert_unique(
                        hash,
                        MergedRow {
                            key: rows.copy(env, row.key()),
                            series: Vec::with_capacity(samples.len()),
                        },
                        |seen| seen.key.hash(),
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
