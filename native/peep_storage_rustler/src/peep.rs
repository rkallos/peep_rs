//! What Peep passes the NIFs, decoded into the values the other modules work
//! with, and the terms Peep gets back.

use crate::atoms;
use crate::error::StorageError;
use crate::ffi::{list_cell, term_as_f64, TupleElements};
use crate::measurement::Measurement;
use rustler::{Atom, Encoder, Env, NifMap, Term, TermType};

/// A metric Peep registers.
pub enum MetricDef {
    Counter,
    Sum,
    LastValue,
    /// Its finite buckets, each a boundary and an upper bound. Peep sorts them
    /// by boundary, with no repeated boundary or upper bound.
    Distribution(Vec<(f64, f64)>),
}

/// The metrics in `ids_to_metrics`, Peep's tuple of `Telemetry.Metrics`
/// structs, in metric id order.
pub fn metric_defs(ids_to_metrics: Term) -> Result<Vec<MetricDef>, StorageError> {
    TupleElements::new(ids_to_metrics)
        .ok_or(StorageError::BadArgument("ids_to_metrics must be a tuple"))?
        .iter()
        .map(metric_def)
        .collect()
}

fn metric_def(metric: Term) -> Result<MetricDef, StorageError> {
    let struct_name: Atom = metric
        .map_get(rustler::types::atom::__struct__())
        .map_err(|_| StorageError::BadArgument("metric must be a struct"))?
        .decode()
        .map_err(|_| StorageError::BadArgument("__struct__ must be an atom"))?;

    if struct_name == atoms::metric_counter() {
        Ok(MetricDef::Counter)
    } else if struct_name == atoms::metric_sum() {
        Ok(MetricDef::Sum)
    } else if struct_name == atoms::metric_last_value() {
        Ok(MetricDef::LastValue)
    } else if struct_name == atoms::metric_distribution() {
        let buckets = metric
            .map_get(atoms::peep_buckets())
            .map_err(|_| StorageError::BadArgument("Distribution metric must carry :peep_buckets"))?
            .decode()
            .map_err(|_| {
                StorageError::BadArgument(
                    ":peep_buckets must be a list of {boundary, upper_bound} tuples of floats",
                )
            })?;

        Ok(MetricDef::Distribution(buckets))
    } else {
        Err(StorageError::BadArgument("unrecognized metric struct"))
    }
}

/// An event's tags maps: `tag_results`, a tuple of them.
pub struct TagResults<'a>(TupleElements<'a>);

impl<'a> TagResults<'a> {
    #[inline]
    pub fn decode(tag_results: Term<'a>) -> Result<Self, StorageError> {
        TupleElements::new(tag_results)
            .map(TagResults)
            .ok_or(StorageError::BadArgument("tag_results must be a tuple"))
    }

    #[inline]
    pub fn get(&self, tag_idx: usize) -> Option<Term<'a>> {
        self.0.get(tag_idx)
    }
}

/// One sample of an event.
pub struct Sample<'a> {
    pub id: usize,
    pub value: Term<'a>,
    pub tag_idx: usize,
}

/// Calls `f` with each of an event's samples in `batch`, a list of
/// `{id, metric, value, tag_idx}` tuples, until `f` fails. `metric` is unused
/// here; it stays in the item shape because the ETS backends dispatch on it.
#[inline]
pub fn for_each_sample<'a>(
    mut batch: Term<'a>,
    mut f: impl FnMut(Sample<'a>) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    const BAD_ITEM: StorageError =
        StorageError::BadArgument("batch items must be {id, metric, value, tag_idx} tuples");

    while let Some((item, rest)) = list_cell(batch) {
        let [id, _metric, value, tag_idx] = TupleElements::new(item)
            .and_then(|item| item.all())
            .ok_or(BAD_ITEM)?;

        f(Sample {
            id: id.decode().map_err(|_| BAD_ITEM)?,
            value,
            tag_idx: tag_idx.decode().map_err(|_| BAD_ITEM)?,
        })?;
        batch = rest;
    }

    if batch.is_empty_list() {
        Ok(())
    } else {
        Err(StorageError::BadArgument("batch must be a list"))
    }
}

/// A sample's value as a measurement.
///
/// Tries each shape in turn rather than asking for the term's type first,
/// which only a rejected term needs.
#[inline]
pub fn measurement(value: Term) -> Result<Measurement, StorageError> {
    if let Ok(int) = value.decode() {
        return Ok(Measurement::Int(int));
    }
    if let Some(float) = term_as_f64(value) {
        return Ok(Measurement::Float(float));
    }

    Err(StorageError::BadMeasurement(match value.get_type() {
        TermType::Integer => "integer does not fit in 64 bits",
        _ => "measurement must be a number",
    }))
}

impl Encoder for Measurement {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        match self {
            Measurement::Int(i) => i.encode(env),
            Measurement::Float(f) => f.encode(env),
        }
    }
}

/// The metrics a scrape returns aggregates for: `ids_to_metrics`, the same
/// tuple Peep registered.
pub struct MetricTerms<'a>(TupleElements<'a>);

impl<'a> MetricTerms<'a> {
    pub fn decode(ids_to_metrics: Term<'a>) -> Result<Self, StorageError> {
        TupleElements::new(ids_to_metrics)
            .map(MetricTerms)
            .ok_or(StorageError::BadArgument("ids_to_metrics must be a tuple"))
    }

    /// In metric id order.
    pub fn iter(&self) -> impl Iterator<Item = Term<'a>> + '_ {
        self.0.iter()
    }
}

/// A scrape's result: a map from each metric with aggregates to its
/// aggregates map.
pub fn metrics_map<'a>(
    env: Env<'a>,
    metrics: &[Term<'a>],
    aggregates_maps: &[Term<'a>],
) -> Result<Term<'a>, StorageError> {
    Term::map_from_term_arrays(env, metrics, aggregates_maps)
        .map_err(|_| StorageError::MapBuildFailed("duplicate metric definitions"))
}

/// A metric's aggregates map: from each tags map to its aggregate.
pub fn aggregates_map<'a>(
    env: Env<'a>,
    tags: &[Term<'a>],
    values: &[Term<'a>],
) -> Result<Term<'a>, StorageError> {
    Term::map_from_term_arrays(env, tags, values)
        .map_err(|_| StorageError::MapBuildFailed("aggregates map"))
}

/// A distribution aggregate's value: a map from each bucket's upper bound in
/// bucket order, then `:infinity` for the overflow bucket, to its count, and
/// from `:sum` to the sum. One set of keys is shared by every aggregate of a
/// distribution.
pub struct BucketMaps<'a> {
    keys: Vec<Term<'a>>,
    values: Vec<Term<'a>>,
}

impl<'a> BucketMaps<'a> {
    pub fn new(env: Env<'a>, upper_bounds: &[f64]) -> Self {
        let mut keys: Vec<Term> = upper_bounds
            .iter()
            .map(|upper_bound| upper_bound.encode(env))
            .collect();
        keys.push(atoms::infinity().encode(env));
        keys.push(atoms::sum().encode(env));

        BucketMaps {
            values: Vec::with_capacity(keys.len()),
            keys,
        }
    }

    /// `counts` holds the overflow bucket's last.
    pub fn encode(
        &mut self,
        env: Env<'a>,
        counts: &[u64],
        sum: i64,
    ) -> Result<Term<'a>, StorageError> {
        self.values.clear();
        self.values
            .extend(counts.iter().map(|count| count.encode(env)));
        self.values.push(sum.encode(env));

        Term::map_from_term_arrays(env, &self.keys, &self.values)
            .map_err(|_| StorageError::MapBuildFailed("distribution bucket map"))
    }
}

/// The tags map patterns `prune_tags` removes the matches of: a list of maps.
pub fn patterns(patterns: Term) -> Result<Vec<Term>, StorageError> {
    let patterns: Vec<Term> = patterns
        .decode()
        .map_err(|_| StorageError::BadArgument("patterns must be a list"))?;

    if patterns.iter().any(|pattern| !pattern.is_map()) {
        return Err(StorageError::BadTagsMap);
    }
    Ok(patterns)
}

#[derive(NifMap)]
pub struct StorageSize {
    pub size: usize,
    pub memory: usize,
}

/// An error is raised as `{:peep_storage_error, reason, detail}`. Callers
/// match `reason`; `detail` is a diagnostic.
impl Encoder for StorageError {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        let reason = match self {
            StorageError::BadTagsMap => atoms::bad_tags_map(),
            StorageError::BadArgument(_) => atoms::bad_argument(),
            StorageError::BadMeasurement(_) => atoms::bad_measurement(),
            StorageError::MapBuildFailed(_) => atoms::map_build_failed(),
            StorageError::UnknownMetricId(_) => atoms::unknown_metric_id(),
            StorageError::BadTagIndex(_) => atoms::bad_tag_index(),
            StorageError::AlreadyRegistered => atoms::already_registered(),
            StorageError::NotRegistered => atoms::not_registered(),
        };

        (atoms::peep_storage_error(), reason, self.detail()).encode(env)
    }
}

impl From<StorageError> for rustler::Error {
    fn from(error: StorageError) -> Self {
        rustler::Error::RaiseTerm(Box::new(error))
    }
}
