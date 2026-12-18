//! The registered metrics.

use crate::distribution::{Bounds, BoundsBuilder, Buckets};
use crate::error::StorageError;
use crate::heap_size::HeapSize;
use crate::peep::MetricDef;
use std::mem::size_of;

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

    /// The metric with Peep's metric id `id`.
    #[inline]
    pub fn kind(&self, id: usize) -> Option<&Kind> {
        self.kinds.get(id)
    }

    pub fn kinds(&self) -> impl Iterator<Item = &Kind> {
        self.kinds.iter()
    }

    pub fn len(&self) -> usize {
        self.kinds.len()
    }

    /// Every distribution's buckets, which a distribution's `Buckets` are among.
    #[inline]
    pub fn bounds(&self) -> &Bounds {
        &self.bounds
    }

    /// The upper bounds of a distribution's buckets.
    pub fn upper_bounds(&self, buckets: Buckets) -> &[f64] {
        self.bounds.upper_bounds(buckets)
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
            MetricDef::Distribution(buckets) => Kind::Distribution(
                bounds
                    .add(buckets)
                    .ok_or(StorageError::BadArgument("too many distribution buckets"))?,
            ),
        })
    }
}
