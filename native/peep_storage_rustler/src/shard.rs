//! The storage's data, split by scheduler. A scheduler's shard is the rows of
//! the tags maps inserted on it, behind one lock:
//!
//! - An insert stores an event's samples through an `EventWriter`, which
//!   owns its scheduler's shard. One insert at a time stores into a shard,
//!   which is what lets it add to a tally without an atomic add. Owning a
//!   shard doesn't exclude its readers, so a scrape never holds up an insert
//!   into aggregates that exist. A new tags map or aggregate waits for the
//!   readers to leave.
//! - A prune owns a shard while it removes rows, so no insert stores into a
//!   row that is gone.
//! - A scrape and `storage_size` read a shard, so the rows they read stay
//!   where they are.

use crate::aggregate::{Aggregate, AggregateType};
use crate::error::StorageError;
use crate::heap_size::HeapSize;
use crate::owned::{Owned, Owner};
use crate::peep::TagResults;
use crate::per_scheduler::PerScheduler;
use crate::rows::{RowPtr, Rows};
use crate::tags::TagsTo;
use parking_lot::Mutex;
use rustler::{Env, Term};

pub struct Shards {
    shards: PerScheduler<Owned<Rows>>,
    /// Held by a prune, so that the rows it dooms are its own to remove.
    pruning: Mutex<()>,
}

impl Shards {
    /// A shard per scheduler, for `metrics` metrics.
    pub fn new(metrics: usize) -> Self {
        Shards {
            shards: PerScheduler::new(|| Owned::new(Rows::new(metrics))),
            pruning: Mutex::new(()),
        }
    }

    /// Starts storing one event's samples on the calling scheduler.
    #[inline]
    pub fn writer<'s, 'a>(&'s self, tags: TagResults<'a>) -> EventWriter<'s, 'a> {
        EventWriter {
            rows: self.shards.current().own(),
            tags,
            resolved: [None; 8],
        }
    }

    /// Every scheduler's aggregates, gathered under their tags maps and each
    /// with its metric's id: `first` makes the merged value from the first
    /// aggregate of a metric under a tags map, and `add` adds each other one
    /// to it. A shard is read under its lock, one shard at a time.
    pub fn merge<'a, M>(
        &self,
        env: Env<'a>,
        first: impl Fn(&Aggregate) -> M,
        add: impl Fn(&mut M, &Aggregate),
    ) -> TagsTo<'a, Vec<(usize, M)>> {
        let mut merged = TagsTo::default();

        for shard in self.shards.iter() {
            shard.read().merge_into(env, &mut merged, &first, &add);
        }
        merged
    }

    /// Removes every tags map matching one of `patterns`, and every metric's
    /// aggregate under it.
    ///
    /// Matching only reads a shard, so one with no match never blocks
    /// inserts.
    pub fn prune(&self, patterns: &[Term]) {
        let _pruning = self.pruning.lock();

        for shard in self.shards.iter() {
            if shard.read().doom(patterns) {
                shard.own().with_mut(Rows::remove_doomed);
            }
        }
    }

    /// The number of aggregates, counting an aggregate once per scheduler it
    /// is on.
    pub fn aggregate_count(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.read().aggregate_count())
            .sum()
    }
}

impl HeapSize for Shards {
    fn heap_size(&self) -> usize {
        self.shards.heap_size()
    }
}

/// One event's samples being stored on one scheduler. Owns the scheduler's
/// shard until dropped.
pub struct EventWriter<'s, 'a> {
    rows: Owner<'s, Rows>,
    tags: TagResults<'a>,
    /// An event's metrics usually share a tags map, so each `tag_idx` is
    /// resolved to its row once. A `tag_idx` past the end is resolved per
    /// sample.
    resolved: [Option<RowPtr>; 8],
}

impl EventWriter<'_, '_> {
    /// Stores a sample in the aggregate of `metric` under the event's tags
    /// map at `tag_idx`: `apply` adds it to the aggregate, or `make` builds a
    /// new aggregate from it.
    #[inline]
    pub fn upsert<V: AggregateType, S>(
        &mut self,
        metric: usize,
        tag_idx: usize,
        sample: S,
        make: impl FnOnce(S) -> V,
        apply: impl FnOnce(&V, S),
    ) -> Result<(), StorageError> {
        let row = self.row(tag_idx)?;
        let Some(hint) = self.rows.hint(metric) else {
            return Err(StorageError::UnknownMetricId(metric));
        };

        // SAFETY: this writer owns the shard, so only it changes the rows,
        // and it doesn't before the borrow ends.
        match unsafe { row.borrow() }.find(metric, hint) {
            // A metric's aggregates are all of its type.
            Some(aggregate) => {
                if let Some(value) = V::of(aggregate) {
                    apply(value, sample);
                }
            }
            None => self.insert(metric, row, make(sample).into_aggregate()),
        }
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn insert(&mut self, metric: usize, row: RowPtr, aggregate: Aggregate) {
        let moved = self.rows.with_mut(|rows| rows.push(row, metric, aggregate));

        for resolved in &mut self.resolved {
            if *resolved == Some(row) {
                *resolved = Some(moved);
            }
        }
    }

    /// The row of the event's tags map at `tag_idx`, added if it is new.
    #[inline]
    fn row(&mut self, tag_idx: usize) -> Result<RowPtr, StorageError> {
        match self.resolved.get(tag_idx) {
            Some(Some(row)) => Ok(*row),
            _ => self.resolve(tag_idx),
        }
    }

    /// Kept out of line, so a resolved row doesn't pay for finding one.
    #[inline(never)]
    fn resolve(&mut self, tag_idx: usize) -> Result<RowPtr, StorageError> {
        let tags = self
            .tags
            .get(tag_idx)
            .ok_or(StorageError::BadTagIndex(tag_idx))?;

        let row = match self.rows.find(tags) {
            Ok(row) => row,
            Err(absent) => self.rows.with_mut(|rows| rows.insert(absent, tags)),
        };

        if let Some(resolved) = self.resolved.get_mut(tag_idx) {
            *resolved = Some(row);
        }
        Ok(row)
    }
}
