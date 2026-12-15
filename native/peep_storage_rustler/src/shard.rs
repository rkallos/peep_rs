//! The storage's data, split by scheduler. A scheduler's shard is the rows of
//! the tags maps inserted on it, behind one lock:
//!
//! - An insert stores an event's samples through a `Batch`, which owns its
//!   scheduler's shard. One insert at a time stores into a shard, which is
//!   what lets it add to a tally without an atomic add. Owning a shard
//!   doesn't exclude its readers, so a scrape never holds up an insert into
//!   series that exist. A new tags map or series waits for the readers to
//!   leave.
//! - A prune owns a shard while it removes rows, so no insert stores into a
//!   row that is gone.
//! - A scrape and `storage_size` read a shard, so the rows they read stay
//!   where they are.

use crate::error::StorageError;
use crate::ffi::TupleElements;
use crate::owned::{Owned, Owner, Reader};
use crate::per_scheduler::PerScheduler;
use crate::rows::{RowPtr, Rows};
use crate::series::{Series, Stored};
use parking_lot::Mutex;
use rustler::Term;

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
    /// `tag_results` is the event's tuple of tags maps.
    #[inline]
    pub fn batch<'s, 'a>(&'s self, tag_results: Term<'a>) -> Result<Batch<'s, 'a>, StorageError> {
        let tags = TupleElements::new(tag_results)
            .ok_or(StorageError::BadArgument("tag_results must be a tuple"))?;

        Ok(Batch {
            rows: self.shards.current().own(),
            tags,
            resolved: [None; 8],
        })
    }

    /// Each scheduler's rows, locked for reading as the iterator reaches them.
    pub fn readers(&self) -> impl Iterator<Item = Reader<'_, Rows>> {
        self.shards.iter().map(|shard| shard.read())
    }

    /// Removes every tags map matching one of `patterns`, and every metric's
    /// series under it.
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

    /// The number of series, counting a series once per scheduler it is on,
    /// and the memory the shards take.
    pub fn size(&self) -> (usize, usize) {
        let mut size = 0;
        let mut memory = self.shards.memory();

        for rows in self.readers() {
            let (series, bytes) = rows.size();

            size += series;
            memory += bytes;
        }

        (size, memory)
    }
}

/// One event's samples being stored on one scheduler. Owns the scheduler's
/// shard until dropped.
pub struct Batch<'s, 'a> {
    rows: Owner<'s, Rows>,
    tags: TupleElements<'a>,
    /// An event's metrics usually share a tags map, so each `tag_idx` is
    /// resolved to its row once. A `tag_idx` past the end is resolved per
    /// sample.
    resolved: [Option<RowPtr>; 8],
}

impl Batch<'_, '_> {
    /// Stores a sample in the series of `metric` under the event's tags map
    /// at `tag_idx`: `apply` adds it to the series' value, or `make` builds
    /// the value of a new series from it.
    #[inline]
    pub fn upsert<V: Stored, S>(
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

        // SAFETY: this batch owns the shard, so only it changes the rows,
        // and it doesn't before the borrow ends.
        match unsafe { row.borrow() }.find(metric, hint) {
            // A metric's series all hold its type of value.
            Some(series) => {
                if let Some(value) = V::of(series) {
                    apply(value, sample);
                }
            }
            None => self.insert(metric, row, make(sample).into_series()),
        }
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn insert(&mut self, metric: usize, row: RowPtr, series: Series) {
        let moved = self.rows.with_mut(|rows| rows.push(row, metric, series));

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
