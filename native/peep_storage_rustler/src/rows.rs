//! One scheduler's aggregates, by tags map.
//!
//! A row holds a tags map and the aggregate of every metric that has a sample
//! under it, in one block of memory: a header, the aggregates, then the tags
//! map's `Flat` key. So finding an aggregate reads the table of rows and then
//! one block. An event's metrics mostly share a tags map, so its samples land
//! in one row, next to each other, and pruning a tags map drops its row.
//!
//! The rows are part of their scheduler's shard, whose lock guards them.

use crate::aggregate::Aggregate;
use crate::flat::Flat;
use crate::heap_size::HeapSize;
use crate::tags::{StoredTags, TagsTo};
use crate::term_store::TermStore;
use hashbrown::{DefaultHashBuilder, HashTable};
use rustler::types::map::MapIterator;
use rustler::{Env, Term};
use std::alloc::{alloc, dealloc, handle_alloc_error, realloc, Layout};
use std::hash::{BuildHasher, Hasher};
use std::marker::PhantomData;
use std::mem::{align_of, size_of, size_of_val};
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

struct Entry {
    /// The metric's id.
    metric: usize,
    aggregate: Aggregate,
}

/// What a row's block starts with. `capacity` entries follow it, the first
/// `len` of them in use, and then `flat` words.
#[repr(C)]
struct Header {
    /// The tags map, in the rows' store, and its hash, which a scrape merges
    /// the schedulers' rows by.
    tags: StoredTags,
    len: u32,
    capacity: u32,
    /// The words of the tags map's `Flat` key, or none if it has no such key.
    flat: u8,
    /// Set by a prune while it reads the rows, for `Rows::remove_doomed`.
    doomed: AtomicBool,
}

/// Where a row's block is. A block moves when its row outgrows it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RowPtr(NonNull<Header>);

impl RowPtr {
    fn layout(capacity: usize, flat: usize) -> Layout {
        let size = size_of::<Header>() + capacity * size_of::<Entry>() + flat * size_of::<u64>();

        // SAFETY: the alignment is a power of two, and a `u32` of entries
        // and a `u8` of words come to far less than `isize::MAX` bytes.
        unsafe { Layout::from_size_align_unchecked(size, align_of::<Header>()) }
    }

    /// The first entry. A `Header`'s size is a multiple of an `Entry`'s
    /// alignment, and an `Entry`'s of a word's.
    fn entries(self) -> *mut Entry {
        // SAFETY: a block is at least a header long.
        unsafe { self.0.as_ptr().add(1).cast() }
    }

    /// The first word of the `Flat` key of a block of `capacity` entries.
    ///
    /// # Safety
    ///
    /// The block has room for `capacity` entries.
    unsafe fn flat(self, capacity: usize) -> *mut u64 {
        self.entries().add(capacity).cast()
    }

    /// Reads the row.
    ///
    /// # Safety
    ///
    /// The row must stay in its block, unfreed and gaining no entry, for
    /// `'a`: while its `Rows` are borrowed, or for an owner of their shard,
    /// until it next changes them.
    #[inline]
    pub unsafe fn borrow<'a>(self) -> RowRef<'a> {
        RowRef {
            ptr: self,
            rows: PhantomData,
        }
    }
}

/// A row, borrowed from its `Rows`.
#[derive(Clone, Copy)]
pub struct RowRef<'a> {
    ptr: RowPtr,
    rows: PhantomData<&'a Rows>,
}

impl<'a> RowRef<'a> {
    #[inline]
    fn header(self) -> &'a Header {
        // SAFETY: `RowPtr::borrow`'s caller keeps the block alive for 'a.
        unsafe { self.ptr.0.as_ref() }
    }

    /// Where the row's block is.
    fn address(self) -> usize {
        self.ptr.0.as_ptr() as usize
    }

    fn tags(self) -> &'a StoredTags {
        &self.header().tags
    }

    #[inline]
    fn entries(self) -> &'a [Entry] {
        // SAFETY: the block's first `len` entries are initialized.
        unsafe { std::slice::from_raw_parts(self.ptr.entries(), self.header().len as usize) }
    }

    fn flat(self) -> &'a [u64] {
        let header = self.header();

        // SAFETY: `flat` words follow the block's `capacity` entries.
        unsafe {
            std::slice::from_raw_parts(
                self.ptr.flat(header.capacity as usize),
                header.flat as usize,
            )
        }
    }

    /// The aggregate of `metric`. `hint` is where the metric's aggregate was
    /// in the last row asked for it, which is where it is in most rows.
    #[inline]
    pub fn find(self, metric: usize, hint: &AtomicU32) -> Option<&'a Aggregate> {
        let entries = self.entries();

        match entries.get(hint.load(Ordering::Relaxed) as usize) {
            Some(entry) if entry.metric == metric => Some(&entry.aggregate),
            _ => Self::search(entries, metric, hint),
        }
    }

    #[cold]
    fn search(entries: &'a [Entry], metric: usize, hint: &AtomicU32) -> Option<&'a Aggregate> {
        let at = entries.iter().position(|entry| entry.metric == metric)?;

        hint.store(at as u32, Ordering::Relaxed);
        Some(&entries[at].aggregate)
    }

    /// Each of the row's aggregates, with its metric's id.
    fn aggregates(self) -> impl ExactSizeIterator<Item = (usize, &'a Aggregate)> {
        self.entries()
            .iter()
            .map(|entry| (entry.metric, &entry.aggregate))
    }
}

/// A row's block, which is freed with this.
struct Row(RowPtr);

// SAFETY: a `Row` owns its block as a `Box` would, and what the block holds
// is `Send` and `Sync`.
unsafe impl Send for Row {}
unsafe impl Sync for Row {}

impl Row {
    /// A row of no aggregates, with room for one.
    fn new(tags: StoredTags, flat: &[u64]) -> Self {
        let layout = RowPtr::layout(1, flat.len());

        // SAFETY: the layout is at least a header's. The block is written
        // before it is read: its header here, and an entry as `len` counts it.
        unsafe {
            let Some(block) = NonNull::new(alloc(layout).cast::<Header>()) else {
                handle_alloc_error(layout)
            };
            block.as_ptr().write(Header {
                tags,
                len: 0,
                capacity: 1,
                flat: flat.len() as u8,
                doomed: AtomicBool::new(false),
            });

            let row = RowPtr(block);
            ptr::copy_nonoverlapping(flat.as_ptr(), row.flat(1), flat.len());
            Row(row)
        }
    }

    fn get(&self) -> RowRef<'_> {
        // SAFETY: `&self` keeps the block from moving and from being freed.
        unsafe { self.0.borrow() }
    }

    fn push(&mut self, entry: Entry) {
        let (len, capacity) = {
            let header = self.get().header();
            (header.len as usize, header.capacity as usize)
        };
        if len == capacity {
            self.grow(2 * capacity);
        }

        // SAFETY: there is room for an entry past the `len` in use, and
        // `&mut self` means no one else reads the block.
        unsafe {
            self.0.entries().add(len).write(entry);
            self.0 .0.as_mut().len += 1;
        }
    }

    /// Moves the row into a block with room for `capacity` entries.
    fn grow(&mut self, capacity: usize) {
        let header = self.get().header();
        let (old, flat) = (header.capacity as usize, header.flat as usize);
        let layout = RowPtr::layout(old, flat);
        let grown = RowPtr::layout(capacity, flat);

        // SAFETY: the block was allocated with `layout`. `realloc` keeps
        // what it held, so the `Flat` key is where the smaller block had it,
        // and is moved to follow the entries' new room.
        unsafe {
            let block = realloc(self.0 .0.as_ptr().cast(), layout, grown.size());
            let Some(block) = NonNull::new(block.cast::<Header>()) else {
                handle_alloc_error(grown)
            };

            self.0 = RowPtr(block);
            ptr::copy(self.0.flat(old), self.0.flat(capacity), flat);
            self.0 .0.as_mut().capacity = capacity as u32;
        }
    }

    fn tags_mut(&mut self) -> &mut StoredTags {
        // SAFETY: `&mut self` means no one else reads the block.
        unsafe { &mut self.0 .0.as_mut().tags }
    }
}

impl Drop for Row {
    fn drop(&mut self) {
        let header = self.get().header();
        let (len, capacity, flat) = (header.len, header.capacity, header.flat);

        // SAFETY: the first `len` entries are initialized, nothing reads the
        // block once its row is dropped, and it was allocated with this layout.
        unsafe {
            ptr::drop_in_place(ptr::slice_from_raw_parts_mut(
                self.0.entries(),
                len as usize,
            ));
            dealloc(
                self.0 .0.as_ptr().cast(),
                RowPtr::layout(capacity as usize, flat as usize),
            );
        }
    }
}

/// A tags map `Rows::find` did not find, for `Rows::insert`.
pub struct Absent(Probe);

/// What finding a tags map took.
enum Probe {
    /// The map's `Flat` key, and the key's hash.
    Flat(Flat, u64),
    /// The map's hash.
    Deep(u64),
}

/// The rows of the tags maps inserted on one scheduler.
pub struct Rows {
    /// A row with a `Flat` key is found by the key's hash, and any other by
    /// its tags map's.
    table: HashTable<Row>,
    hasher: DefaultHashBuilder,
    /// Holds the rows' tags maps.
    store: TermStore,
    /// By metric id, for `RowRef::find`.
    hints: Box<[AtomicU32]>,
    /// The number of aggregates in the rows.
    aggregates: usize,
}

impl Rows {
    /// The rows of a scheduler, for `metrics` metrics.
    pub fn new(metrics: usize) -> Self {
        Rows {
            table: HashTable::new(),
            hasher: DefaultHashBuilder::default(),
            store: TermStore::new(),
            hints: (0..metrics).map(|_| AtomicU32::new(0)).collect(),
            aggregates: 0,
        }
    }

    /// In one write, where a write per word has the hasher buffer each.
    #[inline]
    fn hash_flat(hasher: &DefaultHashBuilder, flat: &[u64]) -> u64 {
        // SAFETY: any word is eight bytes.
        let bytes = unsafe { std::slice::from_raw_parts(flat.as_ptr().cast(), 8 * flat.len()) };
        let mut state = hasher.build_hasher();

        state.write(bytes);
        state.finish()
    }

    /// The hash a row is found by.
    fn hash(hasher: &DefaultHashBuilder, row: RowRef) -> u64 {
        match row.flat() {
            [] => row.tags().hash(),
            flat => Self::hash_flat(hasher, flat),
        }
    }

    /// The row of the tags map `tags`.
    #[inline]
    pub fn find(&self, tags: Term) -> Result<RowPtr, Absent> {
        let mut flat = Flat::default();

        if flat.read(tags) {
            let words = flat.used();
            let hash = Self::hash_flat(&self.hasher, words);

            // A word at a time, as `Flat::read` wrote them.
            return match self
                .table
                .find(hash, |row| row.get().flat().iter().eq(words))
            {
                Some(row) => Ok(row.0),
                None => Err(Absent(Probe::Flat(flat, hash))),
            };
        }

        let hash = tags.hash_internal(0);
        let found = self.table.find(hash, |row| {
            let row = row.get();
            row.flat().is_empty() && row.tags().matches(tags)
        });

        match found {
            Some(row) => Ok(row.0),
            None => Err(Absent(Probe::Deep(hash))),
        }
    }

    /// Adds the row of a tags map that `find` did not find.
    pub fn insert(&mut self, absent: Absent, tags: Term) -> RowPtr {
        let (row, hash) = match &absent.0 {
            Probe::Flat(flat, hash) => {
                // A scrape merges the schedulers' tags maps by their hashes.
                let stored = StoredTags::new(&mut self.store, tags.hash_internal(0), tags);
                (Row::new(stored, flat.used()), *hash)
            }
            Probe::Deep(hash) => {
                let stored = StoredTags::new(&mut self.store, *hash, tags);
                (Row::new(stored, &[]), *hash)
            }
        };
        let ptr = row.0;

        self.table
            .insert_unique(hash, row, |row| Self::hash(&self.hasher, row.get()));
        ptr
    }

    /// Where `metric`'s aggregate was in the last row asked for it.
    #[inline]
    pub fn hint(&self, metric: usize) -> Option<&AtomicU32> {
        self.hints.get(metric)
    }

    /// Adds an aggregate that `RowRef::find` did not find to `row`, one of
    /// these rows. Returns where the row is afterwards.
    pub fn push(&mut self, row: RowPtr, metric: usize, aggregate: Aggregate) -> RowPtr {
        // SAFETY: `&mut self` keeps the row where it is until it is pushed to.
        let hash = Self::hash(&self.hasher, unsafe { row.borrow() });
        let Some(owner) = self.table.find_mut(hash, |candidate| candidate.0 == row) else {
            return row;
        };

        if let Some(hint) = self.hints.get(metric) {
            hint.store(owner.get().header().len, Ordering::Relaxed);
        }
        owner.push(Entry { metric, aggregate });
        self.aggregates += 1;
        owner.0
    }

    fn iter(&self) -> impl Iterator<Item = RowRef<'_>> {
        self.table.iter().map(Row::get)
    }

    /// Gathers the rows' aggregates into `merged`, under their tags maps and
    /// each with its metric's id: `first` makes the merged value from the
    /// first aggregate of a metric under a tags map, and `add` adds each
    /// other one to it.
    pub fn merge_into<'a, M>(
        &self,
        env: Env<'a>,
        merged: &mut TagsTo<'a, Vec<(usize, M)>>,
        first: impl Fn(&Aggregate) -> M,
        add: impl Fn(&mut M, &Aggregate),
    ) {
        // Blocks are read in the order they lie in memory, not the order
        // their hashes put them in.
        let mut in_order: Vec<RowRef> = self.iter().collect();
        in_order.sort_unstable_by_key(|row| row.address());

        for row in in_order {
            let aggregates = row.aggregates();
            if aggregates.len() == 0 {
                continue;
            }

            let into = merged.entry(env, &self.store, row.tags(), || {
                Vec::with_capacity(aggregates.len())
            });

            for (metric, aggregate) in aggregates {
                match into.iter_mut().find(|(seen, _)| *seen == metric) {
                    Some((_, merged)) => add(merged, aggregate),
                    None => into.push((metric, first(aggregate))),
                }
            }
        }
    }

    /// Dooms the rows whose tags maps match one of `patterns`, and returns
    /// whether there are any. Copies each tags map into the patterns'
    /// environment to match it.
    pub fn doom(&self, patterns: &[Term]) -> bool {
        let Some(env) = patterns.first().map(|pattern| pattern.get_env()) else {
            return false;
        };
        let mut any = false;

        for row in self.iter() {
            let tags = row.tags().copy(&self.store, env);
            let matches = patterns.iter().any(|pattern| {
                MapIterator::new(*pattern).is_some_and(|mut pairs| {
                    pairs.all(|(name, value)| tags.map_get(name).is_ok_and(|found| found == value))
                })
            });

            if matches {
                row.header().doomed.store(true, Ordering::Relaxed);
                any = true;
            }
        }
        any
    }

    /// Drops the doomed rows.
    ///
    /// The store has no per-term free, so reclaiming their tags maps means
    /// copying the survivors' into a fresh store and dropping the old.
    pub fn remove_doomed(&mut self) {
        let mut removed = 0;
        self.table.retain(|row| {
            let header = row.get().header();
            let doomed = header.doomed.load(Ordering::Relaxed);

            if doomed {
                removed += header.len as usize;
            }
            !doomed
        });
        self.aggregates -= removed;

        let mut store = TermStore::new();
        for row in self.table.iter_mut() {
            row.tags_mut().move_to(&mut store);
        }
        self.store = store;
    }

    /// The number of aggregates in the rows.
    pub fn aggregate_count(&self) -> usize {
        self.aggregates
    }
}

impl HeapSize for Rows {
    /// Counted per row and per aggregate rather than by what is allocated, so
    /// that every new aggregate adds to it.
    fn heap_size(&self) -> usize {
        let rows = self.iter().map(|row| {
            let entries = row.entries();
            let owned: usize = entries
                .iter()
                .map(|entry| entry.aggregate.heap_size())
                .sum();

            // A table entry and its control byte, then the block.
            (size_of::<Row>() + 1)
                + (size_of::<Header>() + size_of_val(entries) + size_of_val(row.flat()))
                + owned
        });

        size_of_val(&*self.hints) + self.store.heap_size() + rows.sum::<usize>()
    }
}
