//! Tags maps as keys: a tags map's hash and its term, stored with a
//! scheduler's rows or copied into a NIF call's environment, and the map that
//! gathers every scheduler's values under the copies.

use crate::ffi::terms_identical;
use crate::term_store::TermStore;
use hashbrown::HashTable;
use rustler::sys::ErlNifTerm;
use rustler::{Env, Term};

/// A tags map in a term store, and its hash. It has no term to hand out:
/// what keeps the store lends it, and copies it to read it.
pub struct StoredTags {
    hash: u64,
    term: ErlNifTerm,
}

impl StoredTags {
    /// Stores `tags`, whose hash is `hash`, in `store`.
    pub fn new(store: &mut TermStore, hash: u64, tags: Term) -> Self {
        StoredTags {
            hash,
            term: store.store(tags.as_c_arg()),
        }
    }

    pub fn hash(&self) -> u64 {
        self.hash
    }

    /// Whether `tags` is this tags map.
    pub fn matches(&self, tags: Term) -> bool {
        terms_identical(self.term, tags.as_c_arg())
    }

    /// Copies the tags map from `store`, which it is in, into `env`.
    pub fn copy<'a>(&self, store: &TermStore, env: Env<'a>) -> Term<'a> {
        store.copy_out(env, self.term)
    }

    /// Moves the tags map from the store it is in into `store`.
    pub fn move_to(&mut self, store: &mut TermStore) {
        self.term = store.store(self.term);
    }
}

/// A tags map copied into a NIF call's environment, and its hash.
struct CopiedTags<'a> {
    hash: u64,
    term: Term<'a>,
}

/// A map from tags maps, copied into a NIF call's environment, to `V`s. It
/// gathers the values of the same tags maps from every scheduler's store.
pub struct TagsTo<'a, V>(HashTable<(CopiedTags<'a>, V)>);

impl<'a, V> TagsTo<'a, V> {
    pub fn iter(&self) -> impl Iterator<Item = (Term<'a>, &V)> {
        self.0.iter().map(|(tags, value)| (tags.term, value))
    }

    /// The value under `tags`, which are in `store`. A tags map met for the
    /// first time is copied into `env`, and `new` makes its value.
    pub fn entry(
        &mut self,
        env: Env<'a>,
        store: &TermStore,
        tags: &StoredTags,
        new: impl FnOnce() -> V,
    ) -> &mut V {
        let entry = self
            .0
            .entry(
                tags.hash,
                |(seen, _)| tags.matches(seen.term),
                |(seen, _)| seen.hash,
            )
            .or_insert_with(|| {
                let copy = CopiedTags {
                    hash: tags.hash,
                    term: tags.copy(store, env),
                };
                (copy, new())
            });

        &mut entry.into_mut().1
    }
}

impl<V> Default for TagsTo<'_, V> {
    fn default() -> Self {
        TagsTo(HashTable::new())
    }
}
