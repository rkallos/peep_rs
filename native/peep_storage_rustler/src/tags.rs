//! Tags maps as keys: a tags map's hash and its term, stored with a
//! scheduler's rows or copied into a NIF call's environment.

use crate::ffi::terms_identical;
use crate::term_store::TermStore;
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
    pub fn copy<'a>(&self, store: &TermStore, env: Env<'a>) -> CopiedTags<'a> {
        CopiedTags {
            hash: self.hash,
            term: store.copy_out(env, self.term),
        }
    }

    /// Moves the tags map from the store it is in into `store`.
    pub fn move_to(&mut self, store: &mut TermStore) {
        self.term = store.store(self.term);
    }

    /// The size of the tags map in `store`, which it is in.
    pub fn size(&self, store: &TermStore) -> usize {
        store.size_of(self.term)
    }
}

/// A tags map copied into a NIF call's environment, and its hash.
#[derive(Clone, Copy)]
pub struct CopiedTags<'a> {
    hash: u64,
    term: Term<'a>,
}

impl<'a> CopiedTags<'a> {
    pub fn hash(&self) -> u64 {
        self.hash
    }

    pub fn term(&self) -> Term<'a> {
        self.term
    }
}
