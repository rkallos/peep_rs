//! Tags maps as keys: a tags map's hash and its term, stored with a
//! scheduler's rows or copied into a NIF call's environment, and the words a
//! small one is flattened into, which find it faster than its term does.

use crate::ffi::{map_pairs, term_bits, terms_identical};
use crate::term_store::TermStore;
use rustler::sys::ErlNifTerm;
use rustler::{Binary, Env, Term};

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

/// The most pairs of a tags map that has a `Flat` key.
const FLAT_PAIRS: usize = 4;

/// The longest binary value of a tags map that has a `Flat` key, in words.
const FLAT_BINARY_WORDS: usize = 2;

/// The words of the largest `Flat` key: its header, then each pair's key and
/// value.
const FLAT_WORDS: usize = 1 + FLAT_PAIRS * (1 + FLAT_BINARY_WORDS);

const FLAT_ATOM: u64 = 1;
const FLAT_INTEGER: u64 = 2;
/// Plus the binary's size.
const FLAT_BINARY: u64 = 3;

/// A tags map of at most `FLAT_PAIRS` atom keys whose values are atoms,
/// integers that fit in 64 bits or binaries of at most `FLAT_BINARY_WORDS`
/// words, which is what most tags maps are, flattened into words: a header,
/// then each pair's key and value in the map's iteration order. The header
/// holds the number of pairs and each value's kind, so two such maps are
/// identical exactly when their words are equal, and one is found by its
/// words. That takes a few short calls into ERTS, where `enif_hash` and
/// `enif_is_identical` on the map take longer than the rest of an insert.
#[derive(Clone, Copy)]
pub struct Flat {
    /// The header's lowest byte is the number of pairs, the next ones are
    /// each value's kind, and its highest is the number of words in use.
    words: [u64; FLAT_WORDS],
}

impl Flat {
    pub fn empty() -> Self {
        Flat {
            words: [0; FLAT_WORDS],
        }
    }

    /// Flattens `tags` into `self`, if it is a map that has a `Flat` key.
    ///
    /// In place, and then hashed and compared a word at a time: a copy or a
    /// comparison wider than the words just written stalls on store
    /// forwarding, which costs more than the lookup.
    #[inline]
    pub fn read(&mut self, tags: Term) -> bool {
        let Ok(pairs) = tags.map_size() else {
            return false;
        };
        if pairs > FLAT_PAIRS {
            return false;
        }

        let words = &mut self.words;
        let mut used = 1;
        let mut header = pairs as u64;

        let flat = pairs == 0
            || map_pairs(tags, pairs, |index, name, value| {
                // Most values are integers, then atoms.
                let (kind, value, len) = if let Ok(integer) = value.decode::<i64>() {
                    (FLAT_INTEGER, [integer as u64, 0], 1)
                } else if value.is_atom() {
                    (FLAT_ATOM, [term_bits(value.as_c_arg()), 0], 1)
                } else {
                    match Binary::from_term(value) {
                        Ok(binary) if binary.len() <= 8 * FLAT_BINARY_WORDS => (
                            FLAT_BINARY + binary.len() as u64,
                            binary_words(binary.as_slice()),
                            binary.len().div_ceil(8),
                        ),
                        _ => return false,
                    }
                };

                words[used] = term_bits(name.as_c_arg());
                // The second word is overwritten or left unused when the
                // value takes one.
                words[used + 1] = value[0];
                words[used + 2] = value[1];
                used += 1 + len;
                header |= kind << (8 * (index + 1));
                name.is_atom()
            });

        words[0] = header | (used as u64) << 56;
        flat
    }

    pub fn used(&self) -> &[u64] {
        let used = (self.words[0] >> 56) as usize;
        &self.words[..used.min(FLAT_WORDS)]
    }
}

/// A binary's bytes as words, padded with zeros.
fn binary_words(bytes: &[u8]) -> [u64; FLAT_BINARY_WORDS] {
    let mut words = [0; FLAT_BINARY_WORDS];

    for (word, chunk) in words.iter_mut().zip(bytes.chunks(8)) {
        for (index, byte) in chunk.iter().enumerate() {
            *word |= u64::from(*byte) << (8 * index);
        }
    }
    words
}
