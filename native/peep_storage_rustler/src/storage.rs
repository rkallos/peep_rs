//! A storage: the metrics Peep registers with it, and each scheduler's shard.

use crate::error::StorageError;
use crate::metrics::Metrics;
use crate::shard::Shards;
use std::sync::OnceLock;

#[derive(Default)]
pub struct Storage {
    registered: OnceLock<Registered>,
}

pub struct Registered {
    pub metrics: Metrics,
    pub shards: Shards,
}

impl Storage {
    pub fn register(&self, metrics: Metrics, shards: Shards) -> Result<(), StorageError> {
        self.registered
            .set(Registered { metrics, shards })
            .map_err(|_| StorageError::AlreadyRegistered)
    }

    pub fn registered(&self) -> Result<&Registered, StorageError> {
        self.registered.get().ok_or(StorageError::NotRegistered)
    }
}
