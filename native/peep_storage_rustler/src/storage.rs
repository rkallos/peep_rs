//! A storage: the metrics Peep registers with it, and each scheduler's shard.

use crate::error::StorageError;
use crate::heap_size::HeapSize;
use crate::metrics::Metrics;
use crate::resource::{Resource, ResourceType};
use crate::shard::Shards;
use std::ffi::CStr;
use std::sync::OnceLock;

#[derive(Default)]
pub struct Storage {
    registered: OnceLock<Registered>,
}

pub struct Registered {
    pub metrics: Metrics,
    pub shards: Shards,
}

// SAFETY: `TYPE` is declared here, in the impl of one type.
unsafe impl Resource for Storage {
    const NAME: &'static CStr = c"storage";

    fn resource_type() -> &'static ResourceType {
        static TYPE: ResourceType = ResourceType::new();
        &TYPE
    }
}

impl HeapSize for Registered {
    fn heap_size(&self) -> usize {
        self.metrics.heap_size() + self.shards.heap_size()
    }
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
