//! The memory values own outside themselves, which `storage_size` reports.

pub trait HeapSize {
    /// The memory the value owns outside itself.
    fn heap_size(&self) -> usize;
}
