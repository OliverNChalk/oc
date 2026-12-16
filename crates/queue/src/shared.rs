use std::ops::Deref;
use std::sync::atomic::AtomicU64;

use oc_type_hash::TypeHash;

/// An [`AtomicU64`] counter aligned to 128 bytes.
///
/// # Note
///
/// This is two 64 byte cache lines, or one 128 byte cache line.
#[derive(TypeHash)]
#[repr(align(128))]
pub(crate) struct AlignedU64(AtomicU64);

impl AlignedU64 {
    pub(crate) const fn new(val: u64) -> Self {
        Self(AtomicU64::new(val))
    }
}

impl Deref for AlignedU64 {
    type Target = AtomicU64;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
