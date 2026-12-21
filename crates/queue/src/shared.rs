use std::ops::Deref;
use std::sync::atomic::AtomicU64;

use oc_type_hash::TypeHash;

/// Wire queue-kind tags mixed into layout hashes so distinct queue
/// implementations never collide even if their header structs match.
pub(crate) const QUEUE_BROADCAST_FIXED: u64 = 1;
pub(crate) const QUEUE_BROADCAST_VAR: u64 = 2;

/// Wire role tags mixed into layout hashes so producer and consumer endpoints
/// never collide on IPC logon.
pub(crate) const ROLE_PRODUCER: u64 = 1;
pub(crate) const ROLE_CONSUMER: u64 = 2;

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
