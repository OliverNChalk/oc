//! Fixed-size single-producer single-consumer broadcast queue.
//!
//! The producer writes freely without backpressure. If the consumer falls
//! behind and is lapped, [`Consumer::try_read`] returns [`ReadError::Lag`] with
//! the number of items it missed, and the consumer decides whether that is
//! fatal.
//!
//! After the producer is dropped and the consumer has no unread items,
//! [`Consumer::try_read`] returns [`ReadError::Closed`].
//!
//! [`new`] makes a queue for two threads. [`create`] makes a queue in shared
//! memory for two processes.

use std::alloc::{Allocator, Global, Layout};
use std::fmt::{Display, Formatter};
use std::mem::MaybeUninit;
use std::os::fd::OwnedFd;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering, fence};

use oc_shmem::{Page, Shmem};
use oc_type_hash::TypeHash;

use crate::shared::AlignedU64;

/// Creates a queue with `capacity` slots on the heap.
///
/// See [`new_in`].
#[must_use]
pub fn new<T>(capacity: usize) -> (Producer<T>, Consumer<T>)
where
    T: Copy,
{
    new_in(capacity, Global)
}

/// Creates a queue with `capacity` slots allocated with `alloc`.
///
/// # Note
///
/// The consumer's lag check triggers when it is `capacity` items behind, so
/// at most `capacity - 1` unread items are readable.
///
/// All pages of the queue are prefaulted here, so the first lap of writes
/// takes no page faults and a failed fault happens here.
///
/// # Panics
///
/// - If `capacity` is not a power of 2.
/// - If `capacity` is 1.
/// - If `T` is zero-sized.
/// - If `alloc` fails.
#[must_use]
pub fn new_in<T, A>(capacity: usize, alloc: A) -> (Producer<T, Heap<A>>, Consumer<T, Heap<A>>)
where
    T: Copy,
    A: Allocator,
{
    let (layout, _) = layout::<T>(capacity);
    let Ok(base) = alloc.allocate(layout) else {
        panic!("allocate failed; layout={layout:?}");
    };
    let base = base.cast::<u8>();
    unsafe {
        oc_alloc::prefault(base.as_ptr(), layout.size());
        init(base, capacity);
    }
    let block = Arc::new(Block { base, layout, alloc });

    unsafe {
        (
            Producer::attach(base, Heap { _block: Arc::clone(&block) }),
            Consumer::attach(base, Heap { _block: block }),
        )
    }
}

/// Creates an empty queue with `capacity` slots in shared memory.
///
/// Returns the mapping for this process and the fd for the other process. Each
/// process then calls [`Producer::join`] or [`Consumer::join`].
///
/// # Panics
///
/// - If `capacity` is not a power of 2.
/// - If `capacity` is 1.
/// - If `T` is zero-sized.
/// - If the alignment of `T` is above 4 KiB.
#[must_use]
pub fn create<T>(capacity: usize, page: Page) -> (Shmem, OwnedFd)
where
    T: Copy,
{
    let (layout, _) = layout::<T>(capacity);
    // The smallest page, and so the lowest alignment of a mapping, is 4 KiB.
    assert!(layout.align() <= 4096, "alignment is above 4 KiB; align={}", layout.align());
    let (shmem, fd) = Shmem::create(layout.size(), page);
    unsafe { init(shmem.as_ptr(), capacity) };

    (shmem, fd)
}

/// Returns the hash of the shared memory layout of a queue of `T`.
#[must_use]
pub const fn hash<T>() -> u64
where
    T: TypeHash,
{
    oc_type_hash::mix(Header::HASH, T::HASH)
}

/// Returns the layout of a queue and the offset of its first slot.
fn layout<T>(capacity: usize) -> (Layout, usize) {
    assert!(capacity.is_power_of_two(), "capacity must be a power of 2; capacity={capacity}");
    assert!(capacity > 1, "capacity 1 has no readable slot; capacity={capacity}");
    assert!(
        size_of::<T>() > 0,
        "zero-sized items not supported; type={}",
        std::any::type_name::<T>()
    );

    Layout::new::<Header>()
        .extend(Layout::array::<T>(capacity).unwrap())
        .unwrap()
}

/// Writes the header of an empty queue.
///
/// # Safety
///
/// `base` must be valid for writes of the [`layout`] of this queue.
const unsafe fn init(base: NonNull<u8>, capacity: usize) {
    let header = Header {
        write_counter: AlignedU64::new(0),
        closed: AtomicBool::new(false),
        capacity: capacity as u64,
    };
    unsafe { base.cast::<Header>().write(header) };
}

#[derive(TypeHash)]
#[repr(C)]
struct Header {
    /// Total number of items written (monotonically increasing).
    write_counter: AlignedU64,
    /// Set when the producer is dropped.
    closed: AtomicBool,
    /// Number of slots in the ring.
    capacity: u64,
}

/// Queue memory from an allocator, shared by the two ends.
pub struct Heap<A = Global>
where
    A: Allocator,
{
    _block: Arc<Block<A>>,
}

struct Block<A>
where
    A: Allocator,
{
    base: NonNull<u8>,
    layout: Layout,
    alloc: A,
}

unsafe impl<A> Send for Block<A> where A: Allocator + Send {}

unsafe impl<A> Sync for Block<A> where A: Allocator + Sync {}

impl<A> Drop for Block<A>
where
    A: Allocator,
{
    fn drop(&mut self) {
        unsafe { self.alloc.deallocate(self.base, self.layout) };
    }
}

/// One end's pointers into a queue that `storage` keeps mapped.
struct Ring<T, S> {
    header: NonNull<Header>,
    slots: *mut MaybeUninit<T>,
    /// Number of slots in the ring minus one.
    mask: u64,
    _storage: S,
}

unsafe impl<T, S> Send for Ring<T, S>
where
    T: Send,
    S: Send,
{
}

impl<T, S> Ring<T, S> {
    /// # Safety
    ///
    /// `base` must hold a queue of `T` that stays mapped while `storage` lives.
    unsafe fn attach(base: NonNull<u8>, storage: S) -> Self {
        // A mapping has the alignment of its pages only.
        let align = std::cmp::max(align_of::<Header>(), align_of::<T>());
        assert!(base.addr().get().is_multiple_of(align), "queue is not aligned; align={align}");

        let header = base.cast::<Header>();
        let capacity = unsafe { header.as_ref() }.capacity;
        let (_, slots) = layout::<T>(capacity as usize);

        Self {
            header,
            slots: unsafe { base.add(slots) }.cast().as_ptr(),
            mask: capacity - 1,
            _storage: storage,
        }
    }

    const fn header(&self) -> &Header {
        unsafe { self.header.as_ref() }
    }

    const fn slot(&self, counter: u64) -> *mut MaybeUninit<T> {
        unsafe { self.slots.add((counter & self.mask) as usize) }
    }
}

pub struct Producer<T, S = Heap>
where
    T: Copy,
{
    ring: Ring<T, S>,
    /// How many items have been written to slots.
    local_write_counter: u64,
}

impl<T, S> Producer<T, S>
where
    T: Copy,
{
    /// # Safety
    ///
    /// - See [`Ring::attach`].
    /// - The queue must have no other producer.
    unsafe fn attach(base: NonNull<u8>, storage: S) -> Self {
        let ring = unsafe { Ring::attach(base, storage) };
        let local_write_counter = ring.header().write_counter.load(Ordering::Acquire);

        Self { ring, local_write_counter }
    }

    /// Writes a value to the queue. Never blocks. May overwrite unread data.
    pub fn write(&mut self, value: &T) {
        // Write the slot.
        unsafe {
            self.ring
                .slot(self.local_write_counter)
                .write(MaybeUninit::new(*value));
        }

        // Make the item visible to the consumer.
        self.local_write_counter += 1;
        self.ring
            .header()
            .write_counter
            .store(self.local_write_counter, Ordering::Release);

        // Order the counter store before the next slot write.
        fence(Ordering::Release);
    }
}

impl<T> Producer<T, Shmem>
where
    T: Copy,
{
    /// Joins the queue in `shmem` as its producer.
    ///
    /// # Safety
    ///
    /// - `shmem` must hold a queue of `T` from [`create`].
    /// - The queue must have had no producer before: the drop of a producer
    ///   closes the queue for good.
    #[must_use]
    pub unsafe fn join(shmem: Shmem) -> Self {
        unsafe { Self::attach(shmem.as_ptr(), shmem) }
    }
}

impl<T, S> Drop for Producer<T, S>
where
    T: Copy,
{
    fn drop(&mut self) {
        self.ring.header().closed.store(true, Ordering::Release);
    }
}

pub struct Consumer<T, S = Heap>
where
    T: Copy,
{
    ring: Ring<T, S>,
    local_read_counter: u64,
}

impl<T, S> Consumer<T, S>
where
    T: Copy,
{
    /// The consumer starts at the newest item.
    ///
    /// # Safety
    ///
    /// - See [`Ring::attach`].
    /// - The producer must write only valid `T`.
    unsafe fn attach(base: NonNull<u8>, storage: S) -> Self {
        let ring = unsafe { Ring::attach(base, storage) };
        let local_read_counter = ring.header().write_counter.load(Ordering::Acquire);

        Self { ring, local_read_counter }
    }

    /// Attempts to read the next value from the queue.
    pub fn try_read(&mut self) -> Result<T, ReadError> {
        let header = self.ring.header();
        if self.local_read_counter == header.write_counter.load(Ordering::Acquire) {
            if !header.closed.load(Ordering::Acquire) {
                return Err(ReadError::Empty);
            }

            // The producer may have written between the two loads.
            if self.local_read_counter == header.write_counter.load(Ordering::Acquire) {
                return Err(ReadError::Closed);
            }
        }

        // Read the slot; the producer may be overwriting it.
        let value = unsafe { self.ring.slot(self.local_read_counter).read_volatile() };

        // Order the slot read before the counter load.
        fence(Ordering::Acquire);

        // The producer overwrites this slot once it is `capacity` items ahead.
        let write_counter = header.write_counter.load(Ordering::Relaxed);
        let unread = write_counter - self.local_read_counter;
        if unread > self.ring.mask {
            // Discard all unread items.
            self.local_read_counter = write_counter;

            return Err(ReadError::Lag(unread));
        }

        // Value is safe to assume init.
        let value = unsafe { value.assume_init() };

        // Advance our read counter.
        self.local_read_counter += 1;

        Ok(value)
    }
}

impl<T> Consumer<T, Shmem>
where
    T: Copy,
{
    /// Joins the queue in `shmem` as its consumer, at the newest item.
    ///
    /// # Safety
    ///
    /// - `shmem` must hold a queue of `T` from [`create`].
    /// - The producer must write only valid `T`.
    #[must_use]
    pub unsafe fn join(shmem: Shmem) -> Self {
        unsafe { Self::attach(shmem.as_ptr(), shmem) }
    }
}

/// An error occurring during [`Consumer::try_read`].
#[derive(Debug)]
pub enum ReadError {
    /// There is no new data in the queue.
    Empty,
    /// The producer has lapped the consumer, which missed this many items.
    Lag(u64),
    /// The producer was dropped and there are no unread items.
    Closed,
}

impl ReadError {
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }
}

impl Display for ReadError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "Empty queue"),
            Self::Lag(missed) => write!(f, "Consumer lapped; missed={missed}"),
            Self::Closed => write!(f, "Producer dropped"),
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn send_1() {
        let (mut producer, mut consumer) = new::<u64>(4);

        producer.write(&42);
        let value = consumer.try_read().unwrap();

        assert_eq!(value, 42);
    }

    #[test]
    fn send_wrap_around() {
        let (mut producer, mut consumer) = new::<u64>(4);

        for i in 0..20u64 {
            producer.write(&i);
            let value = consumer.try_read().unwrap();
            assert_eq!(value, i);
        }
    }

    #[test]
    #[should_panic(expected = "capacity 1 has no readable slot")]
    fn capacity_1() {
        let _ = new::<u64>(1);
    }

    #[test]
    #[should_panic(expected = "zero-sized items not supported")]
    fn zero_sized_item() {
        let _ = new::<()>(4);
    }

    #[test]
    fn empty() {
        let (_producer, mut consumer) = new::<u64>(4);

        assert!(consumer.try_read().unwrap_err().is_empty());
    }

    #[test]
    fn lag_detection() {
        let (mut producer, mut consumer) = new::<u64>(4);

        // Write 5 items into a capacity-4 ring (laps consumer).
        for i in 0..5u64 {
            producer.write(&i);
        }

        assert!(matches!(consumer.try_read(), Err(ReadError::Lag(5))));
    }

    #[test]
    fn lag_boundary() {
        let (mut producer, mut consumer) = new::<u64>(4);

        // 3 unread items in a capacity-4 ring are readable.
        for i in 0..3u64 {
            producer.write(&i);
        }
        for i in 0..3u64 {
            assert_eq!(consumer.try_read().unwrap(), i);
        }

        // 4 unread items are not.
        for i in 0..4u64 {
            producer.write(&i);
        }
        assert!(matches!(consumer.try_read(), Err(ReadError::Lag(4))));
    }

    #[test]
    fn recovery_after_lag() {
        let (mut producer, mut consumer) = new::<u64>(4);

        for i in 0..5u64 {
            producer.write(&i);
        }

        // First read detects lag and resets.
        assert!(matches!(consumer.try_read(), Err(ReadError::Lag(5))));

        // Next write should be readable.
        producer.write(&99);
        assert_eq!(consumer.try_read().unwrap(), 99);
    }

    #[test]
    fn struct_messages() {
        #[derive(Clone, Copy, Debug, PartialEq)]
        #[repr(C)]
        struct Msg {
            wide: u64,
            mid: u32,
            small: u8,
        }

        let (mut producer, mut consumer) = new::<Msg>(8);

        let msg = Msg { wide: 0xDEAD, mid: 42, small: 7 };
        producer.write(&msg);
        assert_eq!(consumer.try_read().unwrap(), msg);
    }

    #[test]
    fn closed_after_lag() {
        let (mut producer, mut consumer) = new::<u64>(4);

        for i in 0..5u64 {
            producer.write(&i);
        }
        drop(producer);

        assert!(matches!(consumer.try_read(), Err(ReadError::Lag(5))));
        assert!(matches!(consumer.try_read(), Err(ReadError::Closed)));
    }

    #[test]
    fn closed_with_concurrent_drop() {
        for _ in 0..1000 {
            let (mut producer, mut consumer) = new::<u64>(4);

            std::thread::scope(|scope| {
                // Drop the producer right after the last write.
                scope.spawn(move || {
                    for i in 0..3u64 {
                        producer.write(&i);
                    }
                });

                let mut received = Vec::new();
                loop {
                    match consumer.try_read() {
                        Ok(value) => received.push(value),
                        Err(ReadError::Empty) => {}
                        Err(ReadError::Lag(_)) => unreachable!(),
                        Err(ReadError::Closed) => break,
                    }
                }

                assert_eq!(received, [0, 1, 2]);
            });
        }
    }

    #[test]
    fn shmem_round_trip() {
        let (shmem, fd) = create::<u64>(4, Page::Base);
        let mut consumer = unsafe { Consumer::<u64, _>::join(shmem) };
        let mut producer = unsafe { Producer::<u64, _>::join(Shmem::join(fd)) };

        for i in 0..20u64 {
            producer.write(&i);
            assert_eq!(consumer.try_read().unwrap(), i);
        }
        drop(producer);

        assert!(matches!(consumer.try_read(), Err(ReadError::Closed)));
    }

    #[test]
    #[should_panic(expected = "queue is not aligned")]
    fn misaligned_base() {
        let (shmem, _fd) = create::<u64>(4, Page::Base);
        let base = unsafe { shmem.as_ptr().add(8) };

        let _ = unsafe { Consumer::<u64, _>::attach(base, shmem) };
    }

    #[test]
    #[should_panic(expected = "alignment is above 4 KiB")]
    fn create_above_page_alignment() {
        #[derive(Clone, Copy)]
        #[repr(align(8192))]
        struct Wide {
            _pad: u8,
        }

        let _ = create::<Wide>(2, Page::Base);
    }

    #[test]
    fn shmem_consumer_joins_at_newest() {
        let (shmem, fd) = create::<u64>(4, Page::Base);
        let mut producer = unsafe { Producer::<u64, _>::join(shmem) };

        producer.write(&1);
        let mut consumer = unsafe { Consumer::<u64, _>::join(Shmem::join(fd)) };
        assert!(consumer.try_read().unwrap_err().is_empty());

        producer.write(&2);
        assert_eq!(consumer.try_read().unwrap(), 2);
    }

    #[test]
    fn hash_differs_by_type() {
        assert_ne!(hash::<u64>(), hash::<i64>());
    }

    proptest! {
        #[test]
        fn closed_after_drain(written in 0..16u64, read in 0..16u64) {
            let (mut producer, mut consumer) = new::<u64>(16);
            let read = read % (written + 1);

            for i in 0..written {
                producer.write(&i);
            }
            for i in 0..read {
                assert_eq!(consumer.try_read().unwrap(), i);
            }
            drop(producer);

            for i in read..written {
                assert_eq!(consumer.try_read().unwrap(), i);
            }
            assert!(matches!(consumer.try_read(), Err(ReadError::Closed)));
            assert!(matches!(consumer.try_read(), Err(ReadError::Closed)));
        }

        #[test]
        fn lag_counts_unread(read in 0..16u64, unread in 16..64u64) {
            let (mut producer, mut consumer) = new::<u64>(16);

            for i in 0..read {
                producer.write(&i);
                assert_eq!(consumer.try_read().unwrap(), i);
            }
            for i in 0..unread {
                producer.write(&i);
            }

            assert!(matches!(consumer.try_read(), Err(ReadError::Lag(missed)) if missed == unread));
            assert!(consumer.try_read().unwrap_err().is_empty());
        }
    }
}
