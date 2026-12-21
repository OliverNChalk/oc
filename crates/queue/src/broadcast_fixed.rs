//! Fixed-size single-producer single-consumer broadcast queue.
//!
//! [`Consumer::try_read`] and [`Consumer::try_drain`] call [`Consumer::sync`]
//! before each read. For a bounded pass, call `sync` once, then use
//! [`Consumer::try_read_synced`] or [`Consumer::try_drain_synced`] until
//! [`ReadError::Empty`]. All reads share a cursor.
//!
//! The producer writes without backpressure. If it laps the consumer, a
//! read returns [`ReadError::Lag`] with the number of unread items skipped
//! through the latest commit, including commits after the snapshot.
//!
//! The producer can stage several items and commit them in one step: the
//! consumer cannot read one of them before the commit. A staged item uses its
//! slot at once, so staged items can lap the consumer, also in the middle of a
//! batch that it reads. After [`ReadError::Lag`] the consumer continues at the
//! start of a batch.
//!
//! After the producer is dropped and the consumer has no unread items,
//! reads return [`ReadError::Closed`].
//!
//! Slot copies can race with overwrites. The check after the copy detects
//! laps, but a data race is undefined behavior in Rust.
//!
//! [`new`] makes a queue for two threads. [`create`] makes a queue in shared
//! memory for two processes.

use std::alloc::{Allocator, Global, Layout};
use std::fmt::{Display, Formatter};
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};

use oc_alloc::Page;
use oc_shmem::{Join, Offer, ShmemRw};
use oc_type_hash::TypeHash;

use crate::shared::{AlignedU64, QUEUE_BROADCAST_FIXED, ROLE_PRODUCER};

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
/// The producer reserves `capacity / 8` slots before it writes to them, so the
/// consumer can get [`ReadError::Lag`] when it is more than
/// `capacity - capacity / 8` items behind. Staged items count as written for
/// this, also after [`Producer::discard`].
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
            Producer::attach(base, capacity, Heap { _block: Arc::clone(&block) }),
            Consumer::attach(base, capacity, Heap { _block: block }),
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
pub fn create<T>(capacity: usize, page: Page) -> (ShmemRw, OwnedFd)
where
    T: Copy,
{
    let (layout, _) = layout::<T>(capacity);
    // The smallest page, and so the lowest alignment of a mapping, is 4 KiB.
    assert!(layout.align() <= 4096, "alignment is above 4 KiB; align={}", layout.align());
    let (shmem, fd) = ShmemRw::create(layout.size(), page);
    unsafe { init(shmem.as_ptr(), capacity) };

    (shmem, fd)
}

/// Returns the hash of the shared memory layout of a queue of `T`.
#[must_use]
pub const fn hash<T>() -> u64
where
    T: TypeHash,
{
    oc_type_hash::mix(oc_type_hash::mix(Header::HASH, T::HASH), QUEUE_BROADCAST_FIXED)
}

/// Creates a queue in shared memory, joins it as the consumer, and returns an
/// exclusive [`ProducerFd`] to offer to one IPC client.
///
/// Joining before offering ensures the consumer does not miss early writes
/// after the client connects.
///
/// # Panics
///
/// See [`create`].
///
/// # Safety
///
/// - `T` must hold no pointer or reference: one from the client is not valid
///   here.
/// - At most one producer may join the queue, and it must follow the
///   [`broadcast_fixed`](self) producer protocol with this queue's `capacity`
///   (for example, via [`producer`] or [`Producer::join`]) and write only valid
///   `T`.
#[must_use]
pub unsafe fn offer_producer<T>(
    capacity: usize,
    page: Page,
) -> (Consumer<T, ShmemRw>, ProducerFd<T>)
where
    T: Copy + TypeHash,
{
    let (shmem, fd) = create::<T>(capacity, page);
    let consumer = unsafe { Consumer::join(shmem) }.unwrap();

    (consumer, ProducerFd { fd, _marker: PhantomData })
}

/// Exclusive IPC handle that lets one client join as [`Producer<T, ShmemRw>`].
///
/// Implements [`Offer`] by value so the compiler prevents offering the same
/// queue to two clients:
///
/// ```compile_fail,E0277
/// fn assert_offer<O: oc_shmem::Offer>(_: O) {}
///
/// fn check(fd: &oc_queue::broadcast_fixed::ProducerFd<u64>) {
///     assert_offer(fd);
/// }
/// ```
pub struct ProducerFd<T> {
    fd: OwnedFd,
    _marker: PhantomData<fn(T)>,
}

impl<T> ProducerFd<T>
where
    T: Copy + TypeHash,
{
    /// Wire hash expected from a client joining with [`producer`].
    pub const HASH: u64 = oc_type_hash::mix(hash::<T>(), ROLE_PRODUCER);
}

unsafe impl<T> Offer for ProducerFd<T>
where
    T: Copy + TypeHash,
{
    const HASH: u64 = Self::HASH;

    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

/// [`Join`] descriptor for joining a [`broadcast_fixed`](self) queue as its
/// producer over IPC.
pub struct ProducerJoin<T>(PhantomData<fn(T)>);

/// Returns a [`Join`] descriptor for joining a [`Producer<T, ShmemRw>`] over
/// IPC.
#[must_use]
pub const fn producer<T>() -> ProducerJoin<T>
where
    T: Copy + TypeHash,
{
    ProducerJoin(PhantomData)
}

unsafe impl<T> Join for ProducerJoin<T>
where
    T: Copy + TypeHash,
{
    const HASH: u64 = ProducerFd::<T>::HASH;
    type Shmem = ShmemRw;
    type Endpoint = Producer<T, ShmemRw>;
    type Error = JoinError;

    unsafe fn join(self, shmem: ShmemRw) -> Result<Self::Endpoint, Self::Error> {
        unsafe { Producer::join(shmem) }
    }
}

/// Returns the largest capacity of a queue of `T` that fits in `len` bytes.
///
/// # Panics
///
/// - If `T` is zero-sized.
/// - If no queue of `T` fits in `len` bytes.
#[must_use]
pub const fn max_capacity<T>(len: usize) -> usize {
    assert!(size_of::<T>() > 0, "zero-sized items not supported");

    // Double the capacity while the next one fits.
    let mut capacity = 1;
    while let Some((layout, _)) = try_layout::<T>(2 * capacity) {
        if layout.size() > len {
            break;
        }
        capacity *= 2;
    }
    assert!(capacity > 1, "no queue fits");

    capacity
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

    try_layout::<T>(capacity).unwrap()
}

/// Returns the layout of a queue and the offset of its first slot, or `None`
/// if it is too large.
const fn try_layout<T>(capacity: usize) -> Option<(Layout, usize)> {
    let Ok(slots) = Layout::array::<T>(capacity) else {
        return None;
    };
    match Layout::new::<Header>().extend(slots) {
        Ok(layout) => Some(layout),
        Err(_) => None,
    }
}

/// Checks that the header in `shmem` gives a queue of `T` that fits in
/// `shmem`, and returns its capacity. Reads the capacity once: the other
/// process can change it.
fn check<T>(shmem: &ShmemRw) -> Result<usize, JoinError> {
    let len = shmem.len();
    if len < size_of::<Header>() {
        return Err(JoinError::Short { need: size_of::<Header>(), len });
    }
    let capacity = unsafe { shmem.as_ptr().cast::<Header>().as_ref() }
        .capacity
        .load(Ordering::Relaxed);
    if !capacity.is_power_of_two() || capacity == 1 {
        return Err(JoinError::Capacity(capacity));
    }
    let capacity = usize::try_from(capacity).map_err(|_| JoinError::Capacity(capacity))?;
    let need = try_layout::<T>(capacity)
        .ok_or(JoinError::Capacity(capacity as u64))?
        .0
        .size();
    if need > len {
        return Err(JoinError::Short { need, len });
    }

    Ok(capacity)
}

/// Writes the header of an empty queue.
///
/// # Safety
///
/// `base` must be valid for writes of the [`layout`] of this queue.
const unsafe fn init(base: NonNull<u8>, capacity: usize) {
    let header = Header {
        write_counter: AlignedU64::new(0),
        read_counter: AlignedU64::new(0),
        closed: AtomicBool::new(false),
        capacity: AtomicU64::new(capacity as u64),
    };
    unsafe { base.cast::<Header>().write(header) };
}

#[derive(TypeHash)]
#[repr(C)]
struct Header {
    /// Total number of items the producer reserved; a slot below it can change.
    write_counter: AlignedU64,
    /// Total number of items the consumer can read; at most `write_counter`.
    read_counter: AlignedU64,
    /// Set when the producer is dropped.
    closed: AtomicBool,
    /// Number of slots in the ring. Atomic: the other process can write it.
    capacity: AtomicU64,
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
    /// `base` must hold a queue of `T` with `capacity` slots that stays mapped
    /// while `storage` lives.
    unsafe fn attach(base: NonNull<u8>, capacity: usize, storage: S) -> Self {
        // A mapping has the alignment of its pages only.
        let align = std::cmp::max(align_of::<Header>(), align_of::<T>());
        assert!(base.addr().get().is_multiple_of(align), "queue is not aligned; align={align}");

        let (_, slots) = layout::<T>(capacity);

        Self {
            header: base.cast(),
            slots: unsafe { base.add(slots) }.cast().as_ptr(),
            mask: capacity as u64 - 1,
            _storage: storage,
        }
    }

    const fn header(&self) -> &Header {
        unsafe { self.header.as_ref() }
    }

    const fn capacity(&self) -> u64 {
        self.mask + 1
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
    /// How many items are reserved; at least `local_write_counter`.
    local_reserve_counter: u64,
    /// How many items the consumer can read.
    local_commit_counter: u64,
}

impl<T, S> Producer<T, S>
where
    T: Copy,
{
    /// # Safety
    ///
    /// - See [`Ring::attach`].
    /// - The queue must have no other producer.
    unsafe fn attach(base: NonNull<u8>, capacity: usize, storage: S) -> Self {
        let ring = unsafe { Ring::attach(base, capacity, storage) };
        let local_reserve_counter = ring.header().write_counter.load(Ordering::Acquire);
        let local_commit_counter = ring.header().read_counter.load(Ordering::Acquire);

        Self {
            ring,
            local_write_counter: local_commit_counter,
            local_reserve_counter,
            local_commit_counter,
        }
    }

    /// Writes a value to the queue. Never blocks. May overwrite unread data.
    #[inline]
    pub fn write(&mut self, value: &T) {
        self.stage(value);
        self.commit();
    }

    /// Writes a value that the consumer cannot read before [`Self::commit`].
    /// Never blocks. May overwrite unread data.
    ///
    /// # Panics
    ///
    /// If the staged values do not fit in the queue: the consumer could not
    /// read them.
    #[inline]
    pub fn stage(&mut self, value: &T) {
        // Reserve the next slots before the first write to one of them.
        if self.local_write_counter == self.local_reserve_counter {
            let reserve = self.local_reserve_counter + std::cmp::max(self.ring.capacity() / 8, 1);
            assert!(
                reserve - self.local_commit_counter <= self.ring.capacity(),
                "staged items fill the queue; staged={}",
                self.local_write_counter - self.local_commit_counter
            );
            self.local_reserve_counter = reserve;
            self.ring
                .header()
                .write_counter
                .store(reserve, Ordering::Release);

            // Order the counter store before the slot writes.
            fence(Ordering::Release);
        }

        // Write the slot.
        unsafe {
            self.ring
                .slot(self.local_write_counter)
                .write(MaybeUninit::new(*value));
        }
        self.local_write_counter += 1;
    }

    /// Makes all staged values visible to the consumer in one step.
    #[inline]
    pub fn commit(&mut self) {
        self.local_commit_counter = self.local_write_counter;
        self.ring
            .header()
            .read_counter
            .store(self.local_write_counter, Ordering::Release);
    }

    /// Drops all staged values; the consumer never reads them. Their slots stay
    /// reserved: the consumer can get [`ReadError::Lag`] as if they were
    /// written.
    #[inline]
    pub const fn discard(&mut self) {
        self.local_write_counter = self.local_commit_counter;
    }
}

impl<T> Producer<T, ShmemRw>
where
    T: Copy,
{
    /// Joins the queue in `shmem` as its producer.
    ///
    /// # Errors
    ///
    /// If the capacity in the header is bad or the queue does not fit in
    /// `shmem`.
    ///
    /// # Safety
    ///
    /// - `shmem` must hold a queue of `T` from [`create`], but its capacity can
    ///   be bad and `shmem` can be short: `join` checks only that this end
    ///   stays in `shmem`.
    /// - The queue must have had no producer before: the drop of a producer
    ///   closes the queue for good.
    pub unsafe fn join(shmem: ShmemRw) -> Result<Self, JoinError> {
        let capacity = check::<T>(&shmem)?;

        Ok(unsafe { Self::attach(shmem.as_ptr(), capacity, shmem) })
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
    /// Committed counter captured by the last [`Self::sync`].
    snapshot: u64,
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
    unsafe fn attach(base: NonNull<u8>, capacity: usize, storage: S) -> Self {
        let ring = unsafe { Ring::attach(base, capacity, storage) };
        let local_read_counter = ring.header().read_counter.load(Ordering::Acquire);

        Self { ring, local_read_counter, snapshot: local_read_counter }
    }

    /// Snapshots the committed end; keeps unread items.
    #[inline]
    pub fn sync(&mut self) {
        self.snapshot = self.ring.header().read_counter.load(Ordering::Acquire);
    }

    /// Equivalent to [`Self::sync`] followed by [`Self::try_read_synced`].
    #[inline]
    pub fn try_read(&mut self) -> Result<T, ReadError> {
        self.sync();

        self.try_read_synced()
    }

    /// Reads one item within the last snapshot. See [`Self::try_drain_synced`].
    #[inline]
    pub fn try_read_synced(&mut self) -> Result<T, ReadError> {
        self.available()?;
        let value = unsafe { self.ring.slot(self.local_read_counter).read_volatile() };
        self.advance(1)?;

        Ok(unsafe { value.assume_init() })
    }

    /// Equivalent to [`Self::sync`] followed by [`Self::try_drain_synced`].
    #[inline]
    pub fn try_drain<'a>(&mut self, out: &'a mut [MaybeUninit<T>]) -> Result<&'a [T], ReadError> {
        self.sync();

        self.try_drain_synced(out)
    }

    /// Copies up to `out.len()` items from the last [`Self::sync`].
    ///
    /// # Errors
    ///
    /// [`ReadError::Empty`] before the first sync or at the snapshot boundary.
    /// [`ReadError::Closed`] after the last commit is drained and the producer
    /// is gone. [`ReadError::Lag`] discards the entire copy and advances past
    /// all committed items. Sync again to read later commits.
    ///
    /// # Panics
    ///
    /// If `out` is empty.
    #[inline]
    pub fn try_drain_synced<'a>(
        &mut self,
        out: &'a mut [MaybeUninit<T>],
    ) -> Result<&'a [T], ReadError> {
        assert!(!out.is_empty(), "empty drain buffer");
        let count = std::cmp::min(out.len(), self.available()?);

        let index = (self.local_read_counter & self.ring.mask) as usize;
        let first = std::cmp::min(count, self.ring.capacity() as usize - index);
        unsafe {
            self.ring
                .slots
                .add(index)
                .copy_to_nonoverlapping(out.as_mut_ptr(), first);
            if first < count {
                self.ring
                    .slots
                    .copy_to_nonoverlapping(out.as_mut_ptr().add(first), count - first);
            }
        }
        self.advance(count)?;

        Ok(unsafe { out[..count].assume_init_ref() })
    }

    #[inline]
    fn available(&mut self) -> Result<usize, ReadError> {
        let unread = self.snapshot - self.local_read_counter;
        if unread == 0 {
            let header = self.ring.header();
            // A final commit can follow the snapshot and precede the close.
            if header.closed.load(Ordering::Acquire)
                && header.read_counter.load(Ordering::Acquire) == self.local_read_counter
            {
                return Err(ReadError::Closed);
            }

            return Err(ReadError::Empty);
        }
        if unread > self.ring.capacity() {
            return Err(self.lag());
        }

        Ok(unread as usize)
    }

    #[inline]
    fn advance(&mut self, count: usize) -> Result<(), ReadError> {
        // Order the slot copy before the reservation check.
        fence(Ordering::Acquire);
        let reserved = self.ring.header().write_counter.load(Ordering::Relaxed);
        if reserved - self.local_read_counter > self.ring.capacity() {
            return Err(self.lag());
        }

        self.local_read_counter += count as u64;

        Ok(())
    }

    fn lag(&mut self) -> ReadError {
        self.sync();
        let missed = self.snapshot - self.local_read_counter;
        self.local_read_counter = self.snapshot;

        ReadError::Lag(missed)
    }
}

impl<T> Consumer<T, ShmemRw>
where
    T: Copy,
{
    /// Joins the queue in `shmem` as its consumer, at the newest item.
    ///
    /// # Errors
    ///
    /// If the capacity in the header is bad or the queue does not fit in
    /// `shmem`.
    ///
    /// # Safety
    ///
    /// - `shmem` must hold a queue of `T` from [`create`], but its capacity can
    ///   be bad and `shmem` can be short: `join` checks only that this end
    ///   stays in `shmem`.
    /// - The producer must use the capacity that this consumer joins with, and
    ///   write only valid `T`.
    pub unsafe fn join(shmem: ShmemRw) -> Result<Self, JoinError> {
        let capacity = check::<T>(&shmem)?;

        Ok(unsafe { Self::attach(shmem.as_ptr(), capacity, shmem) })
    }
}

/// An error from [`Producer::join`] or [`Consumer::join`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinError {
    /// The capacity in the header is not a power of 2 above 1, or the queue
    /// is too large for memory.
    Capacity(u64),
    /// The mapping is shorter than the queue.
    Short { need: usize, len: usize },
}

impl Display for JoinError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Capacity(capacity) => write!(f, "Bad queue capacity; capacity={capacity}"),
            Self::Short { need, len } => {
                write!(f, "Mapping shorter than queue; need={need}; len={len}")
            }
        }
    }
}

impl std::error::Error for JoinError {}

/// An error from a consumer read.
#[derive(Debug)]
pub enum ReadError {
    /// No items remain in the snapshot.
    Empty,
    /// The producer has lapped the consumer, which missed this many items.
    Lag(u64),
    /// The producer was dropped and there are no unread items.
    Closed,
}

impl ReadError {
    #[must_use]
    #[inline]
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
    use std::panic::{AssertUnwindSafe, catch_unwind};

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
    fn reads_refresh_the_snapshot() {
        let (mut producer, mut consumer) = new::<u64>(4);
        let mut out = [MaybeUninit::uninit(); 1];

        producer.write(&1);
        assert!(consumer.try_read_synced().unwrap_err().is_empty());
        assert_eq!(consumer.try_read().unwrap(), 1);

        producer.write(&2);
        producer.write(&3);
        assert!(consumer.try_drain_synced(&mut out).unwrap_err().is_empty());
        assert_eq!(consumer.try_drain(&mut out).unwrap(), [2]);
        assert_eq!(consumer.try_read_synced().unwrap(), 3);
    }

    #[test]
    fn reads_refresh_a_partially_consumed_snapshot() {
        let (mut producer, mut consumer) = new::<u64>(4);
        let mut out = [MaybeUninit::uninit(); 1];

        producer.write(&1);
        producer.write(&2);
        consumer.sync();
        assert_eq!(consumer.try_read_synced().unwrap(), 1);

        producer.write(&3);
        producer.write(&4);
        assert_eq!(consumer.try_read().unwrap(), 2);
        assert_eq!(consumer.try_read_synced().unwrap(), 3);

        producer.write(&5);
        assert_eq!(consumer.try_drain(&mut out).unwrap(), [4]);
        assert_eq!(consumer.try_read_synced().unwrap(), 5);
    }

    #[test]
    fn drain_snapshot() {
        let (mut producer, mut consumer) = new::<u64>(8);
        let mut out = [MaybeUninit::uninit(); 2];

        for i in 0..4 {
            producer.write(&i);
        }
        consumer.sync();
        producer.write(&4);
        drop(producer);

        assert_eq!(consumer.try_read_synced().unwrap(), 0);
        assert_eq!(consumer.try_drain_synced(&mut out).unwrap(), [1, 2]);
        assert_eq!(consumer.try_drain_synced(&mut out).unwrap(), [3]);
        assert!(consumer.try_drain_synced(&mut out).unwrap_err().is_empty());
        assert!(consumer.try_read_synced().unwrap_err().is_empty());

        consumer.sync();
        assert_eq!(consumer.try_drain_synced(&mut out).unwrap(), [4]);
        assert!(matches!(consumer.try_drain_synced(&mut out), Err(ReadError::Closed)));
    }

    #[test]
    fn sync_keeps_unread_items() {
        let (mut producer, mut consumer) = new::<u32>(4);

        producer.write(&1);
        consumer.sync();
        producer.write(&2);
        consumer.sync();

        let mut out = [MaybeUninit::uninit(); 4];
        assert_eq!(consumer.try_drain_synced(&mut out).unwrap(), [1, 2]);
    }

    #[test]
    fn drain_with_concurrent_writes() {
        const TOTAL: u64 = 100_000;
        let (mut producer, mut consumer) = new::<[u64; 30]>(64);

        std::thread::scope(|scope| {
            scope.spawn(move || {
                for seq in 0..TOTAL {
                    producer.write(&[seq; 30]);
                }
            });

            let mut next = 0;
            let mut out = [MaybeUninit::uninit(); 13];
            loop {
                match consumer.try_drain_synced(&mut out) {
                    Ok(items) => {
                        for item in items {
                            assert_eq!(*item, [next; 30]);
                            next += 1;
                        }
                    }
                    Err(ReadError::Empty) => consumer.sync(),
                    Err(ReadError::Lag(missed)) => next += missed,
                    Err(ReadError::Closed) => break,
                }
            }

            assert_eq!(next, TOTAL);
        });
    }

    #[test]
    fn drain_lag_after_sync() {
        let (mut producer, mut consumer) = new::<u64>(4);
        let mut out = [MaybeUninit::uninit(); 8];

        for i in 0..4 {
            producer.write(&i);
        }
        consumer.sync();
        producer.write(&4);

        // Only the first slot of the snapshot was overwritten.
        assert!(matches!(consumer.try_drain_synced(&mut out), Err(ReadError::Lag(5))));

        producer.write(&5);
        assert!(consumer.try_drain_synced(&mut out).unwrap_err().is_empty());
        consumer.sync();
        assert_eq!(consumer.try_drain_synced(&mut out).unwrap(), [5]);
    }

    #[test]
    #[should_panic(expected = "empty drain buffer")]
    fn drain_without_space() {
        let (_producer, mut consumer) = new::<u64>(4);

        consumer.try_drain(&mut []).unwrap();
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

        // 4 unread items in a capacity-4 ring are readable.
        for i in 0..4u64 {
            producer.write(&i);
        }
        for i in 0..4u64 {
            assert_eq!(consumer.try_read().unwrap(), i);
        }

        // 5 unread items are not.
        for i in 0..5u64 {
            producer.write(&i);
        }
        assert!(matches!(consumer.try_read(), Err(ReadError::Lag(5))));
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
    fn stage_hidden_before_commit() {
        let (mut producer, mut consumer) = new::<u64>(4);

        producer.stage(&1);
        producer.stage(&2);
        assert!(consumer.try_read().unwrap_err().is_empty());

        producer.commit();
        assert_eq!(consumer.try_read().unwrap(), 1);
        assert_eq!(consumer.try_read().unwrap(), 2);
        assert!(consumer.try_read().unwrap_err().is_empty());
    }

    #[test]
    fn stage_dropped_without_commit() {
        let (mut producer, mut consumer) = new::<u64>(4);

        producer.write(&1);
        producer.stage(&2);
        drop(producer);

        assert_eq!(consumer.try_read().unwrap(), 1);
        assert!(matches!(consumer.try_read(), Err(ReadError::Closed)));
    }

    #[test]
    fn stage_laps_unread() {
        let (mut producer, mut consumer) = new::<u64>(4);

        // 4 unread items in a capacity-4 ring are readable.
        for i in 0..4u64 {
            producer.write(&i);
        }

        // A staged item is in the slot of item 0.
        producer.stage(&4);
        assert!(matches!(consumer.try_read(), Err(ReadError::Lag(4))));
        assert!(consumer.try_read().unwrap_err().is_empty());

        producer.commit();
        assert_eq!(consumer.try_read().unwrap(), 4);
    }

    #[test]
    fn stage_capacity() {
        let (mut producer, mut consumer) = new::<u64>(4);

        for i in 0..4u64 {
            producer.stage(&i);
        }
        producer.commit();

        for i in 0..4u64 {
            assert_eq!(consumer.try_read().unwrap(), i);
        }
    }

    #[test]
    #[should_panic(expected = "staged items fill the queue; staged=4")]
    fn stage_above_capacity() {
        let (mut producer, _consumer) = new::<u64>(4);

        for i in 0..5u64 {
            producer.stage(&i);
        }
    }

    #[test]
    fn stage_above_capacity_keeps_reserve() {
        // A failed stage must leave the reserve as it was.
        let (mut producer, mut consumer) = new::<u64>(4);
        for i in 0..4u64 {
            producer.stage(&i);
        }
        assert!(catch_unwind(AssertUnwindSafe(|| producer.stage(&4))).is_err());
        producer.commit();

        // The staged item is in the slot of item 0.
        producer.stage(&99);
        assert!(matches!(consumer.try_read(), Err(ReadError::Lag(4))));
    }

    #[test]
    fn discard_hides_staged() {
        let (mut producer, mut consumer) = new::<u64>(4);

        producer.stage(&1);
        producer.stage(&2);
        producer.discard();
        producer.commit();
        assert!(consumer.try_read().unwrap_err().is_empty());

        producer.write(&3);
        assert_eq!(consumer.try_read().unwrap(), 3);
        assert!(consumer.try_read().unwrap_err().is_empty());
    }

    #[test]
    fn discard_keeps_lap() {
        let (mut producer, mut consumer) = new::<u64>(4);

        for i in 0..4u64 {
            producer.write(&i);
        }

        // The discarded item is in the slot of item 0.
        producer.stage(&4);
        producer.discard();
        assert!(matches!(consumer.try_read(), Err(ReadError::Lag(4))));

        producer.write(&5);
        assert_eq!(consumer.try_read().unwrap(), 5);
    }

    #[test]
    fn stage_with_concurrent_read() {
        // Each batch holds its own length in each item.
        const BATCHES: u64 = 100_000;
        let (mut producer, mut consumer) = new::<u64>(1024);

        std::thread::scope(|scope| {
            scope.spawn(move || {
                for batch in 0..BATCHES {
                    let len = batch % 7 + 1;
                    for _ in 0..len {
                        producer.stage(&len);
                    }
                    producer.commit();
                }
            });

            loop {
                // The first item of a batch, or the end.
                let len = match consumer.try_read() {
                    Ok(len) => len,
                    Err(ReadError::Empty | ReadError::Lag(_)) => continue,
                    Err(ReadError::Closed) => break,
                };

                // The rest of the batch is readable now, or the producer lapped
                // us.
                for _ in 1..len {
                    match consumer.try_read() {
                        Ok(value) => assert_eq!(value, len),
                        Err(ReadError::Lag(_)) => break,
                        Err(err) => panic!("batch is not complete; err={err}"),
                    }
                }
            }
        });
    }

    #[test]
    fn shmem_round_trip() {
        let (shmem, fd) = create::<u64>(4, Page::Base);
        let mut consumer = unsafe { Consumer::<u64, _>::join(shmem) }.unwrap();
        let mut producer = unsafe { Producer::<u64, _>::join(ShmemRw::join(fd).unwrap()) }.unwrap();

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

        let _ = unsafe { Consumer::<u64, _>::attach(base, 4, shmem) };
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
        let mut producer = unsafe { Producer::<u64, _>::join(shmem) }.unwrap();

        producer.write(&1);
        let mut consumer = unsafe { Consumer::<u64, _>::join(ShmemRw::join(fd).unwrap()) }.unwrap();
        assert!(consumer.try_read().unwrap_err().is_empty());

        producer.write(&2);
        assert_eq!(consumer.try_read().unwrap(), 2);
    }

    /// Returns a queue of `u64` in shared memory whose header gives `capacity`.
    fn with_capacity(capacity: u64) -> ShmemRw {
        let (shmem, _fd) = create::<u64>(4, Page::Base);
        unsafe { shmem.as_ptr().cast::<Header>().as_ref() }
            .capacity
            .store(capacity, Ordering::Relaxed);

        shmem
    }

    #[test]
    fn join_bad_capacity() {
        for capacity in [0, 1, 3, 1 << 63] {
            let res = unsafe { Consumer::<u64, _>::join(with_capacity(capacity)) };

            assert_eq!(res.err(), Some(JoinError::Capacity(capacity)));
        }
    }

    #[test]
    fn join_short_header() {
        let file = tempfile::tempfile().unwrap();
        file.set_len(100).unwrap();

        let res = unsafe { Consumer::<u64, _>::join(ShmemRw::join(&file).unwrap()) };

        assert_eq!(res.err(), Some(JoinError::Short { need: size_of::<Header>(), len: 100 }));
    }

    #[test]
    fn join_exact_fit() {
        // The header and 4 slots of `u64`.
        let need = size_of::<Header>() + 4 * size_of::<u64>();
        for len in [need, need - 1] {
            let file = tempfile::tempfile().unwrap();
            file.set_len(len as u64).unwrap();
            let shmem = ShmemRw::join(&file).unwrap();
            unsafe { shmem.as_ptr().cast::<Header>().as_ref() }
                .capacity
                .store(4, Ordering::Relaxed);

            let res = unsafe { Consumer::<u64, _>::join(shmem) };

            assert_eq!(res.err(), (len < need).then_some(JoinError::Short { need, len }));
        }
    }

    #[test]
    fn join_short() {
        // The largest capacity of `u64` that fits in a base page.
        let len = with_capacity(4).len();
        let fits = 1 << ((len - size_of::<Header>()) / size_of::<u64>()).ilog2();
        unsafe { Consumer::<u64, _>::join(with_capacity(fits as u64)) }.unwrap();

        let res = unsafe { Producer::<u64, _>::join(with_capacity(fits as u64 * 2)) };

        assert_eq!(
            res.err(),
            Some(JoinError::Short { need: size_of::<Header>() + fits * 2 * size_of::<u64>(), len })
        );
    }

    #[test]
    fn max_capacity_exact_fit() {
        // The header and 4 slots of `u64`.
        const NEED: usize = size_of::<Header>() + 4 * size_of::<u64>();
        const FIT: usize = max_capacity::<u64>(NEED);
        const SHORT: usize = max_capacity::<u64>(NEED - 1);

        assert_eq!((FIT, SHORT), (4, 2));
    }

    #[test]
    #[should_panic(expected = "no queue fits")]
    fn max_capacity_none_fits() {
        // One byte short of the header and 2 slots.
        let _ = max_capacity::<u64>(size_of::<Header>() + 2 * size_of::<u64>() - 1);
    }

    #[test]
    #[should_panic(expected = "zero-sized items not supported")]
    fn max_capacity_zero_sized() {
        let _ = max_capacity::<()>(4096);
    }

    #[test]
    fn hash_differs_by_type() {
        assert_ne!(hash::<u64>(), hash::<i64>());
    }

    proptest! {
        #[test]
        fn drain_wraps(
            batches in prop::collection::vec(1..=8usize, 1..32),
            chunk in 1..=12usize,
        ) {
            let (mut producer, mut consumer) = new::<[u8; 3]>(8);
            let mut out = vec![MaybeUninit::uninit(); chunk];

            let mut next = 0;
            for len in batches {
                let batch: Vec<_> = (next..next + len).map(|i| [i as u8; 3]).collect();
                for item in &batch {
                    producer.stage(item);
                }
                producer.commit();
                consumer.sync();

                for expected in batch.chunks(chunk) {
                    assert_eq!(consumer.try_drain_synced(&mut out).unwrap(), expected);
                }
                assert!(consumer.try_drain_synced(&mut out).unwrap_err().is_empty());
                next += len;
            }
        }

        #[test]
        fn max_capacity_is_largest(len in size_of::<Header>() + 16..1 << 32) {
            let capacity = max_capacity::<u64>(len);

            assert!(layout::<u64>(capacity).0.size() <= len);
            assert!(layout::<u64>(2 * capacity).0.size() > len);
        }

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
        fn commit_shows_staged(batches in prop::collection::vec(1..16u64, 0..32)) {
            let (mut producer, mut consumer) = new::<u64>(16);

            let mut next = 0;
            for len in batches {
                for i in next..next + len {
                    producer.stage(&i);
                    assert!(consumer.try_read().unwrap_err().is_empty());
                }
                producer.commit();

                for i in next..next + len {
                    assert_eq!(consumer.try_read().unwrap(), i);
                }
                next += len;
            }
        }

        #[test]
        fn discard_shows_committed_only(
            batches in prop::collection::vec((1..14u64, any::<bool>()), 0..32),
        ) {
            let (mut producer, mut consumer) = new::<u64>(16);

            let mut next = 0;
            for (len, commit) in batches {
                for i in next..next + len {
                    producer.stage(&i);
                }
                if !commit {
                    producer.discard();
                    assert!(consumer.try_read().unwrap_err().is_empty());
                    continue;
                }
                producer.commit();

                for i in next..next + len {
                    assert_eq!(consumer.try_read().unwrap(), i);
                }
                next += len;
            }
        }

        #[test]
        fn unread_below_reserve_is_readable(read in 0..64u64, unread in 0..=14u64) {
            let (mut producer, mut consumer) = new::<u64>(16);

            for i in 0..read {
                producer.write(&i);
                assert_eq!(consumer.try_read().unwrap(), i);
            }
            for i in 0..unread {
                producer.write(&i);
            }

            for i in 0..unread {
                assert_eq!(consumer.try_read().unwrap(), i);
            }
        }

        #[test]
        fn lag_counts_unread(read in 0..16u64, unread in 17..64u64) {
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
