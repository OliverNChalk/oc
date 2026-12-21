//! Variable-size single-producer broadcast queue (`mcache` + `dcache`).
//!
//! Design and `mcache`/`dcache` naming inspired by Firedancer.
//!
//! A fixed-size ring of 64-byte descriptors (`mcache`) indexes a contiguous
//! byte ring (`dcache`). Each descriptor carries up to [`MAX_META_LEN`] bytes
//! of caller metadata alongside the payload pointer, so a consumer can filter
//! on metadata via [`Consumer::try_read_if`] without touching `dcache`.
//!
//! The producer writes without backpressure. Payloads never split across the
//! end of `dcache`: a payload that would straddle the end jumps to offset 0.
//! If the producer laps a consumer on either `mcache` or `dcache`, the read
//! returns [`ReadError::Lag`] and advances past all published items.
//!
//! After the producer is dropped and the consumer has drained every published
//! item, reads return [`ReadError::Closed`].
//!
//! Payload copies from `dcache` can race with overwrites. The reservation check
//! after the copy detects laps, but a non-atomic data race is undefined
//! behavior in Rust.
//!
//! [`new`] makes a queue for threads in one process; clone the [`Consumer`] for
//! additional readers. [`create`] makes a queue in shared memory for multiple
//! processes; consumers join read-only via [`ShmemRo`].

use std::alloc::{Allocator, Global, Layout};
use std::fmt::{Display, Formatter};
use std::marker::PhantomData;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::ptr::{self, NonNull};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};

use oc_alloc::Page;
use oc_shmem::{Join, Offer, ShmemRo, ShmemRw};
use oc_type_hash::TypeHash;
use zerocopy::{FromBytes, Immutable, IntoBytes};

use crate::shared::{AlignedU64, QUEUE_BROADCAST_VAR, ROLE_CONSUMER};

/// Size in bytes of one descriptor slot in `mcache`.
pub const SLOT_LEN: usize = size_of::<Slot>();

/// Maximum size in bytes of the inline caller metadata `M`.
pub const MAX_META_LEN: usize = 40;

/// Payload alignment in `dcache` and minimum `dcache` capacity in bytes.
pub const DATA_ALIGN: usize = 64;

/// High bit of [`Slot::seq`]; set while the producer is overwriting the slot.
const DIRTY: u64 = 1 << 63;

/// Creates a queue on the heap with `slot_capacity` descriptors and
/// `data_capacity` payload bytes.
///
/// See [`new_in`].
#[must_use]
pub fn new<M>(slot_capacity: usize, data_capacity: usize) -> (Producer<M>, Consumer<M>)
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes,
{
    new_in(slot_capacity, data_capacity, Global)
}

/// Creates a queue allocated with `alloc`.
///
/// # Note
///
/// The producer reserves `dcache` in chunks of `max(data_capacity / 8, 64)`
/// bytes before writing into them, so a consumer can get [`ReadError::Lag`]
/// when more than `data_capacity - max(data_capacity / 8, 64)` bytes behind.
///
/// All pages of the queue are faulted here, so the first lap of writes takes
/// no page faults.
///
/// # Panics
///
/// - If `size_of::<M>() > MAX_META_LEN`.
/// - If `slot_capacity` is not a power of 2 or is 1.
/// - If `data_capacity` is not a power of 2 or is below [`DATA_ALIGN`].
/// - If `alloc` fails.
#[must_use]
pub fn new_in<M, A>(
    slot_capacity: usize,
    data_capacity: usize,
    alloc: A,
) -> (Producer<M, Heap<A>>, Consumer<M, Heap<A>>)
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes,
    A: Allocator,
{
    assert_meta::<M>();
    let (layout, ..) = layout(slot_capacity, data_capacity);
    let Ok(base) = alloc.allocate(layout) else {
        panic!("allocate failed; layout={layout:?}");
    };
    let base = base.cast::<u8>();
    unsafe {
        oc_alloc::prefault(base.as_ptr(), layout.size());
        init(base, slot_capacity, data_capacity);
    }
    let block = Arc::new(Block { base, layout, alloc });

    unsafe {
        (
            Producer::attach(
                base,
                slot_capacity,
                data_capacity,
                Heap { block: Arc::clone(&block) },
            ),
            Consumer::attach(
                base.as_ptr().cast_const(),
                slot_capacity,
                data_capacity,
                1,
                Heap { block },
            ),
        )
    }
}

/// Creates an empty queue in shared memory.
///
/// Returns the read-write mapping for the producer and a read-only fd (on
/// Linux) that consumers map via [`ShmemRo::join`]. The producer joins with
/// [`Producer::join`]; each consumer joins with [`Consumer::join_start`] or
/// [`Consumer::join_live`].
///
/// # Panics
///
/// - If `size_of::<M>() > MAX_META_LEN`.
/// - If `slot_capacity` is not a power of 2 or is 1.
/// - If `data_capacity` is not a power of 2 or is below [`DATA_ALIGN`].
#[must_use]
pub fn create<M>(slot_capacity: usize, data_capacity: usize, page: Page) -> (ShmemRw, OwnedFd)
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes,
{
    assert_meta::<M>();
    let (layout, ..) = layout(slot_capacity, data_capacity);
    // The smallest page, and so the lowest alignment of a mapping, is 4 KiB.
    assert!(layout.align() <= 4096, "alignment is above 4 KiB; align={}", layout.align());
    let (shmem, fd) = ShmemRw::create_ro_fd(layout.size(), page);
    unsafe { init(shmem.as_ptr(), slot_capacity, data_capacity) };

    (shmem, fd)
}

/// Returns the hash of the shared memory layout of a queue with metadata `M`.
#[must_use]
pub const fn hash<M>() -> u64
where
    M: TypeHash,
{
    assert_meta::<M>();

    oc_type_hash::mix(
        oc_type_hash::mix(oc_type_hash::mix(Header::HASH, Slot::HASH), M::HASH),
        QUEUE_BROADCAST_VAR,
    )
}

/// Creates a queue in shared memory, joins it as the producer, and returns a
/// shareable [`ConsumerFd`] to offer to IPC clients.
///
/// On Linux, the underlying fd is sealed read-only; on macOS (development
/// only), it remains writable (see [`ShmemRw::create_ro_fd`]).
///
/// # Panics
///
/// See [`create`].
#[must_use]
pub fn offer_consumer<M>(
    slot_capacity: usize,
    data_capacity: usize,
    page: Page,
) -> (Producer<M, ShmemRw>, ConsumerFd<M>)
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes + TypeHash,
{
    let (shmem, fd) = create::<M>(slot_capacity, data_capacity, page);
    let producer = unsafe { Producer::join(shmem) }.unwrap();

    (producer, ConsumerFd { fd, _marker: PhantomData })
}

/// Shareable IPC handle that lets clients join as [`Consumer<M, ShmemRo>`].
///
/// Implements [`Offer`] by shared reference (`&ConsumerFd<M>`) so the same
/// handle can be offered to many clients. On Linux, the underlying fd is sealed
/// read-only; on macOS (development only), it remains writable.
pub struct ConsumerFd<M> {
    fd: OwnedFd,
    _marker: PhantomData<fn() -> M>,
}

impl<M> ConsumerFd<M>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes + TypeHash,
{
    /// Wire hash expected from a client joining with [`live`] or [`start`].
    pub const HASH: u64 = oc_type_hash::mix(hash::<M>(), ROLE_CONSUMER);

    /// Maps this queue read-only and joins it at sequence number 1.
    ///
    /// # Errors
    ///
    /// If `fstat` or `mmap` fails.
    pub fn join_start(&self) -> std::io::Result<Consumer<M, ShmemRo>> {
        let shmem = ShmemRo::join(&self.fd)?;

        Ok(unsafe { Consumer::join_start(shmem) }.unwrap())
    }

    /// Maps this queue read-only and joins it at the next unpublished item.
    ///
    /// # Errors
    ///
    /// If `fstat` or `mmap` fails.
    pub fn join_live(&self) -> std::io::Result<Consumer<M, ShmemRo>> {
        let shmem = ShmemRo::join(&self.fd)?;

        Ok(unsafe { Consumer::join_live(shmem) }.unwrap())
    }
}

unsafe impl<M> Offer for &ConsumerFd<M>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes + TypeHash,
{
    const HASH: u64 = ConsumerFd::<M>::HASH;

    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

/// [`Join`] descriptor for joining a [`broadcast_var`](self) queue read-only
/// at the next unpublished item.
pub struct LiveJoin<M>(PhantomData<fn() -> M>);

/// Returns a [`Join`] descriptor for joining a [`Consumer<M, ShmemRo>`] at the
/// next unpublished item.
#[must_use]
pub const fn live<M>() -> LiveJoin<M>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes + TypeHash,
{
    LiveJoin(PhantomData)
}

unsafe impl<M> Join for LiveJoin<M>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes + TypeHash,
{
    const HASH: u64 = ConsumerFd::<M>::HASH;
    type Shmem = ShmemRo;
    type Endpoint = Consumer<M, ShmemRo>;
    type Error = JoinError;

    unsafe fn join(self, shmem: ShmemRo) -> Result<Self::Endpoint, Self::Error> {
        unsafe { Consumer::join_live(shmem) }
    }
}

/// [`Join`] descriptor for joining a [`broadcast_var`](self) queue read-only
/// at sequence number 1.
pub struct StartJoin<M>(PhantomData<fn() -> M>);

/// Returns a [`Join`] descriptor for joining a [`Consumer<M, ShmemRo>`] at
/// sequence number 1.
#[must_use]
pub const fn start<M>() -> StartJoin<M>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes + TypeHash,
{
    StartJoin(PhantomData)
}

unsafe impl<M> Join for StartJoin<M>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes + TypeHash,
{
    const HASH: u64 = ConsumerFd::<M>::HASH;
    type Shmem = ShmemRo;
    type Endpoint = Consumer<M, ShmemRo>;
    type Error = JoinError;

    unsafe fn join(self, shmem: ShmemRo) -> Result<Self::Endpoint, Self::Error> {
        unsafe { Consumer::join_start(shmem) }
    }
}

/// Returns the total byte footprint of a queue with `slot_capacity` slots and
/// `data_capacity` payload bytes.
///
/// # Panics
///
/// - If `slot_capacity` is not a power of 2 or is 1.
/// - If `data_capacity` is not a power of 2 or is below [`DATA_ALIGN`].
#[must_use]
pub fn footprint(slot_capacity: usize, data_capacity: usize) -> usize {
    layout(slot_capacity, data_capacity).0.size()
}

const fn assert_meta<M>() {
    const {
        assert!(size_of::<M>() <= MAX_META_LEN, "metadata exceeds MAX_META_LEN");
    }
}

const fn meta_words<M>() -> usize {
    assert_meta::<M>();

    size_of::<M>().div_ceil(size_of::<u64>())
}

/// Returns the layout of a queue and the byte offsets of `mcache` and `dcache`.
fn layout(slot_capacity: usize, data_capacity: usize) -> (Layout, usize, usize) {
    assert!(
        slot_capacity.is_power_of_two(),
        "slot_capacity must be a power of 2; slot_capacity={slot_capacity}"
    );
    assert!(
        slot_capacity > 1,
        "slot_capacity 1 has no readable slot; slot_capacity={slot_capacity}"
    );
    assert!(
        data_capacity.is_power_of_two(),
        "data_capacity must be a power of 2; data_capacity={data_capacity}"
    );
    assert!(
        data_capacity >= DATA_ALIGN,
        "data_capacity below DATA_ALIGN; data_capacity={data_capacity}"
    );

    try_layout(slot_capacity, data_capacity).unwrap()
}

/// Returns the layout and offsets of `mcache` and `dcache`, attributing layout
/// overflow to the offending capacity.
const fn try_layout(
    slot_capacity: usize,
    data_capacity: usize,
) -> Result<(Layout, usize, usize), JoinError> {
    let Ok(slots) = Layout::array::<Slot>(slot_capacity) else {
        return Err(JoinError::SlotCapacity(slot_capacity as u64));
    };
    let Ok((with_slots, slots_offset)) = Layout::new::<Header>().extend(slots) else {
        return Err(JoinError::SlotCapacity(slot_capacity as u64));
    };
    let Ok(data) = Layout::from_size_align(data_capacity, DATA_ALIGN) else {
        return Err(JoinError::DataCapacity(data_capacity as u64));
    };
    let Ok((full, data_offset)) = with_slots.extend(data) else {
        return Err(JoinError::DataCapacity(data_capacity as u64));
    };

    Ok((full, slots_offset, data_offset))
}

/// Validates the header in a mapping of `len` bytes and returns
/// `(slot_capacity, data_capacity)`. Reads each capacity once: the other
/// process can mutate them.
fn check(base: *const u8, len: usize) -> Result<(usize, usize), JoinError> {
    assert!(
        base.addr().is_multiple_of(align_of::<Header>()),
        "queue is not aligned; align={}",
        align_of::<Header>()
    );
    if len < size_of::<Header>() {
        return Err(JoinError::Short { need: size_of::<Header>(), len });
    }
    #[allow(clippy::cast_ptr_alignment)]
    let header = unsafe { &*base.cast::<Header>() };
    let slot_capacity = header.slot_capacity.load(Ordering::Relaxed);
    if !slot_capacity.is_power_of_two() || slot_capacity <= 1 {
        return Err(JoinError::SlotCapacity(slot_capacity));
    }
    let data_capacity = header.data_capacity.load(Ordering::Relaxed);
    if !data_capacity.is_power_of_two() || data_capacity < DATA_ALIGN as u64 {
        return Err(JoinError::DataCapacity(data_capacity));
    }
    let slot_cap =
        usize::try_from(slot_capacity).map_err(|_| JoinError::SlotCapacity(slot_capacity))?;
    let data_cap =
        usize::try_from(data_capacity).map_err(|_| JoinError::DataCapacity(data_capacity))?;
    let (full, ..) = try_layout(slot_cap, data_cap)?;
    if full.size() > len {
        return Err(JoinError::Short { need: full.size(), len });
    }

    Ok((slot_cap, data_cap))
}

/// Initializes the header and zeros every `mcache` slot so all initial
/// sequences read as empty (`0`).
///
/// # Safety
///
/// `base` must be valid for writes of the [`layout`] of this queue.
unsafe fn init(base: NonNull<u8>, slot_capacity: usize, data_capacity: usize) {
    let (_, slots_offset, _) = layout(slot_capacity, data_capacity);
    let header = Header {
        data_reserved: AlignedU64::new(0),
        head_seq: AlignedU64::new(0),
        closed: AtomicBool::new(false),
        _pad: [0; 7],
        slot_capacity: AtomicU64::new(slot_capacity as u64),
        data_capacity: AtomicU64::new(data_capacity as u64),
    };
    unsafe {
        base.cast::<Header>().write(header);
        ptr::write_bytes(base.as_ptr().add(slots_offset), 0, slot_capacity * SLOT_LEN);
    }
}

#[derive(TypeHash)]
#[repr(C)]
struct Header {
    /// Exclusive monotonic byte count reserved in `dcache`.
    data_reserved: AlignedU64,
    /// Latest published 1-based sequence number (`0` when empty).
    head_seq: AlignedU64,
    /// Set when the producer is dropped.
    closed: AtomicBool,
    _pad: [u8; 7],
    /// Number of slots in `mcache`. Atomic: the other process can write it.
    slot_capacity: AtomicU64,
    /// Number of bytes in `dcache`. Atomic: the other process can write it.
    data_capacity: AtomicU64,
}

const _: () = assert!(size_of::<Header>() == 384);
const _: () = assert!(align_of::<Header>() == 128);

#[derive(TypeHash)]
#[repr(C, align(64))]
struct Slot {
    /// 1-based monotonic sequence number; bit 63 ([`DIRTY`]) is set while the
    /// producer is updating this slot.
    seq: AtomicU64,
    /// Caller inline metadata `M`, stored as atomic words so concurrent reads
    /// during a lap are data-race-free.
    meta: [AtomicU64; 5],
    /// Monotonic byte offset in `dcache` (`0` when payload length is 0).
    pos: AtomicU64,
    /// Payload length in bytes.
    len: AtomicU64,
}

const _: () = assert!(size_of::<Slot>() == 64);
const _: () = assert!(align_of::<Slot>() == 64);

/// Performs an acquire load using only a relaxed atomic load plus an acquire
/// fence.
///
/// Rust's atomic contract only permits relaxed loads on read-only
/// (`PROT_READ`) shared-memory mappings.
#[inline]
fn load_acquire_u64(atom: &AtomicU64) -> u64 {
    let val = atom.load(Ordering::Relaxed);
    fence(Ordering::Acquire);

    val
}

/// See [`load_acquire_u64`].
#[inline]
fn load_acquire_bool(atom: &AtomicBool) -> bool {
    let val = atom.load(Ordering::Relaxed);
    fence(Ordering::Acquire);

    val
}

/// Queue memory from an allocator, shared by the producer and consumers.
pub struct Heap<A = Global>
where
    A: Allocator,
{
    block: Arc<Block<A>>,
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

/// Producer pointers into a queue that `_storage` keeps mapped.
struct WriteRing<S> {
    header: NonNull<Header>,
    slots: *const Slot,
    data: *mut u8,
    slot_mask: u64,
    data_capacity: u64,
    data_mask: u64,
    _storage: S,
}

unsafe impl<S> Send for WriteRing<S> where S: Send {}

impl<S> WriteRing<S> {
    /// # Safety
    ///
    /// `base` must hold an initialized queue of `(slot_capacity,
    /// data_capacity)` valid for writes while `storage` lives.
    unsafe fn attach(
        base: NonNull<u8>,
        slot_capacity: usize,
        data_capacity: usize,
        storage: S,
    ) -> Self {
        assert!(
            base.addr().get().is_multiple_of(align_of::<Header>()),
            "queue is not aligned; align={}",
            align_of::<Header>()
        );
        let (_, slots_offset, data_offset) = layout(slot_capacity, data_capacity);

        Self {
            header: base.cast(),
            slots: unsafe { base.as_ptr().add(slots_offset) }.cast(),
            data: unsafe { base.as_ptr().add(data_offset) },
            slot_mask: slot_capacity as u64 - 1,
            data_capacity: data_capacity as u64,
            data_mask: data_capacity as u64 - 1,
            _storage: storage,
        }
    }

    #[inline]
    const fn header(&self) -> &Header {
        unsafe { self.header.as_ref() }
    }

    #[inline]
    const fn slot(&self, seq: u64) -> &Slot {
        unsafe { &*self.slots.add((seq & self.slot_mask) as usize) }
    }
}

/// Consumer pointers into a queue that `storage` keeps mapped read-only.
struct ReadRing<S> {
    header: *const Header,
    slots: *const Slot,
    data: *const u8,
    slot_mask: u64,
    data_capacity: u64,
    data_mask: u64,
    storage: S,
}

unsafe impl<S> Send for ReadRing<S> where S: Send {}

impl<S> ReadRing<S> {
    /// # Safety
    ///
    /// `base` must hold an initialized queue of `(slot_capacity,
    /// data_capacity)` valid for reads while `storage` lives.
    unsafe fn attach(
        base: *const u8,
        slot_capacity: usize,
        data_capacity: usize,
        storage: S,
    ) -> Self {
        assert!(
            base.addr().is_multiple_of(align_of::<Header>()),
            "queue is not aligned; align={}",
            align_of::<Header>()
        );
        let (_, slots_offset, data_offset) = layout(slot_capacity, data_capacity);

        Self {
            header: base.cast(),
            slots: unsafe { base.add(slots_offset) }.cast(),
            data: unsafe { base.add(data_offset) },
            slot_mask: slot_capacity as u64 - 1,
            data_capacity: data_capacity as u64,
            data_mask: data_capacity as u64 - 1,
            storage,
        }
    }

    #[inline]
    const fn header(&self) -> &Header {
        unsafe { &*self.header }
    }

    #[inline]
    const fn slot(&self, seq: u64) -> &Slot {
        unsafe { &*self.slots.add((seq & self.slot_mask) as usize) }
    }
}

/// Single producer for a variable-size broadcast queue.
pub struct Producer<M, S = Heap>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes,
{
    ring: WriteRing<S>,
    /// Next 1-based sequence number to publish.
    next_seq: u64,
    /// Monotonic byte cursor in `dcache`.
    data_write: u64,
    /// Local copy of `header.data_reserved`.
    data_reserved: u64,
    /// Minimum chunk size for advancing `data_reserved`.
    reserve_step: u64,
    _meta: PhantomData<M>,
}

impl<M, S> Producer<M, S>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes,
{
    /// # Safety
    ///
    /// - See [`WriteRing::attach`].
    /// - The queue must have no other producer.
    unsafe fn attach(
        base: NonNull<u8>,
        slot_capacity: usize,
        data_capacity: usize,
        storage: S,
    ) -> Self {
        assert_meta::<M>();
        let ring = unsafe { WriteRing::attach(base, slot_capacity, data_capacity, storage) };
        let head = ring.header().head_seq.load(Ordering::Acquire);
        let data_reserved = ring.header().data_reserved.load(Ordering::Acquire);
        let reserve_step = std::cmp::max(ring.data_capacity / 8, DATA_ALIGN as u64);

        Self {
            ring,
            next_seq: head + 1,
            data_write: data_reserved,
            data_reserved,
            reserve_step,
            _meta: PhantomData,
        }
    }

    /// Next 1-based sequence number that the next write will publish.
    #[must_use]
    #[inline]
    pub const fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Writes `meta` and `payload` to the queue and returns the published
    /// 1-based sequence number. Never blocks; may overwrite unread data.
    ///
    /// # Panics
    ///
    /// If `payload.len()` exceeds `dcache` capacity.
    #[inline]
    pub fn write(&mut self, meta: &M, payload: &[u8]) -> u64 {
        self.write_vectored(meta, &[payload])
    }

    /// Writes `meta` and the concatenation of `bufs` as one contiguous payload
    /// in `dcache`, returning the published 1-based sequence number. Never
    /// blocks; may overwrite unread data.
    ///
    /// An empty payload skips `dcache` completely.
    ///
    /// # Panics
    ///
    /// If the total payload length exceeds `dcache` capacity.
    #[inline]
    pub fn write_vectored(&mut self, meta: &M, bufs: &[&[u8]]) -> u64 {
        let mut len = 0usize;
        for buf in bufs {
            len = len.checked_add(buf.len()).unwrap();
        }
        assert!(
            (len as u64) <= self.ring.data_capacity,
            "payload exceeds dcache capacity; len={len}; data_capacity={}",
            self.ring.data_capacity
        );

        let pos = if len == 0 {
            0
        } else {
            let aligned = len.next_multiple_of(DATA_ALIGN) as u64;
            let offset = self.data_write & self.ring.data_mask;
            // Payloads never split across the end of `dcache`.
            let actual_pos = if offset + (len as u64) > self.ring.data_capacity {
                (self.data_write | self.ring.data_mask) + 1
            } else {
                self.data_write
            };
            let next_pos = actual_pos + aligned;

            if next_pos > self.data_reserved {
                let reserve = std::cmp::max(actual_pos + self.reserve_step, next_pos);
                self.data_reserved = reserve;
                self.ring
                    .header()
                    .data_reserved
                    .store(reserve, Ordering::Release);
                // Order the reservation update before writing into `dcache`.
                fence(Ordering::AcqRel);
            }

            let mut dst = unsafe {
                self.ring
                    .data
                    .add((actual_pos & self.ring.data_mask) as usize)
            };
            for buf in bufs {
                if !buf.is_empty() {
                    unsafe {
                        ptr::copy_nonoverlapping(buf.as_ptr(), dst, buf.len());
                        dst = dst.add(buf.len());
                    }
                }
            }
            self.data_write = next_pos;

            actual_pos
        };

        let seq = self.next_seq;
        assert!(seq < DIRTY, "sequence number overflow");

        let mut words = [0u64; 5];
        words.as_mut_bytes()[..size_of::<M>()].copy_from_slice(meta.as_bytes());

        let slot = self.ring.slot(seq);
        // Mark the slot dirty before overwriting fields from the prior lap.
        slot.seq.store(seq | DIRTY, Ordering::Relaxed);
        fence(Ordering::AcqRel);

        for (idx, word) in words.iter().take(meta_words::<M>()).enumerate() {
            slot.meta[idx].store(*word, Ordering::Relaxed);
        }
        slot.pos.store(pos, Ordering::Relaxed);
        slot.len.store(len as u64, Ordering::Relaxed);

        // Publish the slot and all preceding `dcache` writes.
        slot.seq.store(seq, Ordering::Release);
        self.ring.header().head_seq.store(seq, Ordering::Release);
        self.next_seq = seq + 1;

        seq
    }
}

impl<M> Producer<M, ShmemRw>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes,
{
    /// Joins the queue in `shmem` as its producer.
    ///
    /// # Errors
    ///
    /// If the header capacities are invalid or the queue does not fit in
    /// `shmem`.
    ///
    /// # Safety
    ///
    /// - `shmem` must hold a queue with metadata `M` from [`create`].
    /// - The queue must have had no producer before: dropping a producer closes
    ///   the queue permanently.
    pub unsafe fn join(shmem: ShmemRw) -> Result<Self, JoinError> {
        let (slot_capacity, data_capacity) =
            check(shmem.as_ptr().as_ptr().cast_const(), shmem.len())?;

        Ok(unsafe { Self::attach(shmem.as_ptr(), slot_capacity, data_capacity, shmem) })
    }
}

impl<M, S> Drop for Producer<M, S>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes,
{
    fn drop(&mut self) {
        self.ring.header().closed.store(true, Ordering::Release);
    }
}

/// One record read from a [`Consumer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Item<M> {
    /// 1-based monotonic sequence number assigned by the producer.
    pub seq: u64,
    /// Inline metadata stored in the descriptor.
    pub meta: M,
    /// Payload length copied into the caller's buffer (`0` if empty).
    pub len: usize,
}

/// Outcome of [`Consumer::try_read_if`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Read<M> {
    /// Filter accepted the record and its payload was copied.
    Item(Item<M>),
    /// Filter rejected the record; `dcache` was not touched.
    Skipped,
}

/// Unreliable broadcast consumer with read-only access to `mcache` and
/// `dcache`.
pub struct Consumer<M, S = Heap>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes,
{
    ring: ReadRing<S>,
    /// Next 1-based sequence number expected by this consumer.
    next_seq: u64,
    _meta: PhantomData<M>,
}

impl<M, S> Consumer<M, S>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes,
{
    /// # Safety
    ///
    /// - See [`ReadRing::attach`].
    /// - The producer must write only valid `M`.
    unsafe fn attach(
        base: *const u8,
        slot_capacity: usize,
        data_capacity: usize,
        start_seq: u64,
        storage: S,
    ) -> Self {
        assert_meta::<M>();
        let ring = unsafe { ReadRing::attach(base, slot_capacity, data_capacity, storage) };

        Self { ring, next_seq: start_seq, _meta: PhantomData }
    }

    /// Next 1-based sequence number this consumer expects to read.
    #[must_use]
    #[inline]
    pub const fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Reads the next record unconditionally, copying its payload into `out`.
    ///
    /// # Errors
    ///
    /// See [`Self::try_read_if`].
    #[inline]
    pub fn try_read(&mut self, out: &mut [u8]) -> Result<Item<M>, ReadError> {
        match self.try_read_if(|_| true, out)? {
            Read::Item(item) => Ok(item),
            Read::Skipped => unreachable!(),
        }
    }

    /// Reads the next descriptor and passes its metadata to `want`.
    ///
    /// If `want` returns `false`, advances past the record and returns
    /// [`Read::Skipped`] without touching `dcache`. Otherwise copies the
    /// payload into `out` and verifies that `dcache` did not lap this record.
    ///
    /// # Errors
    ///
    /// - [`ReadError::Empty`] if the next sequence number is not published yet.
    /// - [`ReadError::Closed`] if the producer was dropped and no unread items
    ///   remain.
    /// - [`ReadError::Lag`] if the producer lapped this consumer on `mcache` or
    ///   `dcache`; advances past all currently published items.
    /// - [`ReadError::BufferTooSmall`] if `out` is shorter than the payload;
    ///   does not advance the cursor so the caller can retry with a larger
    ///   buffer.
    #[inline]
    pub fn try_read_if(
        &mut self,
        want: impl FnOnce(&M) -> bool,
        out: &mut [u8],
    ) -> Result<Read<M>, ReadError> {
        let expected = self.next_seq;
        let slot = self.ring.slot(expected);
        let mut found = load_acquire_u64(&slot.seq);

        if found != expected {
            let clean = found & !DIRTY;
            if clean > expected {
                return Err(self.lag());
            }
            let header = self.ring.header();
            if load_acquire_bool(&header.closed) {
                let final_seq = load_acquire_u64(&header.head_seq);
                if expected > final_seq {
                    return Err(ReadError::Closed);
                }
                // A final write can land right before `closed` is set.
                found = load_acquire_u64(&slot.seq);
                if found != expected {
                    let clean_retry = found & !DIRTY;
                    if clean_retry > expected {
                        return Err(self.lag());
                    }

                    return Err(ReadError::Empty);
                }
            } else {
                return Err(ReadError::Empty);
            }
        }

        // Load descriptor words from the same 64 B cache line.
        let mut words = [0u64; 5];
        for (idx, word) in words.iter_mut().take(meta_words::<M>()).enumerate() {
            *word = slot.meta[idx].load(Ordering::Relaxed);
        }
        let pos = slot.pos.load(Ordering::Relaxed);
        let len = slot.len.load(Ordering::Relaxed) as usize;

        // Verify the slot was not overwritten before constructing `M` or
        // trusting `pos` and `len`.
        fence(Ordering::Acquire);
        let confirm = slot.seq.load(Ordering::Relaxed);
        if confirm != expected {
            return Err(self.lag());
        }

        let (meta, _) = M::read_from_prefix(words.as_bytes()).unwrap();
        if !want(&meta) {
            self.next_seq = expected + 1;

            return Ok(Read::Skipped);
        }

        if len == 0 {
            self.next_seq = expected + 1;

            return Ok(Read::Item(Item { seq: expected, meta, len: 0 }));
        }
        if len > out.len() {
            return Err(ReadError::BufferTooSmall { need: len, have: out.len() });
        }

        let offset = (pos & self.ring.data_mask) as usize;
        debug_assert!(offset + len <= self.ring.data_capacity as usize);
        unsafe {
            ptr::copy_nonoverlapping(self.ring.data.add(offset), out.as_mut_ptr(), len);
        }

        // Order the payload copy before checking the `dcache` reservation.
        fence(Ordering::Acquire);
        let reserved = self.ring.header().data_reserved.load(Ordering::Relaxed);
        if reserved.wrapping_sub(pos) > self.ring.data_capacity {
            return Err(self.lag());
        }

        self.next_seq = expected + 1;

        Ok(Read::Item(Item { seq: expected, meta, len }))
    }

    /// Returns the highest published sequence number visible across the header
    /// and `mcache`, never counting an in-flight `DIRTY` write as published.
    fn latest_published(&self) -> u64 {
        let head = load_acquire_u64(&self.ring.header().head_seq);
        let next = head + 1;
        let found = load_acquire_u64(&self.ring.slot(next).seq);
        if found == next {
            return next;
        }
        let clean = found & !DIRTY;
        if clean > next {
            // Producer lapped `next` between the two loads; take the higher of
            // a fresh `head_seq` and the highest published sequence implied by
            // `found`.
            let seen_pub = if found & DIRTY == 0 { clean } else { clean - 1 };
            let head = load_acquire_u64(&self.ring.header().head_seq);

            return std::cmp::max(head, seen_pub);
        }

        head
    }

    #[cold]
    fn lag(&mut self) -> ReadError {
        let latest = std::cmp::max(self.latest_published(), self.next_seq);
        let missed = latest - self.next_seq + 1;
        self.next_seq = latest + 1;

        ReadError::Lag(missed)
    }
}

impl<M, A> Clone for Consumer<M, Heap<A>>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes,
    A: Allocator,
{
    fn clone(&self) -> Self {
        Self {
            ring: ReadRing {
                header: self.ring.header,
                slots: self.ring.slots,
                data: self.ring.data,
                slot_mask: self.ring.slot_mask,
                data_capacity: self.ring.data_capacity,
                data_mask: self.ring.data_mask,
                storage: Heap { block: Arc::clone(&self.ring.storage.block) },
            },
            next_seq: self.next_seq,
            _meta: PhantomData,
        }
    }
}

impl<M> Consumer<M, ShmemRo>
where
    M: Copy + Send + IntoBytes + Immutable + FromBytes,
{
    /// Joins the queue in `shmem` read-only at sequence number 1.
    ///
    /// Use this when attaching before the producer starts (e.g. a storage
    /// thread that must not miss initial records).
    ///
    /// # Errors
    ///
    /// If the header capacities are invalid or the queue does not fit in
    /// `shmem`.
    ///
    /// # Safety
    ///
    /// - `shmem` must hold a queue with metadata `M` from [`create`].
    /// - The producer must write only valid `M` and keep header capacities
    ///   unchanged.
    pub unsafe fn join_start(shmem: ShmemRo) -> Result<Self, JoinError> {
        let (slot_capacity, data_capacity) = check(shmem.as_ptr(), shmem.len())?;

        Ok(unsafe { Self::attach(shmem.as_ptr(), slot_capacity, data_capacity, 1, shmem) })
    }

    /// Joins the queue in `shmem` read-only at the next unpublished item.
    ///
    /// # Errors
    ///
    /// If the header capacities are invalid or the queue does not fit in
    /// `shmem`.
    ///
    /// # Safety
    ///
    /// See [`Self::join_start`].
    pub unsafe fn join_live(shmem: ShmemRo) -> Result<Self, JoinError> {
        let mut consumer = unsafe { Self::join_start(shmem)? };
        consumer.next_seq = consumer.latest_published() + 1;

        Ok(consumer)
    }
}

/// An error from [`Producer::join`], [`Consumer::join_start`], or
/// [`Consumer::join_live`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinError {
    /// The slot capacity in the header is not a power of 2 above 1, or the
    /// `mcache` layout overflows.
    SlotCapacity(u64),
    /// The data capacity in the header is not a power of 2 >= [`DATA_ALIGN`],
    /// or the `dcache` layout overflows.
    DataCapacity(u64),
    /// The mapping is shorter than the queue.
    Short { need: usize, len: usize },
}

impl Display for JoinError {
    fn fmt(&self, fmt: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SlotCapacity(capacity) => {
                write!(fmt, "Bad slot capacity; slot_capacity={capacity}")
            }
            Self::DataCapacity(capacity) => {
                write!(fmt, "Bad data capacity; data_capacity={capacity}")
            }
            Self::Short { need, len } => {
                write!(fmt, "Mapping shorter than queue; need={need}; len={len}")
            }
        }
    }
}

impl std::error::Error for JoinError {}

/// An error from [`Consumer::try_read`] or [`Consumer::try_read_if`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadError {
    /// The next item has not been published yet.
    Empty,
    /// The producer lapped this consumer, which missed this many items.
    Lag(u64),
    /// The producer was dropped and no unread items remain.
    Closed,
    /// The caller's buffer is shorter than the payload of the next record.
    BufferTooSmall { need: usize, have: usize },
}

impl ReadError {
    #[must_use]
    #[inline]
    pub const fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }
}

impl Display for ReadError {
    fn fmt(&self, fmt: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(fmt, "Empty queue"),
            Self::Lag(missed) => write!(fmt, "Consumer lapped; missed={missed}"),
            Self::Closed => write!(fmt, "Producer dropped"),
            Self::BufferTooSmall { need, have } => {
                write!(fmt, "Buffer too small; need={need}; have={have}")
            }
        }
    }
}

impl std::error::Error for ReadError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, Copy, PartialEq, Eq, TypeHash, IntoBytes, Immutable, FromBytes)]
    #[repr(C)]
    struct TestMeta {
        sig: u64,
        time: u64,
        kind: u8,
        pad: [u8; 7],
    }

    #[test]
    fn u128_metadata_round_trip() {
        let (mut producer, mut consumer) = new::<u128>(4, 256);
        let mut buf = [0u8; 32];
        let val = 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210u128;

        producer.write(&val, b"wide");
        let item = consumer.try_read(&mut buf).unwrap();
        assert_eq!(item, Item { seq: 1, meta: val, len: 4 });
        assert_eq!(&buf[..4], b"wide");
    }

    #[test]
    fn write_and_read_single() {
        let (mut producer, mut consumer) = new::<u64>(4, 512);
        let mut buf = [0u8; 64];

        let seq = producer.write(&99, b"hello");
        assert_eq!(seq, 1);

        let item = consumer.try_read(&mut buf).unwrap();
        assert_eq!(item, Item { seq: 1, meta: 99, len: 5 });
        assert_eq!(&buf[..item.len], b"hello");
        assert!(consumer.try_read(&mut buf).unwrap_err().is_empty());
    }

    #[test]
    fn write_vectored_and_empty_payload() {
        let (mut producer, mut consumer) = new::<u64>(4, 512);
        let mut buf = [0u8; 64];

        assert_eq!(producer.write(&1, &[]), 1);
        assert_eq!(producer.write_vectored(&2, &[b"foo", b"", b"bar", b"baz"]), 2);

        let first = consumer.try_read(&mut buf).unwrap();
        assert_eq!(first, Item { seq: 1, meta: 1, len: 0 });

        let second = consumer.try_read(&mut buf).unwrap();
        assert_eq!(second, Item { seq: 2, meta: 2, len: 9 });
        assert_eq!(&buf[..second.len], b"foobarbaz");
    }

    #[test]
    fn zero_sized_metadata() {
        let (mut producer, mut consumer) = new::<()>(4, 256);
        let mut buf = [0u8; 32];

        producer.write(&(), b"abc");
        let item = consumer.try_read(&mut buf).unwrap();
        assert_eq!(item, Item { seq: 1, meta: (), len: 3 });
        assert_eq!(&buf[..3], b"abc");
    }

    #[test]
    fn dcache_wrap_never_splits_payload() {
        // 512 B dcache with 64 B alignment: 4 writes of 100 B (aligned 128 B)
        // fill 0..512, then a 150 B payload wraps cleanly to offset 0.
        let (mut producer, mut consumer) = new::<u64>(16, 512);
        let mut buf = [0u8; 256];

        for idx in 0..20u64 {
            let payload_len = if idx % 3 == 0 { 150 } else { 100 };
            let payload = vec![idx as u8; payload_len];
            let seq = producer.write(&idx, &payload);
            let item = consumer.try_read(&mut buf).unwrap();
            assert_eq!(item.seq, seq);
            assert_eq!(item.meta, idx);
            assert_eq!(item.len, payload_len);
            assert_eq!(&buf[..item.len], payload.as_slice());
        }
    }

    #[test]
    fn heap_cloned_consumers_read_independently() {
        let (mut producer, mut full) = new::<u64>(8, 512);
        let mut filtered = full.clone();

        producer.write(&1, b"skip");
        producer.write(&2, b"keep");
        drop(producer);

        let mut buf_full = [0u8; 16];
        let first = full.try_read(&mut buf_full).unwrap();
        assert_eq!(first, Item { seq: 1, meta: 1, len: 4 });
        assert_eq!(&buf_full[..4], b"skip");

        // Cloning after advancing copies the cursor independently.
        let mut forked = full.clone();
        assert_eq!(forked.next_seq(), 2);

        let second = full.try_read(&mut buf_full).unwrap();
        assert_eq!(second, Item { seq: 2, meta: 2, len: 4 });
        assert_eq!(&buf_full[..4], b"keep");
        assert_eq!(full.try_read(&mut buf_full), Err(ReadError::Closed));

        let mut buf_forked = [0u8; 16];
        assert_eq!(forked.try_read(&mut buf_forked).unwrap(), second);
        assert_eq!(&buf_forked[..4], b"keep");
        assert_eq!(forked.try_read(&mut buf_forked), Err(ReadError::Closed));

        assert_eq!(filtered.try_read_if(|meta| *meta == 2, &mut []).unwrap(), Read::Skipped);
        let mut buf_filtered = [0u8; 16];
        assert_eq!(
            filtered
                .try_read_if(|meta| *meta == 2, &mut buf_filtered)
                .unwrap(),
            Read::Item(second)
        );
        assert_eq!(&buf_filtered[..4], b"keep");
        assert_eq!(filtered.try_read(&mut buf_filtered), Err(ReadError::Closed));
    }

    #[test]
    fn filter_skips_without_buffer() {
        let (mut producer, mut consumer) = new::<u64>(8, 512);

        producer.write(&1, b"skip-me-even-with-empty-out");
        producer.write(&2, b"keep");

        // Passing an empty buffer proves skipped records never check or copy
        // from `dcache`.
        assert_eq!(consumer.try_read_if(|meta| *meta == 2, &mut []).unwrap(), Read::Skipped);

        let mut buf = [0u8; 16];
        let kept = consumer.try_read_if(|meta| *meta == 2, &mut buf).unwrap();
        assert_eq!(kept, Read::Item(Item { seq: 2, meta: 2, len: 4 }));
        assert_eq!(&buf[..4], b"keep");
    }

    #[test]
    fn buffer_too_small_preserves_cursor() {
        let (mut producer, mut consumer) = new::<u64>(4, 512);

        producer.write(&7, b"12345678");
        let mut small = [0u8; 4];
        assert_eq!(
            consumer.try_read(&mut small),
            Err(ReadError::BufferTooSmall { need: 8, have: 4 })
        );
        assert_eq!(consumer.next_seq(), 1);

        let mut large = [0u8; 8];
        let item = consumer.try_read(&mut large).unwrap();
        assert_eq!(item, Item { seq: 1, meta: 7, len: 8 });
        assert_eq!(&large, b"12345678");
    }

    #[test]
    fn mcache_lag_and_recovery() {
        let (mut producer, mut consumer) = new::<u64>(4, 4096);
        let mut buf = [0u8; 64];

        for idx in 1..=6u64 {
            producer.write(&idx, &idx.to_le_bytes());
        }

        // Slots 1..=4 were overwritten by 5..=6; consumer missed 1..=6.
        assert_eq!(consumer.try_read(&mut buf), Err(ReadError::Lag(6)));
        assert_eq!(consumer.next_seq(), 7);
        assert!(consumer.try_read(&mut buf).unwrap_err().is_empty());

        producer.write(&7, b"fresh");
        let item = consumer.try_read(&mut buf).unwrap();
        assert_eq!(item, Item { seq: 7, meta: 7, len: 5 });
        assert_eq!(&buf[..5], b"fresh");
    }

    #[test]
    fn dcache_lag_before_mcache_lag() {
        // Huge mcache (64 slots), tiny dcache (256 B, reserve_step = 64 B).
        let (mut producer, mut consumer) = new::<u64>(64, 256);
        let mut buf = [0u8; 128];

        // 5 payloads of 64 B = 320 B > 256 B dcache, while mcache still holds
        // slot 1.
        for idx in 1..=5u64 {
            producer.write(&idx, &[idx as u8; 64]);
        }

        assert_eq!(consumer.try_read(&mut buf), Err(ReadError::Lag(5)));
        assert_eq!(consumer.next_seq(), 6);

        producer.write(&6, b"after-lag");
        let item = consumer.try_read(&mut buf).unwrap();
        assert_eq!(item, Item { seq: 6, meta: 6, len: 9 });
        assert_eq!(&buf[..9], b"after-lag");
    }

    #[test]
    fn lag_does_not_skip_dirty_in_flight_slot() {
        let (mut producer, mut consumer) = new::<u64>(2, 256);
        let mut buf = [0u8; 64];

        producer.write(&1, b"one");
        producer.write(&2, b"two");

        // Simulate the producer marking slot(3) (which shares slot(1)) dirty
        // before publishing record 3.
        producer
            .ring
            .slot(3)
            .seq
            .store(3 | DIRTY, Ordering::Relaxed);

        // Consumer missed 1..=2, not the unpublished 3.
        assert_eq!(consumer.try_read(&mut buf), Err(ReadError::Lag(2)));
        assert_eq!(consumer.next_seq(), 3);
        assert!(consumer.try_read(&mut buf).unwrap_err().is_empty());

        // Once record 3 finishes publishing, the consumer reads it cleanly.
        assert_eq!(producer.write(&3, b"three"), 3);
        let item = consumer.try_read(&mut buf).unwrap();
        assert_eq!(item, Item { seq: 3, meta: 3, len: 5 });
        assert_eq!(&buf[..5], b"three");
    }

    #[test]
    fn join_live_observes_slot_published_ahead_of_head_seq() {
        let (shmem, fd) = create::<u64>(4, 256, Page::Base);
        let mut producer = unsafe { Producer::<u64, ShmemRw>::join(shmem) }.unwrap();
        let mut buf = [0u8; 64];

        producer.write(&1, b"first");
        // Simulate the window after `slot(1).seq = 1` and before `head_seq =
        // 1`.
        producer.ring.header().head_seq.store(0, Ordering::Release);

        let mut live =
            unsafe { Consumer::<u64, ShmemRo>::join_live(ShmemRo::join(&fd).unwrap()) }.unwrap();
        assert_eq!(live.next_seq(), 2);
        assert!(live.try_read(&mut buf).unwrap_err().is_empty());

        producer.write(&2, b"second");
        let item = live.try_read(&mut buf).unwrap();
        assert_eq!(item, Item { seq: 2, meta: 2, len: 6 });
        assert_eq!(&buf[..6], b"second");

        // An in-flight dirty write at seq 3 must not be skipped by `join_live`.
        producer
            .ring
            .slot(3)
            .seq
            .store(3 | DIRTY, Ordering::Relaxed);
        let live_dirty =
            unsafe { Consumer::<u64, ShmemRo>::join_live(ShmemRo::join(&fd).unwrap()) }.unwrap();
        assert_eq!(live_dirty.next_seq(), 3);
    }

    #[test]
    fn closed_after_drain_and_after_lag() {
        let (mut producer, mut consumer) = new::<u64>(4, 512);
        let mut buf = [0u8; 64];

        producer.write(&1, b"a");
        producer.write(&2, b"b");
        drop(producer);

        assert_eq!(consumer.try_read(&mut buf).unwrap().meta, 1);
        assert_eq!(consumer.try_read(&mut buf).unwrap().meta, 2);
        assert_eq!(consumer.try_read(&mut buf), Err(ReadError::Closed));

        // Now test Closed after Lag.
        let (mut producer2, mut consumer2) = new::<u64>(4, 512);
        for idx in 1..=6u64 {
            producer2.write(&idx, b"x");
        }
        drop(producer2);

        assert_eq!(consumer2.try_read(&mut buf), Err(ReadError::Lag(6)));
        assert_eq!(consumer2.try_read(&mut buf), Err(ReadError::Closed));
    }

    #[test]
    fn shmem_readonly_join_start_and_join_live() {
        let (shmem, fd) = create::<TestMeta>(8, 1024, Page::Base);
        #[cfg(target_os = "linux")]
        assert!(ShmemRw::join(&fd).is_err());
        let mut producer = unsafe { Producer::<TestMeta, ShmemRw>::join(shmem) }.unwrap();
        let mut start_consumer =
            unsafe { Consumer::<TestMeta, ShmemRo>::join_start(ShmemRo::join(&fd).unwrap()) }
                .unwrap();

        let first = TestMeta { sig: 0x11, time: 100, kind: 1, pad: [0; 7] };
        let second = TestMeta { sig: 0x22, time: 200, kind: 2, pad: [0; 7] };
        producer.write(&first, b"before-live");

        let mut live_consumer =
            unsafe { Consumer::<TestMeta, ShmemRo>::join_live(ShmemRo::join(&fd).unwrap()) }
                .unwrap();
        producer.write(&second, b"after-live");

        let mut buf = [0u8; 64];
        let read_start_1 = start_consumer.try_read(&mut buf).unwrap();
        assert_eq!(read_start_1, Item { seq: 1, meta: first, len: 11 });
        assert_eq!(&buf[..11], b"before-live");

        let read_start_2 = start_consumer.try_read(&mut buf).unwrap();
        assert_eq!(read_start_2, Item { seq: 2, meta: second, len: 10 });
        assert_eq!(&buf[..10], b"after-live");

        let read_live = live_consumer.try_read(&mut buf).unwrap();
        assert_eq!(read_live, Item { seq: 2, meta: second, len: 10 });
        assert_eq!(&buf[..10], b"after-live");
    }

    #[test]
    fn concurrent_stress_with_filtering() {
        const TOTAL: u64 = 100_000;
        let (mut producer, mut consumer) = new::<TestMeta>(256, 64 * 1024);

        std::thread::scope(|scope| {
            scope.spawn(move || {
                let mut payload = [0u8; 300];
                for seq in 1..=TOTAL {
                    let len = ((seq as usize * 37) % 290) + 1;
                    payload[..len].fill((seq & 0xff) as u8);
                    let meta =
                        TestMeta { sig: seq, time: seq * 10, kind: (seq % 4) as u8, pad: [0; 7] };
                    assert_eq!(producer.write(&meta, &payload[..len]), seq);
                }
            });

            let mut buf = [0u8; 512];
            let mut next = 1u64;
            loop {
                match consumer.try_read_if(|meta| meta.kind == 0, &mut buf) {
                    Ok(Read::Item(item)) => {
                        assert_eq!(item.seq, next);
                        assert_eq!(item.meta.sig, next);
                        assert_eq!(item.meta.time, next * 10);
                        assert_eq!(item.meta.kind, 0);
                        let expected_len = ((next as usize * 37) % 290) + 1;
                        assert_eq!(item.len, expected_len);
                        assert!(
                            buf[..item.len]
                                .iter()
                                .all(|byte| *byte == (next & 0xff) as u8)
                        );
                        next += 1;
                    }
                    Ok(Read::Skipped) => {
                        assert_ne!(next % 4, 0);
                        next += 1;
                    }
                    Err(ReadError::Empty) => std::hint::spin_loop(),
                    Err(ReadError::Lag(missed)) => next += missed,
                    Err(ReadError::Closed) => break,
                    Err(ReadError::BufferTooSmall { .. }) => panic!("unexpected small buffer"),
                }
            }

            assert_eq!(next, TOTAL + 1);
        });
    }

    #[test]
    fn hash_differs_by_metadata_type() {
        assert_ne!(hash::<u64>(), hash::<TestMeta>());
    }

    #[test]
    fn join_validation_errors() {
        let (shmem, fd) = create::<u64>(4, 256, Page::Base);
        let header = unsafe { shmem.as_ptr().cast::<Header>().as_ref() };

        header.slot_capacity.store(3, Ordering::Relaxed);
        assert_eq!(
            unsafe { Consumer::<u64, ShmemRo>::join_start(ShmemRo::join(&fd).unwrap()) }.err(),
            Some(JoinError::SlotCapacity(3))
        );

        header.slot_capacity.store(4, Ordering::Relaxed);
        header.data_capacity.store(32, Ordering::Relaxed);
        assert_eq!(
            unsafe { Consumer::<u64, ShmemRo>::join_start(ShmemRo::join(&fd).unwrap()) }.err(),
            Some(JoinError::DataCapacity(32))
        );

        header.data_capacity.store(1 << 30, Ordering::Relaxed);
        assert!(matches!(
            unsafe { Consumer::<u64, ShmemRo>::join_start(ShmemRo::join(&fd).unwrap()) },
            Err(JoinError::Short { .. })
        ));

        // Slot array layout overflow must report SlotCapacity, not
        // DataCapacity.
        header.slot_capacity.store(1 << 57, Ordering::Relaxed);
        header.data_capacity.store(256, Ordering::Relaxed);
        assert_eq!(
            unsafe { Consumer::<u64, ShmemRo>::join_start(ShmemRo::join(&fd).unwrap()) }.err(),
            Some(JoinError::SlotCapacity(1 << 57))
        );

        // Data layout overflow reports DataCapacity.
        header.slot_capacity.store(4, Ordering::Relaxed);
        header.data_capacity.store(1 << 63, Ordering::Relaxed);
        assert_eq!(
            unsafe { Consumer::<u64, ShmemRo>::join_start(ShmemRo::join(&fd).unwrap()) }.err(),
            Some(JoinError::DataCapacity(1 << 63))
        );
    }

    #[test]
    #[should_panic(expected = "slot_capacity 1")]
    fn slot_capacity_1_panics() {
        let _ = new::<u64>(1, 256);
    }

    #[test]
    #[should_panic(expected = "data_capacity below DATA_ALIGN")]
    fn data_capacity_too_small_panics() {
        let _ = new::<u64>(4, 32);
    }
}
