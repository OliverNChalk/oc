use std::alloc::{Allocator, Layout};
use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use oc_alloc::Page;
use seqlock::SeqLock;

use crate::encode::{Put, Take};
use crate::logger::Meta;

// TODO: Replace with a shared SPSC frame queue in oc-queue.
/// Single-producer single-consumer ring of variable-length frames.
///
/// Storage is twice `capacity` so a frame that crosses the end is written
/// straight through into the second half and read back contiguously. A frame
/// larger than `capacity` is dropped.
struct Ring {
    buf: Box<[UnsafeCell<MaybeUninit<u8>>], Page>,
    mask: usize,
    /// Only the producer writes this line.
    producer: Padded<ProducerLine>,
    /// Only the consumer writes this line.
    head: Padded<AtomicUsize>,
}

// SAFETY: The producer only writes `[tail, tail + len)` and the consumer only
// reads `[head, tail)`, which never overlap.
unsafe impl Sync for Ring {}

impl Ring {
    fn ptr(&self) -> *mut MaybeUninit<u8> {
        UnsafeCell::raw_get(self.buf.as_ptr())
    }

    const fn capacity(&self) -> usize {
        self.mask + 1
    }
}

#[repr(align(128))]
struct Padded<T>(T);

struct ProducerLine {
    tail: AtomicUsize,
    drops: SeqLock<Drops>,
    closed: AtomicBool,
}

/// The dropped frames of one ring.
#[derive(Clone, Copy)]
pub(crate) struct Drops {
    pub(crate) count: usize,
    /// Call site and size of the last dropped frame.
    pub(crate) last: Option<&'static Meta>,
    pub(crate) bytes: usize,
}

pub(crate) struct Producer {
    ring: Arc<Ring>,
    tail: usize,
    /// Cached reader position, refreshed only when the ring looks full.
    head: usize,
}

impl Producer {
    pub(crate) fn new(capacity: usize, page: Page) -> (Self, Consumer) {
        Self::assert_capacity(capacity);
        let layout = Layout::array::<u8>(2 * capacity).unwrap();
        let Ok(buf) = page.allocate(layout) else {
            panic!("allocate failed; layout={layout:?}, page={page:?}");
        };
        let ring = Arc::new(Ring {
            // SAFETY: Allocated by `page` with `layout`, and
            // `UnsafeCell<MaybeUninit<u8>>` holds any bytes.
            buf: unsafe {
                Box::from_raw_in(
                    ptr::slice_from_raw_parts_mut(buf.as_ptr().cast(), 2 * capacity),
                    page,
                )
            },
            mask: capacity - 1,
            producer: Padded(ProducerLine {
                tail: AtomicUsize::new(0),
                drops: SeqLock::new(Drops { count: 0, last: None, bytes: 0 }),
                closed: AtomicBool::new(false),
            }),
            head: Padded(AtomicUsize::new(0)),
        });
        // Touch every page now so the hot path never takes a first-write fault.
        // SAFETY: The storage is `2 * capacity` bytes.
        unsafe { oc_alloc::prefault(ring.ptr().cast(), 2 * capacity) };

        (Self { ring: ring.clone(), tail: 0, head: 0 }, Consumer { ring, head: 0 })
    }

    /// Reserves `len` bytes, hands them to `write`, then publishes the frame.
    /// Drops the frame if it does not fit, and records the count and `meta`.
    #[inline]
    pub(crate) fn push(
        &mut self,
        len: usize,
        meta: &'static Meta,
        write: impl FnOnce(&mut [MaybeUninit<u8>]),
    ) {
        let ring = &*self.ring;
        let total = 4 + len;
        if ring.capacity() - (self.tail - self.head) < total {
            self.head = ring.head.0.load(Ordering::Acquire);
            if ring.capacity() - (self.tail - self.head) < total {
                let mut drops = ring.producer.0.drops.lock_write();
                *drops = Drops { count: drops.count + 1, last: Some(meta), bytes: total };

                return;
            }
        }

        // SAFETY: `[tail, tail + total)` is unpublished, starts below
        // `capacity` and fits in the free space, which is at most `capacity`,
        // so it lies within the doubled storage.
        let frame =
            unsafe { std::slice::from_raw_parts_mut(ring.ptr().add(self.tail & ring.mask), total) };
        let (header, body) = frame.split_at_mut(4);
        header.put(len as u32);
        write(body);
        self.tail += total;
        ring.producer.0.tail.store(self.tail, Ordering::Release);
    }

    pub(crate) fn close(&self) {
        self.ring.producer.0.closed.store(true, Ordering::Release);
    }

    /// Panics unless `capacity` is a valid ring size.
    pub(crate) fn assert_capacity(capacity: usize) {
        // Twice the capacity fits in `usize`; a frame length fits in `u32`.
        assert!(
            capacity.is_power_of_two() && capacity <= 1 << 30,
            "capacity must be a power of 2 of at most 1 GiB; capacity={capacity}"
        );
    }
}

pub(crate) struct Consumer {
    ring: Arc<Ring>,
    head: usize,
}

impl Consumer {
    /// Calls `read` with every published frame, then releases them all.
    pub(crate) fn drain(&mut self, mut read: impl FnMut(&[MaybeUninit<u8>])) {
        let ring = &*self.ring;
        let tail = ring.producer.0.tail.load(Ordering::Acquire);
        if self.head == tail {
            return;
        }

        // Publish progress periodically so a long backlog frees space as it is
        // consumed rather than all at once.
        let mut published = self.head;
        while self.head != tail {
            let offset = self.head & ring.mask;
            // SAFETY: `[head, tail)` is published and no longer written, a
            // frame is contiguous within the doubled storage, and `push` put
            // a `u32` length first.
            let mut header = unsafe { std::slice::from_raw_parts(ring.ptr().add(offset), 4) };
            let len = unsafe { header.take::<u32>() } as usize;
            let body = unsafe { std::slice::from_raw_parts(ring.ptr().add(offset + 4), len) };
            read(body);
            self.head += 4 + len;
            if self.head - published >= ring.capacity() / 16 {
                ring.head.0.store(self.head, Ordering::Release);
                published = self.head;
            }
        }
        ring.head.0.store(self.head, Ordering::Release);
    }

    pub(crate) fn drops(&self) -> Drops {
        self.ring.producer.0.drops.read()
    }

    pub(crate) fn closed(&self) -> bool {
        self.ring.producer.0.closed.load(Ordering::Acquire)
    }
}
