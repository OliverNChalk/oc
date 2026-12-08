//! Fixed-size single-producer single-consumer broadcast queue.
//!
//! The producer writes freely without backpressure. If the consumer falls
//! behind and is lapped, [`Consumer::try_read`] returns [`ReadError::Lag`] and
//! the consumer decides whether that is fatal.
//!
//! After the producer is dropped and the consumer has no unread items,
//! [`Consumer::try_read`] returns [`ReadError::Closed`].

use std::alloc::{Allocator, Global, Layout};
use std::cell::UnsafeCell;
use std::fmt::{Display, Formatter};
use std::mem::MaybeUninit;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering, fence};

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
/// All pages of the slots are prefaulted here, so the first lap of writes
/// takes no page faults and a failed fault happens here.
///
/// # Panics
///
/// - If `capacity` is not a power of 2.
/// - If `capacity` is 1.
/// - If `T` is zero-sized.
/// - If `alloc` fails.
#[must_use]
pub fn new_in<T, A>(capacity: usize, alloc: A) -> (Producer<T, A>, Consumer<T, A>)
where
    T: Copy,
    A: Allocator,
{
    assert!(capacity.is_power_of_two(), "capacity must be a power of 2; capacity={capacity}");
    assert!(capacity > 1, "capacity 1 has no readable slot; capacity={capacity}");
    assert!(
        size_of::<T>() > 0,
        "zero-sized items not supported; type={}",
        std::any::type_name::<T>()
    );

    let layout = Layout::array::<UnsafeCell<MaybeUninit<T>>>(capacity).unwrap();
    let Ok(slots) = alloc.allocate(layout) else {
        panic!("allocate failed; layout={layout:?}");
    };
    let slots = slots.cast::<UnsafeCell<MaybeUninit<T>>>();
    unsafe { oc_alloc::prefault(slots.as_ptr().cast(), layout.size()) };
    let slots =
        unsafe { Box::from_raw_in(ptr::slice_from_raw_parts_mut(slots.as_ptr(), capacity), alloc) };

    let queue = Arc::new(Queue {
        write_counter: AlignedU64::new(0),
        closed: AtomicBool::new(false),
        slots,
    });
    let buffer = UnsafeCell::raw_get(queue.slots.as_ptr());
    let mask = capacity as u64 - 1;

    (
        Producer { queue: Arc::clone(&queue), buffer, mask, local_write_counter: 0 },
        Consumer { queue, buffer, mask, local_read_counter: 0 },
    )
}

struct Queue<T, A>
where
    T: Copy,
    A: Allocator,
{
    /// Total number of items written (monotonically increasing).
    write_counter: AlignedU64,
    /// Set when the producer is dropped.
    closed: AtomicBool,
    slots: Box<[UnsafeCell<MaybeUninit<T>>], A>,
}

pub struct Producer<T, A = Global>
where
    T: Copy,
    A: Allocator,
{
    queue: Arc<Queue<T, A>>,
    buffer: *mut MaybeUninit<T>,
    /// Number of slots in the ring minus one.
    mask: u64,
    /// How many items have been written to slots.
    local_write_counter: u64,
}

unsafe impl<T, A> Send for Producer<T, A>
where
    T: Copy + Send,
    A: Allocator + Send + Sync,
{
}

impl<T, A> Producer<T, A>
where
    T: Copy,
    A: Allocator,
{
    /// Writes a value to the queue. Never blocks. May overwrite unread data.
    pub fn write(&mut self, value: &T) {
        // Write the slot.
        let idx = self.local_write_counter & self.mask;
        unsafe {
            self.buffer
                .add(idx as usize)
                .write(MaybeUninit::new(*value));
        }

        // Make the item visible to the consumer.
        self.local_write_counter += 1;
        self.queue
            .write_counter
            .store(self.local_write_counter, Ordering::Release);

        // Order the counter store before the next slot write.
        fence(Ordering::Release);
    }
}

impl<T, A> Drop for Producer<T, A>
where
    T: Copy,
    A: Allocator,
{
    fn drop(&mut self) {
        self.queue.closed.store(true, Ordering::Release);
    }
}

pub struct Consumer<T, A = Global>
where
    T: Copy,
    A: Allocator,
{
    queue: Arc<Queue<T, A>>,
    buffer: *mut MaybeUninit<T>,
    /// Number of slots in the ring minus one.
    mask: u64,
    local_read_counter: u64,
}

unsafe impl<T, A> Send for Consumer<T, A>
where
    T: Copy + Send,
    A: Allocator + Send + Sync,
{
}

impl<T, A> Consumer<T, A>
where
    T: Copy,
    A: Allocator,
{
    /// Attempts to read the next value from the queue.
    pub fn try_read(&mut self) -> Result<T, ReadError> {
        if self.local_read_counter == self.queue.write_counter.load(Ordering::Acquire) {
            if !self.queue.closed.load(Ordering::Acquire) {
                return Err(ReadError::Empty);
            }

            // The producer may have written between the two loads.
            if self.local_read_counter == self.queue.write_counter.load(Ordering::Acquire) {
                return Err(ReadError::Closed);
            }
        }

        // Read the slot; the producer may be overwriting it.
        let idx = self.local_read_counter & self.mask;
        let value = unsafe { self.buffer.add(idx as usize).read_volatile() };

        // Order the slot read before the counter load.
        fence(Ordering::Acquire);

        // The producer overwrites this slot once it is `capacity` items ahead.
        let write_counter = self.queue.write_counter.load(Ordering::Relaxed);
        if write_counter - self.local_read_counter > self.mask {
            // Discard all unread items.
            self.local_read_counter = write_counter;

            return Err(ReadError::Lag);
        }

        // Value is safe to assume init.
        let value = unsafe { value.assume_init() };

        // Advance our read counter.
        self.local_read_counter += 1;

        Ok(value)
    }
}

/// An error occurring during [`Consumer::try_read`].
#[derive(Debug)]
pub enum ReadError {
    /// There is no new data in the queue.
    Empty,
    /// The producer has lapped the consumer, data was lost.
    Lag,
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
            Self::Lag => write!(f, "Consumer lapped"),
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

        assert!(matches!(consumer.try_read(), Err(ReadError::Lag)));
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
        assert!(matches!(consumer.try_read(), Err(ReadError::Lag)));
    }

    #[test]
    fn recovery_after_lag() {
        let (mut producer, mut consumer) = new::<u64>(4);

        for i in 0..5u64 {
            producer.write(&i);
        }

        // First read detects lag and resets.
        assert!(matches!(consumer.try_read(), Err(ReadError::Lag)));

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

        assert!(matches!(consumer.try_read(), Err(ReadError::Lag)));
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
                        Err(ReadError::Lag) => unreachable!(),
                        Err(ReadError::Closed) => break,
                    }
                }

                assert_eq!(received, [0, 1, 2]);
            });
        }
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
    }
}
