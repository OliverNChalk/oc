//! Fixed-size single-producer single-consumer broadcast queue.
//!
//! The producer writes freely without backpressure. If the consumer falls
//! behind and is lapped, [`Consumer::try_read`] returns [`ReadError::Lag`] and
//! the consumer decides whether that is fatal.

use std::cell::UnsafeCell;
use std::fmt::{Display, Formatter};
use std::mem::MaybeUninit;
use std::sync::Arc;
use std::sync::atomic::{Ordering, fence};

use crate::shared::AlignedU64;

/// Creates a queue with `capacity` slots.
///
/// # Note
///
/// The consumer's lag check triggers when it is `capacity` items behind, so
/// at most `capacity - 1` unread items are readable.
///
/// All pages of the slots are touched here, so the first lap of writes takes
/// no page faults.
///
/// # Panics
///
/// - If `capacity` is not a power of 2.
/// - If `capacity` is 1.
#[must_use]
pub fn new<T: Copy>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    assert!(capacity.is_power_of_two(), "capacity must be a power of 2; capacity={capacity}");
    assert!(capacity > 1, "capacity 1 has no readable slot; capacity={capacity}");

    let queue = Arc::new(Queue {
        write_counter: AlignedU64::new(0),
        slots: (0..capacity)
            .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
            .collect(),
    });
    let buffer = UnsafeCell::raw_get(queue.slots.as_ptr());
    let mask = capacity as u64 - 1;

    // Touch each page of the slots.
    let bytes = capacity * size_of::<T>();
    let mut offset = 0;
    while offset < bytes {
        unsafe { buffer.cast::<u8>().add(offset).write_volatile(0) };
        offset += 4096 - (buffer.addr() + offset) % 4096;
    }

    (
        Producer { queue: Arc::clone(&queue), buffer, mask, local_write_counter: 0 },
        Consumer { queue, buffer, mask, local_read_counter: 0 },
    )
}

struct Queue<T: Copy> {
    /// Total number of items written (monotonically increasing).
    write_counter: AlignedU64,
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
}

pub struct Producer<T: Copy> {
    queue: Arc<Queue<T>>,
    buffer: *mut MaybeUninit<T>,
    /// Number of slots in the ring minus one.
    mask: u64,
    /// How many items have been written to slots.
    local_write_counter: u64,
}

unsafe impl<T: Copy + Send> Send for Producer<T> {}

impl<T: Copy> Producer<T> {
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

pub struct Consumer<T: Copy> {
    queue: Arc<Queue<T>>,
    buffer: *mut MaybeUninit<T>,
    /// Number of slots in the ring minus one.
    mask: u64,
    local_read_counter: u64,
}

unsafe impl<T: Copy + Send> Send for Consumer<T> {}

impl<T: Copy> Consumer<T> {
    /// Attempts to read the next value from the queue.
    pub fn try_read(&mut self) -> Result<T, ReadError> {
        if self.local_read_counter == self.queue.write_counter.load(Ordering::Acquire) {
            return Err(ReadError::Empty);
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
        }
    }
}

#[cfg(test)]
mod tests {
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
}
