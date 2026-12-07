//! Fixed-capacity single-thread byte FIFO.
//!
//! Bytes are pushed at the back and consumed from the front. The ring never
//! grows; [`ByteRing::try_push`] returns [`Full`] when the bytes do not fit.

use std::alloc::{Allocator, Global, Layout};
use std::fmt::{Display, Formatter};
use std::mem::MaybeUninit;
use std::ptr;

pub struct ByteRing<A = Global>
where
    A: Allocator,
{
    buffer: Box<[MaybeUninit<u8>], A>,
    /// Capacity minus one.
    mask: usize,
    /// Total bytes consumed (monotonically increasing).
    read: usize,
    /// Total bytes pushed (monotonically increasing).
    write: usize,
}

impl ByteRing {
    /// Allocates a ring of `capacity` bytes on the heap.
    ///
    /// See [`ByteRing::new_in`].
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self::new_in(capacity, Global)
    }
}

impl<A> ByteRing<A>
where
    A: Allocator,
{
    /// Allocates a ring of `capacity` bytes with `alloc`.
    ///
    /// All pages are prefaulted here, so the first lap of pushes takes no page
    /// faults and a failed fault happens here.
    ///
    /// # Panics
    ///
    /// - If `capacity` is not a power of 2.
    /// - If `alloc` fails.
    #[must_use]
    pub fn new_in(capacity: usize, alloc: A) -> Self {
        assert!(capacity.is_power_of_two(), "capacity must be a power of 2; capacity={capacity}");

        let layout = Layout::array::<u8>(capacity).unwrap();
        let Ok(buffer) = alloc.allocate(layout) else {
            panic!("allocate failed; layout={layout:?}");
        };
        let buffer = buffer.cast::<MaybeUninit<u8>>();
        unsafe { oc_alloc::prefault(buffer.as_ptr().cast(), capacity) };
        let buffer = unsafe {
            Box::from_raw_in(ptr::slice_from_raw_parts_mut(buffer.as_ptr(), capacity), alloc)
        };

        Self { buffer, mask: capacity - 1, read: 0, write: 0 }
    }

    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.mask + 1
    }

    #[must_use]
    pub const fn len(&self) -> usize {
        self.write - self.read
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.write == self.read
    }

    /// Appends all of `bytes`, or none of them if they do not fit.
    pub fn try_push(&mut self, bytes: &[u8]) -> Result<(), Full> {
        if bytes.len() > self.capacity() - self.len() {
            return Err(Full);
        }

        // Copy up to the end of the buffer, then the rest from the start.
        let start = self.write & self.mask;
        let first = std::cmp::min(bytes.len(), self.capacity() - start);
        let buffer = self.buffer.as_mut_ptr().cast::<u8>();
        unsafe {
            ptr::copy_nonoverlapping(bytes.as_ptr(), buffer.add(start), first);
            ptr::copy_nonoverlapping(bytes.as_ptr().add(first), buffer, bytes.len() - first);
        }
        self.write += bytes.len();

        Ok(())
    }

    /// Returns the unconsumed bytes in order as two slices.
    ///
    /// The second slice is empty unless the bytes wrap the end of the buffer.
    /// The first slice is empty only if the ring is empty.
    #[must_use]
    pub fn as_slices(&self) -> (&[u8], &[u8]) {
        let start = self.read & self.mask;
        let first = std::cmp::min(self.len(), self.capacity() - start);
        let buffer = self.buffer.as_ptr().cast::<u8>();

        unsafe {
            (
                std::slice::from_raw_parts(buffer.add(start), first),
                std::slice::from_raw_parts(buffer, self.len() - first),
            )
        }
    }

    /// Drops the first `count` unconsumed bytes.
    ///
    /// # Panics
    ///
    /// - If `count` is greater than [`Self::len`].
    pub fn consume(&mut self, count: usize) {
        assert!(count <= self.len(), "consume past end; count={count}, len={}", self.len());

        self.read += count;
    }

    /// Drops all unconsumed bytes and resets the ring to its initial state.
    pub const fn clear(&mut self) {
        self.read = 0;
        self.write = 0;
    }
}

/// The bytes passed to [`ByteRing::try_push`] do not fit.
#[derive(Debug, PartialEq, Eq)]
pub struct Full;

impl Display for Full {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Ring full")
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use proptest::prelude::*;

    use super::*;

    #[test]
    fn push_consume() {
        let mut ring = ByteRing::new(8);

        ring.try_push(b"abc").unwrap();
        assert_eq!(ring.as_slices(), (&b"abc"[..], &b""[..]));

        ring.consume(2);
        assert_eq!(ring.as_slices(), (&b"c"[..], &b""[..]));
    }

    #[test]
    fn wrap_around() {
        let mut ring = ByteRing::new(8);

        ring.try_push(b"abcdef").unwrap();
        ring.consume(5);
        ring.try_push(b"ghij").unwrap();

        assert_eq!(ring.as_slices(), (&b"fgh"[..], &b"ij"[..]));
    }

    #[test]
    fn fill_exact() {
        let mut ring = ByteRing::new(4);

        ring.try_push(b"abcd").unwrap();

        assert_eq!(ring.len(), 4);
        assert_eq!(ring.try_push(b"e"), Err(Full));
    }

    #[test]
    fn full_is_all_or_nothing() {
        let mut ring = ByteRing::new(4);

        ring.try_push(b"abc").unwrap();

        assert_eq!(ring.try_push(b"de"), Err(Full));
        assert_eq!(ring.as_slices(), (&b"abc"[..], &b""[..]));
    }

    #[test]
    fn clear() {
        let mut ring = ByteRing::new(4);

        ring.try_push(b"abc").unwrap();
        ring.clear();

        assert!(ring.is_empty());
        ring.try_push(b"defg").unwrap();
        assert_eq!(ring.as_slices(), (&b"defg"[..], &b""[..]));
    }

    #[test]
    #[should_panic(expected = "consume past end")]
    fn consume_past_end() {
        let mut ring = ByteRing::new(4);

        ring.try_push(b"ab").unwrap();
        ring.consume(3);
    }

    #[test]
    #[should_panic(expected = "capacity must be a power of 2")]
    fn capacity_not_power_of_2() {
        let _ = ByteRing::new(6);
    }

    #[derive(Debug, Clone)]
    enum Op {
        Push(Vec<u8>),
        Consume(usize),
        Clear,
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            4 => prop::collection::vec(any::<u8>(), 0..24).prop_map(Op::Push),
            3 => any::<usize>().prop_map(Op::Consume),
            1 => Just(Op::Clear),
        ]
    }

    proptest! {
        #[test]
        fn matches_vec_deque(ops in prop::collection::vec(op(), 0..256)) {
            let mut ring = ByteRing::new(16);
            let mut model = VecDeque::new();

            for op in ops {
                match op {
                    Op::Push(bytes) => {
                        let fits = model.len() + bytes.len() <= 16;
                        assert_eq!(ring.try_push(&bytes).is_ok(), fits);
                        if fits {
                            model.extend(&bytes);
                        }
                    }
                    Op::Consume(count) => {
                        let count = count % (model.len() + 1);
                        ring.consume(count);
                        model.drain(..count);
                    }
                    Op::Clear => {
                        ring.clear();
                        model.clear();
                    }
                }

                let (front, back) = ring.as_slices();
                assert_eq!(front.is_empty(), model.is_empty());
                assert_eq!([front, back].concat(), model.iter().copied().collect::<Vec<_>>());
            }
        }
    }
}
