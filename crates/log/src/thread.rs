//! Implicit per-thread loggers: a ring per thread, created on first use or by
//! [`init_thread`], all drained by one consumer thread started by [`init`]
//! and stopped by [`assert_flush`].

use std::cell::Cell;
use std::io::Write;
use std::ptr;
use std::sync::Mutex;
use std::thread::JoinHandle;
use std::time::Duration;

use oc_alloc::Page;

use crate::logger::Anchor;
use crate::{Consumer, Fields, Logger, Meta, ring};

/// Behind one lock so a thread either registers before `assert_flush` stops
/// the consumer, or sees it stopped and panics.
static REGISTRY: Mutex<Registry> = Mutex::new(Registry { state: State::Idle, rings: Vec::new() });
/// The consumer thread; yields how many rings were still open when it stopped.
static CONSUMER: Mutex<Option<JoinHandle<usize>>> = Mutex::new(None);
const NOT_RUNNING: &str = "oc_log::init has not been called, or assert_flush has";

thread_local! {
    /// Hot slot: one TLS load and a null check per record. Null while the
    /// thread has no ring, while a record is being written (so a reentrant
    /// call cannot alias the producer), and after the owner is dropped.
    static PRODUCER: Cell<*mut ring::Producer> = const { Cell::new(ptr::null_mut()) };
    /// Owns the producer; its destructor closes the ring at thread exit.
    static OWNER: Cell<Option<Owner>> = const { Cell::new(None) };
    /// True on the consumer thread, which cannot log.
    static LOG_THREAD: Cell<bool> = const { Cell::new(false) };
}

/// Starts the consumer thread rendering to stdout. Each thread's ring holds
/// `capacity` bytes and maps `2 * capacity`, rounded up to whole `page` pages.
///
/// Call once, before any thread logs. Threads inherit CPU affinity, so call
/// this before pinning the calling thread.
pub fn init(capacity: usize, page: Page) {
    init_with(capacity, page, std::io::stdout());
}

/// [`init`] with the output of your choosing.
pub fn init_with(capacity: usize, page: Page, mut out: impl Write + Send + 'static) {
    ring::Producer::assert_capacity(capacity);
    // Panics only after the guard drops, so the lock is never poisoned.
    let mut registry = REGISTRY.lock().unwrap();
    let idle = matches!(registry.state, State::Idle);
    if idle {
        registry.state = State::Running { capacity, page };
    }
    drop(registry);
    assert!(idle, "oc_log::init called twice");

    let consumer = std::thread::Builder::new()
        .name("Log".to_string())
        .spawn(move || {
            LOG_THREAD.set(true);
            let mut consumers: Vec<Consumer> = Vec::new();
            let mut text = String::new();
            let mut had_logs = false;
            loop {
                // One lock with the rings, so after a stop no ring is left.
                let mut registry = REGISTRY.lock().unwrap();
                consumers.append(&mut registry.rings);
                let stop = matches!(registry.state, State::Stopped);
                drop(registry);
                // One anchor for the pass puts all the rings on one time scale.
                let anchor = Anchor::new();
                consumers.retain_mut(|consumer| {
                    // Seen closed before the drain, so the drain took the
                    // ring's last records and drops.
                    let closed = consumer.closed();
                    consumer.drain(&anchor, &mut text);

                    !closed
                });

                if !text.is_empty() {
                    had_logs = true;
                    out.write_all(text.as_bytes()).unwrap();
                    out.flush().unwrap();
                    text.clear();
                } else if stop {
                    // Closed rings have been drained and dropped; whatever is
                    // left belongs to threads that are still running.
                    return consumers.len();
                } else {
                    std::thread::sleep(match had_logs {
                        true => Duration::from_millis(1),
                        false => Duration::from_millis(20),
                    });
                    had_logs = false;
                }
            }
        })
        .unwrap();
    *CONSUMER.lock().unwrap() = Some(consumer);
}

/// Closes this thread's ring, flushes every ring, and stops the consumer.
///
/// Panics if another thread still has a ring open, since anything it logs
/// from now on could never be delivered. Logging after this panics.
pub fn assert_flush() {
    OWNER.with(|owner| drop(owner.take()));
    let Some(consumer) = CONSUMER.lock().unwrap().take() else {
        panic!("oc_log::init has not been called");
    };
    REGISTRY.lock().unwrap().state = State::Stopped;
    let live = consumer.join().unwrap();
    assert_eq!(live, 0, "oc_log::assert_flush with {live} threads still logging");
}

/// Creates this thread's ring now rather than on its first record.
///
/// Panics on the consumer thread.
pub fn init_thread() {
    assert!(!LOG_THREAD.get(), "oc_log: a Display or Debug impl used the logger on the Log thread");
    OWNER.with(|owner| {
        if let Some(existing) = owner.take() {
            owner.set(Some(existing));

            return;
        }

        // Allocates outside the lock, so a failure panics only this thread.
        let state = REGISTRY.lock().unwrap().state;
        let State::Running { capacity, page } = state else {
            panic!("{NOT_RUNNING}");
        };
        let (producer, consumer) = ring::Producer::new(capacity, page);
        let mut registry = REGISTRY.lock().unwrap();
        // `assert_flush` may have stopped the consumer in the meantime.
        let running = matches!(registry.state, State::Running { .. });
        if running {
            registry.rings.push(Consumer::new(consumer));
        }
        drop(registry);
        assert!(running, "{NOT_RUNNING}");
        let producer = Box::into_raw(Box::new(producer));
        PRODUCER.set(producer);
        owner.set(Some(Owner(producer)));
    });
}

/// Appends a record to this thread's ring, creating the ring on first use.
#[inline(always)]
pub fn log<T: Fields>(meta: &'static Meta, fields: &T) {
    let producer = PRODUCER.replace(ptr::null_mut());
    if producer.is_null() {
        return cold(meta, fields);
    }

    // SAFETY: Non-null only between `init_thread` and the owner's drop, both
    // on this thread, and taken out of the slot while in use.
    Logger::push(unsafe { &mut *producer }, meta, fields);
    PRODUCER.set(producer);
}

/// An uninitialised thread gets a ring and retries. Otherwise this is a
/// reentrant record or the thread is exiting, and the record is dropped.
#[cold]
#[inline(never)]
fn cold<T: Fields>(meta: &'static Meta, fields: &T) {
    let fresh = OWNER
        .try_with(|owner| {
            let existing = owner.take();
            let fresh = existing.is_none();
            owner.set(existing);

            fresh
        })
        .unwrap_or(false);
    if fresh {
        init_thread();
        log(meta, fields);
    }
}

struct Registry {
    state: State,
    /// Rings waiting to be picked up by the consumer thread.
    rings: Vec<Consumer>,
}

#[derive(Clone, Copy)]
enum State {
    /// Before `init`.
    Idle,
    /// New threads get a ring of `capacity` bytes in `page` pages.
    Running { capacity: usize, page: Page },
    /// After `assert_flush`.
    Stopped,
}

/// The producer lives behind a raw pointer rather than a `Box` so that moving
/// the owner does not invalidate the hot slot's copy of the pointer.
struct Owner(*mut ring::Producer);

impl Drop for Owner {
    fn drop(&mut self) {
        PRODUCER.set(ptr::null_mut());
        // SAFETY: Created by `Box::into_raw` in `init_thread` and never freed
        // elsewhere; the hot slot no longer refers to it.
        unsafe { Box::from_raw(self.0) }.close();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::{Consumer, info};

    /// One process-wide init, so the whole thread-local path lives here: an
    /// eager thread, a lazy thread, exit, and `assert_flush`.
    #[test]
    fn thread_local_rings() {
        struct Sink(Arc<Mutex<Vec<u8>>>);

        impl std::io::Write for Sink {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);

                Ok(buf.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let out = Arc::new(Mutex::new(Vec::new()));
        init_with(1 << 16, Page::Base, Sink(out.clone()));
        let threads: Vec<_> = (0..2u64)
            .map(|thread| {
                std::thread::spawn(move || {
                    if thread == 0 {
                        init_thread();
                    }
                    for i in 0..100u64 {
                        info!(%thread, %i, "Tick");
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_flush();

        let out = out.lock().unwrap();
        let out = str::from_utf8(&out).unwrap();
        let mut next = [0u64; 2];
        for line in out.lines() {
            let line = Consumer::strip_ts(line);
            let (thread, i) = line
                .strip_prefix(r#""level":"info","msg":"Tick","thread":""#)
                .unwrap()
                .strip_suffix("\"}")
                .unwrap()
                .split_once(r#"","i":""#)
                .unwrap();
            let thread: usize = thread.parse().unwrap();
            assert_eq!(i.parse::<u64>().unwrap(), next[thread], "{line}");
            next[thread] += 1;
        }
        assert_eq!(next, [100, 100]);
    }
}
