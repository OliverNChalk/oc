use std::cmp::max;
use std::fmt::Write as _;
use std::mem::MaybeUninit;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

// TODO: Consider our own clock crate: more control, fewer dependencies.
#[cfg(not(miri))]
pub(crate) use minstant::Anchor;
#[cfg(not(miri))]
use minstant::Instant;
use oc_alloc::Page;

#[cfg(miri)]
pub(crate) use self::clock::Anchor;
#[cfg(miri)]
use self::clock::Instant;
use crate::encode::{Escape, Fields, Put, Take};
use crate::ring;

/// Miri cannot execute `rdtsc`, so under Miri timestamps come from the system
/// clock through the same interface.
#[cfg(miri)]
mod clock {
    use std::time::{SystemTime, UNIX_EPOCH};

    #[derive(Clone, Copy)]
    pub(crate) struct Instant(u64);

    impl Instant {
        pub(crate) fn now() -> Instant {
            Instant(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos() as u64,
            )
        }

        pub(crate) fn as_unix_nanos(&self, _: &Anchor) -> u64 {
            self.0
        }
    }

    pub struct Anchor;

    impl Anchor {
        pub(crate) fn new() -> Anchor {
            Anchor
        }
    }
}

/// Record layout: timestamp, `&'static Meta`, `Decode`, then the fields.
const HEADER: usize = size_of::<Instant>() + size_of::<&Meta>() + size_of::<Decode>();

type Decode = unsafe fn(&[MaybeUninit<u8>], &[&str], &mut String);

/// One ring's producer side, logged through with `logger: l` in the macros.
///
/// Records appear once the paired [`Consumer`] is drained.
pub struct Logger {
    producer: ring::Producer,
}

impl Logger {
    /// `capacity` is the ring size in bytes: a power of two of at most 1 GiB.
    #[must_use]
    pub fn new(capacity: usize) -> (Self, Consumer) {
        let (producer, consumer) = ring::Producer::new(capacity, Page::Base);

        (Self { producer }, Consumer::new(consumer))
    }

    /// Appends one record. The macros call this for `logger: l`.
    #[inline]
    pub fn log<T: Fields>(&mut self, meta: &'static Meta, fields: &T) {
        Self::push(&mut self.producer, meta, fields);
    }

    #[inline]
    pub(crate) fn push<T: Fields>(producer: &mut ring::Producer, meta: &'static Meta, fields: &T) {
        let ts = Instant::now();
        let decode: Decode = T::decode;
        producer.push(HEADER + fields.len(), meta, |out| {
            let (ts_out, out) = out.split_at_mut(size_of::<Instant>());
            let (meta_out, out) = out.split_at_mut(size_of::<&Meta>());
            let (decode_out, out) = out.split_at_mut(size_of::<Decode>());
            ts_out.put(ts);
            meta_out.put(meta);
            decode_out.put(decode);
            fields.encode(out);
        });
    }
}

impl Drop for Logger {
    fn drop(&mut self) {
        self.producer.close();
    }
}

/// One ring's consumer side: renders its records as JSON lines.
pub struct Consumer {
    consumer: ring::Consumer,
    /// Drop count already reported.
    dropped: usize,
    /// Timestamp of the last record, in Unix nanoseconds.
    last_ts: u64,
}

impl Consumer {
    pub(crate) const fn new(consumer: ring::Consumer) -> Self {
        Self { consumer, dropped: 0, last_ts: 0 }
    }

    /// Renders every published record into `out`, one line each. `anchor`
    /// converts the record timestamps to wall time.
    pub fn drain(&mut self, anchor: &Anchor, out: &mut String) {
        self.consumer.drain(|mut record| {
            // SAFETY: `Logger::push` put an `Instant`, a `&'static Meta` and a
            // `Decode`, then the fields that `Decode` reads back.
            let ts = unsafe { record.take::<Instant>() };
            let meta = unsafe { record.take::<&'static Meta>() };
            let decode = unsafe { record.take::<Decode>() };

            // A new anchor can map a later record to an earlier time.
            self.last_ts = max(ts.as_unix_nanos(anchor), self.last_ts);
            let ts = UNIX_EPOCH + Duration::from_nanos(self.last_ts);
            Self::head(out, ts, meta.level, meta.msg);
            unsafe { decode(record, meta.fields, out) };
            out.push_str("}\n");
        });

        let drops = self.consumer.drops();
        if drops.count != self.dropped {
            Self::head(out, SystemTime::now(), Level::Warn, "log dropped");
            write!(out, ",\"records\":\"{}\",\"last\":\"", drops.count - self.dropped).unwrap();
            Escape(out).write_str(drops.last.unwrap().msg).unwrap();
            writeln!(out, "\",\"bytes\":\"{}\"}}", drops.bytes).unwrap();
            self.dropped = drops.count;
        }
    }

    pub(crate) fn closed(&self) -> bool {
        self.consumer.closed()
    }

    /// Opens a record's JSON object with `ts`, `level` and `msg`; the caller
    /// appends the fields and closes it.
    fn head(out: &mut String, ts: SystemTime, level: Level, msg: &str) {
        write!(
            out,
            "{{\"ts\":\"{}\",\"level\":\"{}\",\"msg\":\"",
            humantime::format_rfc3339_nanos(ts),
            level.name()
        )
        .unwrap();
        Escape(out).write_str(msg).unwrap();
        out.push('"');
    }

    /// Strips the `{"ts":"..",` that `drain` puts in front of each record.
    #[cfg(test)]
    pub(crate) fn strip_ts(line: &str) -> &str {
        line.split_once(',').unwrap().1
    }
}

/// Per call site, built by [`log!`](crate::log!).
#[doc(hidden)]
pub struct Meta {
    level: Level,
    msg: &'static str,
    fields: &'static [&'static str],
}

impl Meta {
    /// Evaluated in a `static`, so a reserved or repeated field name fails the
    /// build instead of producing a duplicate JSON key.
    #[must_use]
    pub const fn new(level: Level, msg: &'static str, fields: &'static [&'static str]) -> Self {
        let mut i = 0;
        while i < fields.len() {
            assert!(
                !matches!(fields[i].as_bytes(), b"ts" | b"level" | b"msg"),
                "oc_log: ts, level and msg are reserved field names"
            );
            let mut j = 0;
            while j < i {
                assert!(!Self::eq(fields[i], fields[j]), "oc_log: field name repeats");
                j += 1;
            }
            i += 1;
        }

        Self { level, msg, fields }
    }

    /// `stringify!` keeps a raw identifier's `r#`.
    #[must_use]
    pub const fn field(name: &'static str) -> &'static str {
        match name.as_bytes() {
            [b'r', b'#', ..] => name.split_at(2).1,
            _ => name,
        }
    }

    /// `==`, which is not yet `const`.
    const fn eq(lhs: &str, rhs: &str) -> bool {
        let (lhs, rhs) = (lhs.as_bytes(), rhs.as_bytes());
        if lhs.len() != rhs.len() {
            return false;
        }
        let mut i = 0;
        while i < lhs.len() {
            if lhs[i] != rhs[i] {
                return false;
            }
            i += 1;
        }

        true
    }
}

/// Record severity, lowest first.
#[derive(Debug, Clone, Copy)]
pub enum Level {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl Level {
    const fn name(self) -> &'static str {
        match self {
            Self::Trace => "trace",
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::info;

    #[test]
    fn wraps_and_drops() {
        // Each record is 4 + 24 + 8 bytes; 3 fit, the 4th is dropped.
        let (mut logger, mut consumer) = Logger::new(128);
        for i in 0..100u64 {
            for j in 0..4 {
                info!(logger: logger, i = %i * 4 + j, "Tick");
            }

            let mut out = String::new();
            consumer.drain(&Anchor::new(), &mut out);
            let lines: Vec<_> = out.lines().collect();
            assert_eq!(lines.len(), 4, "{out}");
            for (j, line) in lines[..3].iter().enumerate() {
                assert_eq!(
                    Consumer::strip_ts(line),
                    format!(r#""level":"info","msg":"Tick","i":"{}"}}"#, i * 4 + j as u64)
                );
            }
            assert_eq!(
                Consumer::strip_ts(lines[3]),
                r#""level":"warn","msg":"log dropped","records":"1","last":"Tick","bytes":"36"}"#
            );
        }
    }

    #[test]
    #[should_panic(expected = "capacity must be a power of 2 of at most 1 GiB")]
    fn capacity_overflows() {
        // Twice the largest power of two wraps to zero: an empty ring.
        let _ = Logger::new(1 << (usize::BITS - 1));
    }

    #[test]
    #[should_panic(expected = "capacity must be a power of 2 of at most 1 GiB")]
    fn capacity_above_max() {
        // A larger ring can hold a frame whose length does not fit in `u32`.
        let _ = Logger::new(1 << 31);
    }

    #[test]
    fn too_large_is_dropped() {
        // A record larger than the ring is a counted drop, not a panic.
        let (mut logger, mut consumer) = Logger::new(128);
        let big = "x".repeat(256);
        info!(logger: logger, big = &big, "Big");
        info!(logger: logger, "After");

        let mut out = String::new();
        consumer.drain(&Anchor::new(), &mut out);
        let lines: Vec<_> = out.lines().map(Consumer::strip_ts).collect();
        assert_eq!(
            lines,
            [
                r#""level":"info","msg":"After"}"#,
                r#""level":"warn","msg":"log dropped","records":"1","last":"Big","bytes":"288"}"#,
            ]
        );
    }

    #[test]
    fn drop_line_is_one_drop() {
        // `last` and `bytes` come from the same dropped record.
        let (mut logger, mut consumer) = Logger::new(128);
        let stop = Arc::new(AtomicBool::new(false));
        let producer = std::thread::spawn({
            let stop = stop.clone();
            move || {
                while !stop.load(Ordering::Relaxed) {
                    info!(logger: logger, "Small");
                    info!(logger: logger, pad = "0123456789abcdef", "Large");
                }
            }
        });

        let mut out = String::new();
        let mut drops = 0;
        while drops < 1000 {
            consumer.drain(&Anchor::new(), &mut out);
            for line in out.lines().filter(|line| line.contains("log dropped")) {
                assert!(
                    line.ends_with(r#""last":"Small","bytes":"28"}"#)
                        || line.ends_with(r#""last":"Large","bytes":"48"}"#),
                    "{line}"
                );
                drops += 1;
            }
            out.clear();
        }
        stop.store(true, Ordering::Relaxed);
        producer.join().unwrap();
    }

    #[test]
    fn timestamps_do_not_go_back() {
        // Bursts put close records on the two sides of an anchor change.
        let (mut logger, mut consumer) = Logger::new(1 << 12);
        let stop = Arc::new(AtomicBool::new(false));
        let producer = std::thread::spawn({
            let stop = stop.clone();
            move || {
                while !stop.load(Ordering::Relaxed) {
                    for _ in 0..64 {
                        info!(logger: logger, "Tick");
                    }
                    std::thread::sleep(Duration::from_micros(50));
                }
            }
        });

        let mut out = String::new();
        let mut last = String::new();
        let mut records = 0;
        while records < 50_000 {
            consumer.drain(&Anchor::new(), &mut out);
            for line in out.lines().filter(|line| !line.contains("log dropped")) {
                // RFC 3339 with nine fraction digits sorts as text.
                let ts = line.split_once(',').unwrap().0;
                assert!(ts >= last.as_str(), "{last} then {ts}");
                last.clear();
                last.push_str(ts);
                records += 1;
            }
            out.clear();
        }
        stop.store(true, Ordering::Relaxed);
        producer.join().unwrap();
    }

    #[test]
    fn concurrent() {
        let (mut logger, mut consumer) = Logger::new(256);
        let producer = std::thread::spawn(move || {
            for i in 0..1000u64 {
                info!(logger: logger, %i, "Tick");
            }
        });

        let mut out = String::new();
        while !producer.is_finished() {
            consumer.drain(&Anchor::new(), &mut out);
            std::thread::yield_now();
        }
        producer.join().unwrap();
        consumer.drain(&Anchor::new(), &mut out);

        // Rendered ticks are strictly increasing and every missing one was
        // reported as dropped.
        let (mut ticks, mut next, mut dropped) = (0, 0, 0);
        for line in out.lines() {
            let line = Consumer::strip_ts(line).strip_suffix("\"}").unwrap();
            match line.strip_prefix(r#""level":"warn","msg":"log dropped","records":""#) {
                Some(count) => {
                    dropped += count
                        .strip_suffix(r#"","last":"Tick","bytes":"36"#)
                        .unwrap()
                        .parse::<u64>()
                        .unwrap();
                }
                None => {
                    let i: u64 = line
                        .strip_prefix(r#""level":"info","msg":"Tick","i":""#)
                        .unwrap()
                        .parse()
                        .unwrap();
                    assert!(i >= next, "{line}");
                    next = i + 1;
                    ticks += 1;
                }
            }
        }
        assert_eq!(ticks + dropped, 1000);
    }
}
