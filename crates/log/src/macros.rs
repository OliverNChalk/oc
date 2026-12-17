/// Logs one record through this thread's ring.
///
/// `log!(level, fields.., "msg")`; the message may be omitted.
///
/// `ts`, `level` and `msg` are reserved, and a field name may not repeat:
///
/// ```compile_fail,E0080
/// oc_log::info!(msg = "x");
/// ```
///
/// ```compile_fail,E0080
/// oc_log::info!(a = "x", a = "y");
/// ```
#[macro_export]
macro_rules! log {
    ($level:expr, logger: $logger:expr $(, $($fields:tt)*)?) => {
        $crate::log!(@ [$logger.log] $level, [] [] $($($fields)*)?)
    };
    ($level:expr $(, $($fields:tt)*)?) => {
        $crate::log!(@ [$crate::log] $level, [] [] $($($fields)*)?)
    };
    // Accumulate the keys and values one field at a time.
    (@ $sink:tt $level:expr, [$($key:ident)*] [$($value:expr,)*]
        $k:ident = %$v:expr $(, $($rest:tt)*)?) => {
        $crate::log!(@ $sink $level, [$($key)* $k] [$($value,)* $crate::Display($v),]
            $($($rest)*)?)
    };
    (@ $sink:tt $level:expr, [$($key:ident)*] [$($value:expr,)*]
        $k:ident = ?$v:expr $(, $($rest:tt)*)?) => {
        $crate::log!(@ $sink $level, [$($key)* $k] [$($value,)* $crate::Debug($v),]
            $($($rest)*)?)
    };
    (@ $sink:tt $level:expr, [$($key:ident)*] [$($value:expr,)*]
        $k:ident = @$v:expr $(, $($rest:tt)*)?) => {
        $crate::log!(@ $sink $level, [$($key)* $k] [$($value,)* $crate::Json($v),]
            $($($rest)*)?)
    };
    (@ $sink:tt $level:expr, [$($key:ident)*] [$($value:expr,)*]
        $k:ident = $v:expr $(, $($rest:tt)*)?) => {
        $crate::log!(@ $sink $level, [$($key)* $k] [$($value,)* $v,] $($($rest)*)?)
    };
    (@ $sink:tt $level:expr, [$($key:ident)*] [$($value:expr,)*]
        %$k:ident $(, $($rest:tt)*)?) => {
        $crate::log!(@ $sink $level, [$($key)* $k] [$($value,)* $crate::Display($k),]
            $($($rest)*)?)
    };
    (@ $sink:tt $level:expr, [$($key:ident)*] [$($value:expr,)*]
        ?$k:ident $(, $($rest:tt)*)?) => {
        $crate::log!(@ $sink $level, [$($key)* $k] [$($value,)* $crate::Debug($k),]
            $($($rest)*)?)
    };
    (@ $sink:tt $level:expr, [$($key:ident)*] [$($value:expr,)*]
        @$k:ident $(, $($rest:tt)*)?) => {
        $crate::log!(@ $sink $level, [$($key)* $k] [$($value,)* $crate::Json($k),]
            $($($rest)*)?)
    };
    (@ $sink:tt $level:expr, [$($key:ident)*] [$($value:expr,)*]
        $k:ident $(, $($rest:tt)*)?) => {
        $crate::log!(@ $sink $level, [$($key)* $k] [$($value,)* $k,] $($($rest)*)?)
    };
    // Then the message, and emit.
    (@ [$($sink:tt)*] $level:expr, [$($key:ident)*] [$($value:expr,)*] $msg:literal $(,)?) => {{
        static META: $crate::Meta =
            $crate::Meta::new($level, $msg, &[$($crate::Meta::field(stringify!($key))),*]);
        let fields = ($($value,)*);
        $($sink)*(&META, &fields);
    }};
    (@ $sink:tt $level:expr, $keys:tt $values:tt) => {
        $crate::log!(@ $sink $level, $keys $values "")
    };
}

/// [`log!`](crate::log!) at [`Level::Trace`](crate::Level::Trace).
#[macro_export]
macro_rules! trace {
    ($($tt:tt)*) => { $crate::log!($crate::Level::Trace, $($tt)*) };
}

/// [`log!`](crate::log!) at [`Level::Debug`](crate::Level::Debug).
#[macro_export]
macro_rules! debug {
    ($($tt:tt)*) => { $crate::log!($crate::Level::Debug, $($tt)*) };
}

/// [`log!`](crate::log!) at [`Level::Info`](crate::Level::Info).
#[macro_export]
macro_rules! info {
    ($($tt:tt)*) => { $crate::log!($crate::Level::Info, $($tt)*) };
}

/// [`log!`](crate::log!) at [`Level::Warn`](crate::Level::Warn).
#[macro_export]
macro_rules! warn {
    ($($tt:tt)*) => { $crate::log!($crate::Level::Warn, $($tt)*) };
}

/// [`log!`](crate::log!) at [`Level::Error`](crate::Level::Error).
#[macro_export]
macro_rules! error {
    ($($tt:tt)*) => { $crate::log!($crate::Level::Error, $($tt)*) };
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use crate::logger::Anchor;
    use crate::{Consumer, Logger};

    #[test]
    fn renders_fields() {
        /// Padded, so `%` carries uninitialised bytes through the ring.
        #[derive(Clone, Copy, Debug)]
        struct Pair(u8, u32);

        impl std::fmt::Display for Pair {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}/{}", self.0, self.1)
            }
        }

        let (mut logger, mut consumer) = Logger::new(1024);
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let name = "abc".to_string();
        let pair = Pair(1, 2);
        info!(logger: logger, %addr, topic = &name, errno = ?Some(5i32), n = %7u64, "Client connected");
        warn!(logger: logger, %pair, dbg = ?pair, lit = %"x", "Deferred");
        debug!(logger: logger, %addr, r#type = "t");
        error!(logger: logger, "Bare");
        warn!(logger: logger, s = "a\"b\\c\nd\u{1}", q = ?"x", "Say \"hi\"");

        let mut out = String::new();
        consumer.drain(&Anchor::new(), &mut out);
        let mut lines = out.lines();
        assert_eq!(
            Consumer::strip_ts(lines.next().unwrap()),
            r#""level":"info","msg":"Client connected","addr":"127.0.0.1:8080","topic":"abc","errno":"Some(5)","n":"7"}"#
        );
        assert_eq!(
            Consumer::strip_ts(lines.next().unwrap()),
            r#""level":"warn","msg":"Deferred","pair":"1/2","dbg":"Pair(1, 2)","lit":"x"}"#
        );
        assert_eq!(
            Consumer::strip_ts(lines.next().unwrap()),
            r#""level":"debug","msg":"","addr":"127.0.0.1:8080","type":"t"}"#
        );
        assert_eq!(Consumer::strip_ts(lines.next().unwrap()), r#""level":"error","msg":"Bare"}"#);
        assert_eq!(
            Consumer::strip_ts(lines.next().unwrap()),
            r#""level":"warn","msg":"Say \"hi\"","s":"a\"b\\c\u000ad\u0001","q":"\"x\""}"#
        );
        assert!(lines.next().is_none());
        out.clear();
        consumer.drain(&Anchor::new(), &mut out);
        assert_eq!(out, "");
    }

    #[test]
    fn renders_json() {
        #[derive(serde::Serialize)]
        struct Config {
            name: &'static str,
            cores: &'static [usize],
            limit: Option<u32>,
        }

        static CONFIG: Config = Config { name: "a\"b", cores: &[1, 2], limit: None };

        let (mut logger, mut consumer) = Logger::new(1024);
        let config = &CONFIG;
        info!(logger: logger, @config, n = @7u64, some = @Some(true), lit = @"x", "Config loaded");

        let mut out = String::new();
        consumer.drain(&Anchor::new(), &mut out);
        assert_eq!(
            Consumer::strip_ts(out.trim_end()),
            r#""level":"info","msg":"Config loaded","config":{"name":"a\"b","cores":[1,2],"limit":null},"n":7,"some":true,"lit":"x"}"#
        );
    }

    #[test]
    fn json_is_one_line() {
        // A `RawValue` keeps the line breaks of its source.
        let raw: &'static serde_json::value::RawValue =
            serde_json::from_str("[\n1,\r\n2\n]").unwrap();

        let (mut logger, mut consumer) = Logger::new(1024);
        info!(logger: logger, "First");
        info!(logger: logger, @raw, "Raw");

        let mut out = String::new();
        consumer.drain(&Anchor::new(), &mut out);
        let lines: Vec<_> = out.lines().map(Consumer::strip_ts).collect();
        assert_eq!(
            lines,
            [r#""level":"info","msg":"First"}"#, r#""level":"info","msg":"Raw","raw":[ 1,  2 ]}"#]
        );
    }

    #[test]
    fn json_error_is_the_value() {
        #[derive(Clone, Copy)]
        struct Fails;

        impl serde::Serialize for Fails {
            fn serialize<S>(&self, _: S) -> Result<S::Ok, S::Error>
            where
                S: serde::Serializer,
            {
                Err(serde::ser::Error::custom("no \"json\""))
            }
        }

        let (mut logger, mut consumer) = Logger::new(1024);
        info!(logger: logger, bad = @(1u8, Fails), n = @1u8, "Bad");

        let mut out = String::new();
        consumer.drain(&Anchor::new(), &mut out);
        assert_eq!(
            Consumer::strip_ts(out.trim_end()),
            r#""level":"info","msg":"Bad","bad":"MALFORMED: no \"json\"","n":1}"#
        );
    }
}
