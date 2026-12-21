//! Structured logging with deferred formatting. The hot path copies raw field
//! bytes into an SPSC ring; a consumer thread renders them as JSON lines.
//!
//! Call [`init`] once and log from any thread through a per-thread ring.
//!
//! Fields use tracing's event syntax, message last: `k = v`, `k = %v`,
//! `k = ?v`, `k = @v` and the shorthands `k`, `%k`, `?k`, `@k`. Plain values
//! are strings (see [`Encode`]); `%`, `?` and `@` copy any `Copy` value and
//! render it on the consumer with `Display`, `Debug` or `Serialize`. That impl
//! must not log, panic or block. There are no format strings, spans or targets.
//!
//! Each record is one line,
//! `{"ts":"<RFC 3339>","level":"info","msg":"..","k":"v",..}`. A `@` value is
//! JSON of any type; every other field value is a string.

#[doc(hidden)]
pub use crate::encode::Fields;
pub use crate::encode::{Debug, Display, Encode, Json};
pub use crate::logger::Level;
#[doc(hidden)]
pub use crate::logger::Meta;
// Explicit rings, public only for the bench.
#[doc(hidden)]
pub use crate::logger::{Consumer, Logger};
#[doc(hidden)]
pub use crate::thread::log;
pub use crate::thread::{assert_flush, flush, init, init_on_panic, init_thread, init_with};

mod encode;
mod logger;
mod macros;
mod ring;
mod thread;
