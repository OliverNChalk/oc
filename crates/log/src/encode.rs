use std::fmt::Write as _;
use std::mem::MaybeUninit;

use self::sealed::Sealed;

/// A value copied into the ring as raw bytes on the hot path and rendered on
/// the consumer thread as a JSON value.
///
/// Sealed: implemented only for `str`, `String` and references to them,
/// which `%`, `?` and `@` cannot copy. Everything else logs through one of
/// them.
///
/// `decode` must consume exactly the bytes `encode` wrote for the same value
/// and read nothing past them: the next field's bytes follow directly and may
/// be uninitialised padding.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a string, so cannot be logged as a plain value",
    note = "log `Copy` values with `%v` (Display), `?v` (Debug) or `@v` (JSON)"
)]
pub trait Encode: Sealed {
    fn len(&self) -> usize;
    /// `out.len() == self.len()`.
    fn encode(&self, out: &mut [MaybeUninit<u8>]);
    /// Consumes this value's bytes from the front of `bytes` and writes its
    /// JSON value to `out`.
    ///
    /// # Safety
    ///
    /// `bytes` starts with bytes written by `encode` for a value of this type.
    unsafe fn decode(bytes: &mut &[MaybeUninit<u8>], out: &mut String);
}

/// The field tuple of one record.
pub trait Fields: Sealed {
    fn len(&self) -> usize;
    fn encode(&self, out: &mut [MaybeUninit<u8>]);
    /// Renders `,"name":value` per field, consuming all of `bytes`.
    ///
    /// # Safety
    ///
    /// `bytes` is exactly what `encode` wrote for a value of this type.
    unsafe fn decode(bytes: &[MaybeUninit<u8>], names: &[&str], out: &mut String);
}

mod sealed {
    /// Keeps [`Encode`](super::Encode) and [`Fields`](super::Fields)
    /// implemented only in this crate.
    pub trait Sealed {}
}

/// `%v` in the macros: `v` is copied into the ring and rendered with `Display`
/// on the consumer, so any `Copy + Display` type logs without an [`Encode`]
/// impl.
///
/// `'static` because the bytes outlive the call, `Send` because another
/// thread renders them.
pub struct Display<T>(pub T);

/// `?v` in the macros: as [`Display`], rendered with `Debug`.
pub struct Debug<T>(pub T);

macro_rules! deferred {
    ($name:ident, $fmt:literal) => {
        impl<T: Copy + std::fmt::$name + Send + 'static> Sealed for $name<T> {}

        impl<T: Copy + std::fmt::$name + Send + 'static> Encode for $name<T> {
            #[inline]
            fn len(&self) -> usize {
                size_of::<T>()
            }

            #[inline]
            fn encode(&self, out: &mut [MaybeUninit<u8>]) {
                out.put(self.0);
            }

            unsafe fn decode(bytes: &mut &[MaybeUninit<u8>], out: &mut String) {
                out.push('"');
                // SAFETY: Per the trait contract.
                write!(Escape(out), $fmt, unsafe { bytes.take::<T>() }).unwrap();
                out.push('"');
            }
        }
    };
}

deferred!(Display, "{}");
deferred!(Debug, "{:?}");

/// `@v` in the macros: as [`Display`], rendered with `Serialize` as a JSON
/// value of any type. A `Serialize` error renders as the string
/// `MALFORMED: <error>`.
pub struct Json<T>(pub T);

impl<T> Sealed for Json<T> where T: Copy + serde::Serialize + Send + 'static {}

impl<T> Encode for Json<T>
where
    T: Copy + serde::Serialize + Send + 'static,
{
    #[inline]
    fn len(&self) -> usize {
        size_of::<T>()
    }

    #[inline]
    fn encode(&self, out: &mut [MaybeUninit<u8>]) {
        out.put(self.0);
    }

    unsafe fn decode(bytes: &mut &[MaybeUninit<u8>], out: &mut String) {
        // SAFETY: Per the trait contract.
        let val = unsafe { bytes.take::<T>() };
        let start = out.len();
        // SAFETY: `serde_json` writes only whole `str`s, and a space for a line
        // break keeps UTF-8.
        let json = unsafe { out.as_mut_vec() };
        let res = serde_json::to_writer(&mut *json, &val);
        // Raw JSON keeps its line breaks.
        for byte in &mut json[start..] {
            if matches!(byte, b'\n' | b'\r') {
                *byte = b' ';
            }
        }
        if let Err(err) = res {
            out.truncate(start);
            out.push('"');
            write!(Escape(out), "MALFORMED: {err}").unwrap();
            out.push('"');
        }
    }
}

/// Escapes text written through it into the body of a JSON string.
pub(crate) struct Escape<'a>(pub(crate) &'a mut String);

impl std::fmt::Write for Escape<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        // Escaped bytes are ASCII, so `start` and `i` are char boundaries.
        let mut start = 0;
        for (i, byte) in s.bytes().enumerate() {
            if matches!(byte, b'"' | b'\\' | 0..=0x1f) {
                self.0.push_str(&s[start..i]);
                match byte {
                    b'"' | b'\\' => write!(self.0, "\\{}", char::from(byte)),
                    _ => write!(self.0, "\\u{byte:04x}"),
                }
                .unwrap();
                start = i + 1;
            }
        }
        self.0.push_str(&s[start..]);

        Ok(())
    }
}

/// Typed writes into a frame.
pub(crate) trait Put {
    /// `self.len() == size_of::<T>()`.
    fn put<T: Copy>(&mut self, val: T);
}

impl Put for [MaybeUninit<u8>] {
    #[inline]
    fn put<T: Copy>(&mut self, val: T) {
        assert_eq!(self.len(), size_of::<T>());
        // SAFETY: `self` is exactly `size_of::<T>()` writable bytes.
        unsafe { self.as_mut_ptr().cast::<T>().write_unaligned(val) }
    }
}

/// Typed reads from the front of a frame.
pub(crate) trait Take {
    /// # Safety
    ///
    /// `self` starts with a `T` written by [`Put::put`].
    unsafe fn take<T: Copy>(&mut self) -> T;
}

impl Take for &[MaybeUninit<u8>] {
    #[inline]
    unsafe fn take<T: Copy>(&mut self) -> T {
        let (val, rest) = self.split_at(size_of::<T>());
        *self = rest;
        // SAFETY: Per the caller.
        unsafe { val.as_ptr().cast::<T>().read_unaligned() }
    }
}

impl Sealed for () {}

impl Fields for () {
    fn len(&self) -> usize {
        0
    }

    fn encode(&self, out: &mut [MaybeUninit<u8>]) {
        assert!(out.is_empty());
    }

    unsafe fn decode(bytes: &[MaybeUninit<u8>], names: &[&str], _: &mut String) {
        assert!(bytes.is_empty());
        assert_eq!(names, &[] as &[&str]);
    }
}

macro_rules! tuple {
    ($($T:ident $i:tt),+) => {
        impl<$($T: Encode),+> Sealed for ($($T,)+) {}

        impl<$($T: Encode),+> Fields for ($($T,)+) {
            #[inline]
            fn len(&self) -> usize {
                0 $(+ self.$i.len())+
            }

            #[inline]
            fn encode(&self, out: &mut [MaybeUninit<u8>]) {
                $(
                    let (field, out) = out.split_at_mut(self.$i.len());
                    self.$i.encode(field);
                )+
                assert!(out.is_empty());
            }

            unsafe fn decode(mut bytes: &[MaybeUninit<u8>], names: &[&str], out: &mut String) {
                $(
                    // Names are identifiers, so need no escaping.
                    out.push_str(",\"");
                    out.push_str(names[$i]);
                    out.push_str("\":");
                    // SAFETY: `encode` wrote the fields in this order and each
                    // `decode` consumes exactly its own bytes.
                    unsafe { $T::decode(&mut bytes, out) };
                )+
                assert!(bytes.is_empty());
            }
        }
    };
}

tuple!(A 0);
tuple!(A 0, B 1);
tuple!(A 0, B 1, C 2);
tuple!(A 0, B 1, C 2, D 3);
tuple!(A 0, B 1, C 2, D 3, E 4);
tuple!(A 0, B 1, C 2, D 3, E 4, F 5);
tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6);
tuple!(A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7);

impl Sealed for str {}

impl Encode for str {
    #[inline]
    fn len(&self) -> usize {
        4 + Self::len(self)
    }

    #[inline]
    fn encode(&self, out: &mut [MaybeUninit<u8>]) {
        let (len, val) = out.split_at_mut(4);
        len.put(Self::len(self) as u32);
        val.write_copy_of_slice(self.as_bytes());
    }

    unsafe fn decode(bytes: &mut &[MaybeUninit<u8>], out: &mut String) {
        // SAFETY: Per the trait contract.
        let len = unsafe { bytes.take::<u32>() } as usize;
        let (val, rest) = bytes.split_at(len);
        *bytes = rest;
        // SAFETY: `encode` wrote `len` bytes of a `str` after the length.
        let val = unsafe { val.assume_init_ref() };
        out.push('"');
        Escape(out)
            .write_str(Self::from_utf8(val).unwrap())
            .unwrap();
        out.push('"');
    }
}

impl Sealed for String {}

impl Encode for String {
    #[inline]
    fn len(&self) -> usize {
        Encode::len(self.as_str())
    }

    #[inline]
    fn encode(&self, out: &mut [MaybeUninit<u8>]) {
        self.as_str().encode(out);
    }

    unsafe fn decode(bytes: &mut &[MaybeUninit<u8>], out: &mut String) {
        // SAFETY: Per the trait contract.
        unsafe { str::decode(bytes, out) };
    }
}

impl<T: Encode + ?Sized> Sealed for &T {}

impl<T: Encode + ?Sized> Encode for &T {
    #[inline]
    fn len(&self) -> usize {
        T::len(self)
    }

    #[inline]
    fn encode(&self, out: &mut [MaybeUninit<u8>]) {
        T::encode(self, out);
    }

    unsafe fn decode(bytes: &mut &[MaybeUninit<u8>], out: &mut String) {
        // SAFETY: Per the trait contract.
        unsafe { T::decode(bytes, out) };
    }
}
