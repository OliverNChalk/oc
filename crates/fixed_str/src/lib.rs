use std::fmt::Display;
use std::io::{Cursor, Write};
use std::ops::Deref;
use std::str::FromStr;

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "type-hash", derive(oc_type_hash::TypeHash))]
#[cfg_attr(
    feature = "zerocopy",
    derive(zerocopy::TryFromBytes, zerocopy::IntoBytes, zerocopy::Immutable)
)]
#[repr(transparent)]
pub struct FixedStr<const SIZE: usize> {
    #[cfg_attr(feature = "zerocopy", zerocopy(invariant(Self::valid(bytes.unaligned_as_ref()))))]
    bytes: [u8; SIZE],
}

impl<const SIZE: usize> FixedStr<SIZE> {
    #[must_use]
    #[track_caller]
    pub const fn new(val: &str) -> Self {
        match Self::pad(val.as_bytes()) {
            Ok(bytes) => Self { bytes },
            Err(Error::TooLong) => panic!("String too long"),
            Err(Error::NotAscii) => panic!("String not ASCII"),
            Err(Error::Nul) => panic!("String has NUL"),
        }
    }

    /// # Safety
    ///
    /// - `bytes` must be ASCII with only null bytes after the first null byte.
    #[must_use]
    pub const unsafe fn from_bytes_unchecked(bytes: [u8; SIZE]) -> Self {
        debug_assert!(Self::valid(&bytes), "Bytes not valid");

        Self { bytes }
    }

    // Copies `val` and fills the rest with null bytes.
    const fn pad(val: &[u8]) -> Result<[u8; SIZE], Error> {
        if val.len() > SIZE {
            return Err(Error::TooLong);
        }

        let mut bytes = [0; SIZE];
        let mut idx = 0;
        while idx < val.len() {
            match val[idx] {
                0x00 => return Err(Error::Nul),
                0x80.. => return Err(Error::NotAscii),
                byte => bytes[idx] = byte,
            }
            idx += 1;
        }

        Ok(bytes)
    }

    // ASCII with only null bytes after the first null byte.
    #[expect(clippy::needless_bitwise_bool, reason = "a lazy operator stops vectorization")]
    const fn valid(bytes: &[u8; SIZE]) -> bool {
        let mut high = 0;
        let mut idx = 0;
        while idx < SIZE {
            high |= bytes[idx];
            idx += 1;
        }

        let mut gap = false;
        let mut idx = 1;
        while idx < SIZE {
            gap |= (bytes[idx - 1] == 0) & (bytes[idx] != 0);
            idx += 1;
        }

        high < 0x80 && !gap
    }

    #[track_caller]
    pub fn from_display<T>(val: &T) -> Self
    where
        T: Display,
    {
        let mut buf = Cursor::new([0u8; SIZE]);
        write!(&mut buf, "{val}")
            .map_err(|_| Error::TooLong)
            .unwrap();
        let len = usize::try_from(buf.position()).unwrap();

        Self { bytes: Self::pad(&buf.into_inner()[..len]).unwrap() }
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        // Find the first null byte (end of string). If no null byte exists,
        // the entire buffer is the string.
        let end = self
            .bytes
            .iter()
            .position(|byte| *byte == 0x00)
            .unwrap_or(SIZE);

        unsafe { str::from_utf8_unchecked(&self.bytes[..end]) }
    }
}

impl<const SIZE: usize> Default for FixedStr<SIZE> {
    fn default() -> Self {
        Self { bytes: [0u8; SIZE] }
    }
}

impl<const SIZE: usize> Deref for FixedStr<SIZE> {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl<const SIZE: usize> std::fmt::Debug for FixedStr<SIZE> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.as_str())
    }
}

impl<const SIZE: usize> Display for FixedStr<SIZE> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl<const SIZE: usize> From<&Self> for FixedStr<SIZE> {
    fn from(value: &Self) -> Self {
        *value
    }
}

impl<const SIZE: usize> TryFrom<&str> for FixedStr<SIZE> {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self, Error> {
        Self::pad(value.as_bytes()).map(|bytes| Self { bytes })
    }
}

#[derive(Debug)]
pub enum Error {
    TooLong,
    NotAscii,
    Nul,
}

impl Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::TooLong => "Too long",
            Self::NotAscii => "Not ASCII",
            Self::Nul => "Has NUL",
        })
    }
}

impl<const SIZE: usize> PartialEq<str> for FixedStr<SIZE> {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl<const SIZE: usize> PartialEq<&str> for FixedStr<SIZE> {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl<const SIZE: usize> FromStr for FixedStr<SIZE> {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_from(s)
    }
}

#[cfg(feature = "serde")]
impl<const SIZE: usize> serde::Serialize for FixedStr<SIZE> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

#[cfg(feature = "serde")]
impl<'de, const SIZE: usize> serde::Deserialize<'de> for FixedStr<SIZE> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct Visitor<const SIZE: usize>;

        impl<const SIZE: usize> serde::de::Visitor<'_> for Visitor<SIZE> {
            type Value = FixedStr<SIZE>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(formatter, "an ASCII string of at most {SIZE} bytes")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                FixedStr::try_from(value).map_err(|err| match err {
                    Error::TooLong => {
                        E::custom(format_args!("String too long; len={}, max={SIZE}", value.len()))
                    }
                    Error::NotAscii => E::custom("String not ASCII"),
                    Error::Nul => E::custom("String has NUL"),
                })
            }
        }

        deserializer.deserialize_str(Visitor)
    }
}

pub trait ToStr {
    fn to_str<const SIZE: usize>(&self) -> FixedStr<SIZE>;
}

impl<T> ToStr for T
where
    T: Display,
{
    fn to_str<const SIZE: usize>(&self) -> FixedStr<SIZE> {
        FixedStr::from_display(self)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    type S8 = FixedStr<8>;

    #[test]
    fn empty_string() {
        let short = S8::new("");
        assert_eq!(&*short, "");
    }

    #[test]
    fn single_char() {
        let short = S8::new("a");
        assert_eq!(&*short, "a");
    }

    #[test]
    fn exact_capacity() {
        let short = S8::new("12345678");
        assert_eq!(&*short, "12345678");
    }

    #[test]
    #[should_panic(expected = "String too long")]
    fn overflow_panics() {
        let _ = S8::new("123456789");
    }

    #[test]
    #[should_panic(expected = "String not ASCII")]
    fn not_ascii_panics() {
        let _ = S8::new("\u{e9}");
    }

    #[test]
    #[should_panic(expected = "String has NUL")]
    fn nul_panics() {
        let _ = S8::new("a\0b");
    }

    #[test]
    #[should_panic(expected = "String too long")]
    fn unicode_overflow() {
        let _ = S8::new("\u{1f980}\u{1f980}\u{1f980}");
    }

    #[test]
    fn default_is_empty() {
        assert_eq!(&*S8::default(), "");
        assert_eq!(S8::default(), S8::new(""));
    }

    #[test]
    fn size_1() {
        type S1 = FixedStr<1>;
        assert_eq!(&*S1::new(""), "");
        assert_eq!(&*S1::new("x"), "x");
    }

    #[test]
    #[should_panic(expected = "String too long")]
    fn size_1_overflow() {
        let _ = FixedStr::<1>::new("ab");
    }

    #[test]
    fn special_chars() {
        let short = S8::new("\n\t\r");
        assert_eq!(&*short, "\n\t\r");
    }

    #[cfg(feature = "serde")]
    #[test]
    #[should_panic(expected = "String too long")]
    fn deserialize_overflow() {
        let _: S8 = serde_json::from_str(r#""123456789""#).unwrap();
    }

    #[cfg(feature = "serde")]
    #[test]
    #[should_panic(expected = "String not ASCII")]
    fn deserialize_not_ascii() {
        let _: S8 = serde_json::from_str(r#""\u00e9""#).unwrap();
    }

    #[cfg(feature = "serde")]
    #[test]
    #[should_panic(expected = "String has NUL")]
    fn deserialize_nul() {
        let _: S8 = serde_json::from_str(r#""a\u0000b""#).unwrap();
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "Bytes not valid")]
    fn from_bytes_unchecked_not_valid() {
        let _ = unsafe { S8::from_bytes_unchecked(*b"a\0b\0\0\0\0\0") };
    }

    #[test]
    fn from_display_fits() {
        let short = S8::from_display(&"hello");
        assert_eq!(short, S8::new("hello"));
    }

    #[should_panic = "TooLong"]
    #[test]
    fn from_display_overflows() {
        S8::from_display(&"hello world no fit");
    }

    #[should_panic = "NotAscii"]
    #[test]
    fn from_display_not_ascii() {
        S8::from_display(&"\u{e9}");
    }

    #[should_panic = "Nul"]
    #[test]
    fn from_display_nul() {
        S8::from_display(&"a\0");
    }

    #[test]
    fn try_from_fits() {
        let short = S8::try_from("hello").unwrap();
        assert_eq!(short, "hello");
    }

    #[should_panic = "TooLong"]
    #[test]
    fn try_from_overflows() {
        S8::try_from("hello world no fit").unwrap();
    }

    #[test]
    fn try_from_not_ascii() {
        assert!(matches!(S8::try_from("\u{e9}"), Err(Error::NotAscii)));
    }

    #[test]
    fn try_from_nul() {
        assert!(matches!(S8::try_from("a\0"), Err(Error::Nul)));
    }

    proptest! {
        #[test]
        fn roundtrip(input in "[a-zA-Z0-9]{0,8}") {
            let short = S8::new(&input);
            assert_eq!(&*short, input);
        }

    #[cfg(feature = "serde")]
        #[test]
        fn serde_roundtrip(input in "[a-zA-Z0-9]{0,8}") {
            let short = S8::new(&input);
            let json = serde_json::to_string(&short).unwrap();
            let back: S8 = serde_json::from_str(&json).unwrap();
            assert_eq!(short, back);
            assert_eq!(&*back, input);
        }

        #[cfg(feature = "zerocopy")]
        #[test]
        fn zerocopy_roundtrip(input in "[a-zA-Z0-9]{0,8}") {
            use zerocopy::{IntoBytes, TryFromBytes};

            let short = S8::new(&input);
            let back = S8::try_read_from_bytes(short.as_bytes()).unwrap();
            assert_eq!(short, back);
            assert_eq!(&*back, input);
        }

        #[cfg(feature = "zerocopy")]
        #[test]
        fn zerocopy_reads_only_valid(
            text in prop::collection::vec(1u8..0x80, 0..=8),
            fault in prop::option::of((0usize..8, any::<u8>())),
        ) {
            use zerocopy::TryFromBytes;

            let mut bytes = [0; 8];
            bytes[..text.len()].copy_from_slice(&text);
            if let Some((idx, byte)) = fault {
                bytes[idx] = byte;
            }

            let end = bytes.iter().position(|byte| *byte == 0x00).unwrap_or(8);
            let read = S8::try_read_from_bytes(&bytes);
            if bytes[..end].is_ascii() && bytes[end..] == [0; 8][end..] {
                let text = str::from_utf8(&bytes[..end]).unwrap();
                assert_eq!(read.unwrap(), S8::new(text));
                assert_eq!(unsafe { S8::from_bytes_unchecked(bytes) }, S8::new(text));
            } else {
                assert!(read.is_err());
            }
        }

        #[test]
        fn clone_equals_original(input in "[a-zA-Z0-9]{0,8}") {
            let short = S8::new(&input);
            assert_eq!(short, short.clone());
        }

        #[test]
        fn display_equals_deref(input in "[a-zA-Z0-9]{0,8}") {
            let short = S8::new(&input);
            assert_eq!(format!("{short}"), &*short);
        }

        #[test]
        fn ord_consistent_with_str(left in "[a-z]{0,8}", right in "[a-z]{0,8}") {
            let sa = S8::new(&left);
            let sb = S8::new(&right);
            assert_eq!(sa.cmp(&sb), left.cmp(&right));
        }
    }
}
