use std::fmt::Display;
use std::io::{Cursor, Write};
use std::ops::Deref;
use std::str::FromStr;

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "type-hash", derive(oc_type_hash::TypeHash))]
#[cfg_attr(feature = "zerocopy", derive(zerocopy::IntoBytes, zerocopy::Immutable))]
#[repr(transparent)]
pub struct FixedStr<const SIZE: usize>([u8; SIZE]);

impl<const SIZE: usize> FixedStr<SIZE> {
    #[must_use]
    #[track_caller]
    pub const fn new(val: &str) -> Self {
        let bytes = val.as_bytes();
        assert!(bytes.len() <= SIZE, "String too long");

        Self(Self::copy_bytes(val))
    }

    const fn copy_bytes(val: &str) -> [u8; SIZE] {
        let bytes = val.as_bytes();

        // TODO: Confirm this unrolls/memcpys.
        let mut buf = [0; SIZE];
        let mut idx = 0;
        while idx < bytes.len() {
            buf[idx] = bytes[idx];
            idx += 1;
        }

        buf
    }

    #[track_caller]
    pub fn from_display<T>(val: &T) -> Self
    where
        T: Display,
    {
        let mut buf = Cursor::new([0u8; SIZE]);
        write!(&mut buf, "{val}").map_err(|_| TooLong).unwrap();

        Self(buf.into_inner())
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        // Find the first null byte (end of string). If no null byte exists,
        // the entire buffer is the string.
        let end = self.0.iter().position(|byte| *byte == 0x00).unwrap_or(SIZE);

        unsafe { str::from_utf8_unchecked(&self.0[..end]) }
    }
}

impl<const SIZE: usize> Default for FixedStr<SIZE> {
    fn default() -> Self {
        Self([0u8; SIZE])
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
    type Error = TooLong;

    fn try_from(value: &str) -> Result<Self, TooLong> {
        if value.len() > SIZE {
            return Err(TooLong);
        }

        Ok(Self::new(value))
    }
}

#[derive(Debug)]
pub struct TooLong;

impl Display for TooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Too long")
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
    type Err = TooLong;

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
                write!(formatter, "a string of at most {SIZE} bytes")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                FixedStr::try_from(value).map_err(|TooLong| {
                    E::custom(format_args!("String too long; len={}, max={SIZE}", value.len()))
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
    fn unicode_multibyte() {
        let short = S8::new("\u{1f980}");
        assert_eq!(&*short, "\u{1f980}");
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
