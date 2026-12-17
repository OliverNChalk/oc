//! Structural type hashes.
//!
//! Two builds give a type the same [`TypeHash::HASH`] only if its name, size,
//! alignment, `repr`, fields and variants are the same in both, at all depths.

use std::sync::atomic::{AtomicBool, AtomicU64};

pub use oc_type_hash_derive::TypeHash;

/// A type with a hash of its structure. Use the derive; a safe impl does not
/// compile:
///
/// ```compile_fail,E0200
/// struct Msg(u64);
///
/// impl oc_type_hash::TypeHash for Msg {
///     const HASH: u64 = 1;
/// }
/// ```
///
/// The derive refuses an enum with no `C` or integer type in its `repr`:
///
/// ```compile_fail
/// #[derive(oc_type_hash::TypeHash)]
/// #[repr(align(4))]
/// enum Side {
///     Buy,
///     Sell,
/// }
/// ```
///
/// # Safety
///
/// Two types with a different layout must not have the same `HASH`: unsafe
/// code takes an equal hash as proof of an equal layout.
pub unsafe trait TypeHash {
    const HASH: u64;
}

/// Starts the hash of a type.
#[must_use]
pub const fn start(name: &str, size: usize, align: usize) -> u64 {
    let endian = if cfg!(target_endian = "big") { 1 } else { 0 };
    mix(mix(mix(fnv1a(0xcbf2_9ce4_8422_2325, name.as_bytes()), endian), size as u64), align as u64)
}

/// Mixes the text of the `repr` attributes into the hash of a type.
#[must_use]
pub const fn repr(hash: u64, repr: &str) -> u64 {
    fnv1a(hash, repr.as_bytes())
}

/// Mixes a field into the hash of its struct.
#[must_use]
pub const fn field(hash: u64, name: &str, offset: usize, ty: u64) -> u64 {
    mix(mix(fnv1a(hash, name.as_bytes()), offset as u64), ty)
}

/// Mixes a variant into the hash of its enum.
#[must_use]
pub const fn variant(hash: u64, name: &str, discriminant: u128, fields: usize) -> u64 {
    mix(
        mix(mix(fnv1a(hash, name.as_bytes()), discriminant as u64), (discriminant >> 64) as u64),
        fields as u64,
    )
}

/// Mixes a field of an enum variant into the hash of its enum.
#[must_use]
pub const fn variant_field(hash: u64, name: &str, ty: u64) -> u64 {
    mix(fnv1a(hash, name.as_bytes()), ty)
}

/// Mixes `val` into `hash`.
#[must_use]
pub const fn mix(hash: u64, val: u64) -> u64 {
    fnv1a(hash, &val.to_le_bytes())
}

const fn fnv1a(mut hash: u64, bytes: &[u8]) -> u64 {
    let mut idx = 0;
    while idx < bytes.len() {
        hash = (hash ^ bytes[idx] as u64).wrapping_mul(0x0000_0100_0000_01b3);
        idx += 1;
    }

    // Mix the length so adjacent names cannot run together.
    (hash ^ bytes.len() as u64).wrapping_mul(0x0000_0100_0000_01b3)
}

macro_rules! primitive {
    ($($ty:ty),*) => {$(
        unsafe impl TypeHash for $ty {
            const HASH: u64 = start(stringify!($ty), size_of::<$ty>(), align_of::<$ty>());
        }
    )*};
}

primitive!(bool, f32, f64, i8, i16, i32, i64, i128, u8, u16, u32, u64, u128, AtomicBool, AtomicU64);

#[cfg(feature = "zerocopy")]
primitive!(
    zerocopy::little_endian::F32,
    zerocopy::little_endian::F64,
    zerocopy::little_endian::I16,
    zerocopy::little_endian::I32,
    zerocopy::little_endian::I64,
    zerocopy::little_endian::I128,
    zerocopy::little_endian::U16,
    zerocopy::little_endian::U32,
    zerocopy::little_endian::U64,
    zerocopy::little_endian::U128,
    zerocopy::big_endian::F32,
    zerocopy::big_endian::F64,
    zerocopy::big_endian::I16,
    zerocopy::big_endian::I32,
    zerocopy::big_endian::I64,
    zerocopy::big_endian::I128,
    zerocopy::big_endian::U16,
    zerocopy::big_endian::U32,
    zerocopy::big_endian::U64,
    zerocopy::big_endian::U128
);

unsafe impl<T, const LEN: usize> TypeHash for [T; LEN]
where
    T: TypeHash,
{
    const HASH: u64 =
        mix(mix(start("array", size_of::<Self>(), align_of::<Self>()), LEN as u64), T::HASH);
}
