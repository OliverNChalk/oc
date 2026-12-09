use oc_type_hash::TypeHash;

/// Defines a module with a `Msg` struct and the `Side` enum it holds.
macro_rules! schema {
    ($module:ident, [$($variant:ident),*], {$($field:ident: $ty:ty),*}) => {
        mod $module {
            use oc_type_hash::TypeHash;

            #[derive(TypeHash)]
            #[repr(u8)]
            pub enum Side {
                $($variant),*
            }

            #[derive(TypeHash)]
            #[repr(C)]
            pub struct Msg {
                $(pub $field: $ty),*
            }
        }
    };
}

schema!(base, [None, Buy, Sell], { price: f64, amount: f64, side: Side, tag: [u8; 7] });
schema!(same, [None, Buy, Sell], { price: f64, amount: f64, side: Side, tag: [u8; 7] });
schema!(swapped, [None, Buy, Sell], { amount: f64, price: f64, side: Side, tag: [u8; 7] });
schema!(renamed, [None, Buy, Sell], { price: f64, size: f64, side: Side, tag: [u8; 7] });
schema!(retyped, [None, Buy, Sell], { price: f64, amount: u64, side: Side, tag: [u8; 7] });
schema!(inserted, [None, Hold, Buy, Sell], { price: f64, amount: f64, side: Side, tag: [u8; 7] });
schema!(resized, [None, Buy, Sell], { price: f64, amount: f64, side: Side, tag: [u8; 15] });

#[derive(TypeHash)]
#[repr(transparent)]
struct Wrapper<const SIZE: usize>([u8; SIZE]);

/// Defines a module with a `Tag` enum of the given `repr` and discriminant.
macro_rules! tag {
    ($module:ident, ($($repr:tt)*), $discriminant:expr) => {
        mod $module {
            use oc_type_hash::TypeHash;

            #[derive(TypeHash)]
            #[repr($($repr)*)]
            pub enum Tag {
                Only = $discriminant,
            }
        }
    };
}

tag!(byte_tag, (u8, align(4)), 1);
tag!(word_tag, (u32), 1);
tag!(low_bits, (u128), 1);
tag!(high_bits, (u128), 1 + (1 << 64));

#[test]
fn same_structure() {
    assert_eq!(base::Msg::HASH, same::Msg::HASH);
}

#[test]
fn swapped_fields() {
    // Both layouts have the same size.
    assert_eq!(size_of::<base::Msg>(), size_of::<swapped::Msg>());
    assert_ne!(base::Msg::HASH, swapped::Msg::HASH);
}

#[test]
fn renamed_field() {
    assert_ne!(base::Msg::HASH, renamed::Msg::HASH);
}

#[test]
fn retyped_field() {
    assert_eq!(size_of::<base::Msg>(), size_of::<retyped::Msg>());
    assert_ne!(base::Msg::HASH, retyped::Msg::HASH);
}

#[test]
fn inserted_variant() {
    // The enum is one level below `Msg`.
    assert_eq!(size_of::<base::Msg>(), size_of::<inserted::Msg>());
    assert_ne!(base::Msg::HASH, inserted::Msg::HASH);
}

#[test]
fn resized_array() {
    assert_ne!(base::Msg::HASH, resized::Msg::HASH);
}

#[test]
fn const_generic() {
    assert_ne!(Wrapper::<4>::HASH, Wrapper::<8>::HASH);
}

#[test]
fn tag_width() {
    // Both enums have the same size and alignment.
    assert_eq!(size_of::<byte_tag::Tag>(), size_of::<word_tag::Tag>());
    assert_eq!(align_of::<byte_tag::Tag>(), align_of::<word_tag::Tag>());
    assert_ne!(byte_tag::Tag::HASH, word_tag::Tag::HASH);
}

#[test]
fn wide_discriminant() {
    assert_ne!(low_bits::Tag::HASH, high_bits::Tag::HASH);
}
