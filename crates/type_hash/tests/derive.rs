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

#[test]
#[allow(dead_code)]
fn data_enum_variants() {
    mod base {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(u64)]
        pub enum Event {
            Ping,
            Fill(u32, u64),
            Order { price: f64, qty: u64 },
        }
    }
    mod same {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(u64)]
        pub enum Event {
            Ping,
            Fill(u32, u64),
            Order { price: f64, qty: u64 },
        }
    }
    mod reordered {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(u64)]
        pub enum Event {
            Fill(u32, u64),
            Ping,
            Order { price: f64, qty: u64 },
        }
    }
    mod swapped_tuple {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(u64)]
        pub enum Event {
            Ping,
            Fill(u64, u32),
            Order { price: f64, qty: u64 },
        }
    }
    mod renamed_field {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(u64)]
        pub enum Event {
            Ping,
            Fill(u32, u64),
            Order { px: f64, qty: u64 },
        }
    }
    mod retyped_field {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(u64)]
        pub enum Event {
            Ping,
            Fill(i32, u64),
            Order { price: f64, qty: u64 },
        }
    }
    mod explicit_disc {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(u64)]
        pub enum Event {
            Ping = 1,
            Fill(u32, u64),
            Order { price: f64, qty: u64 },
        }
    }
    mod repr_c {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(C, u64)]
        pub enum Event {
            Ping,
            Fill(u32, u64),
            Order { price: f64, qty: u64 },
        }
    }
    mod repr_c_only {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(C)]
        pub enum Event {
            Ping,
            Fill(u32, u64),
            Order { price: f64, qty: u64 },
        }
    }
    mod self_disc_a {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(u16)]
        pub enum Event {
            Data(u8) = Self::START,
            Stop,
        }

        impl Event {
            const START: u16 = 3;
        }
    }
    mod self_disc_b {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(u16)]
        pub enum Event {
            Data(u8) = Self::START,
            Stop,
        }

        impl Event {
            const START: u16 = 4;
        }
    }

    assert_eq!(base::Event::HASH, same::Event::HASH);
    assert_ne!(base::Event::HASH, reordered::Event::HASH);
    assert_ne!(base::Event::HASH, swapped_tuple::Event::HASH);
    assert_ne!(base::Event::HASH, renamed_field::Event::HASH);
    assert_ne!(base::Event::HASH, retyped_field::Event::HASH);
    assert_ne!(base::Event::HASH, explicit_disc::Event::HASH);
    assert_ne!(base::Event::HASH, repr_c::Event::HASH);
    assert_ne!(repr_c::Event::HASH, repr_c_only::Event::HASH);
    assert_ne!(self_disc_a::Event::HASH, self_disc_b::Event::HASH);
}

#[cfg(feature = "zerocopy")]
#[test]
fn zerocopy_byteorder() {
    mod le {
        use oc_type_hash::TypeHash;
        use zerocopy::little_endian::{U16, U32, U64};

        #[derive(TypeHash)]
        #[repr(C)]
        pub struct Header {
            pub seq: U64,
            pub len: U32,
            pub tag: U16,
        }
    }
    mod be {
        use oc_type_hash::TypeHash;
        use zerocopy::big_endian::{U16, U32, U64};

        #[derive(TypeHash)]
        #[repr(C)]
        pub struct Header {
            pub seq: U64,
            pub len: U32,
            pub tag: U16,
        }
    }
    mod native {
        use oc_type_hash::TypeHash;

        #[derive(TypeHash)]
        #[repr(C)]
        pub struct Header {
            pub seq: u64,
            pub len: u32,
            pub tag: u16,
        }
    }

    assert_ne!(le::Header::HASH, be::Header::HASH);
    assert_ne!(le::Header::HASH, native::Header::HASH);
    assert_ne!(zerocopy::little_endian::U64::HASH, zerocopy::big_endian::U64::HASH);
    assert_ne!(zerocopy::little_endian::U64::HASH, u64::HASH);
}
