use proc_macro::TokenStream;
use quote::{ToTokens, quote};
use syn::{Data, DeriveInput, Error, Fields, parse_macro_input};

/// Derives `TypeHash` for a struct, or for an enum with no fields.
///
/// The type must have a `repr` attribute. That of an enum must have `C` or an
/// integer type.
#[proc_macro_derive(TypeHash)]
pub fn derive(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    // The `repr` text with no spaces; it alone gives the width of an enum tag.
    let repr: String = input
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("repr"))
        .map(|attr| attr.meta.to_token_stream().to_string().replace(' ', ""))
        .collect();
    if repr.is_empty() {
        return error(&input.ident, "TypeHash needs a `repr` attribute");
    }

    let steps: Vec<_> = match &input.data {
        Data::Struct(data) => data
            .fields
            .iter()
            .zip(data.fields.members())
            .map(|(field, member)| {
                let name = member.to_token_stream().to_string();
                let ty = &field.ty;

                quote! {
                    let hash = ::oc_type_hash::field(
                        hash,
                        #name,
                        ::core::mem::offset_of!(Self, #member),
                        <#ty as ::oc_type_hash::TypeHash>::HASH,
                    );
                }
            })
            .collect(),
        Data::Enum(data) => {
            // Only `C` or an integer type gives the tag a defined value.
            if !repr.split(['(', ')', ',']).any(|item| {
                matches!(
                    item,
                    "C" | "u8"
                        | "u16"
                        | "u32"
                        | "u64"
                        | "u128"
                        | "usize"
                        | "i8"
                        | "i16"
                        | "i32"
                        | "i64"
                        | "i128"
                        | "isize"
                )
            }) {
                return error(&input.ident, "TypeHash needs a `C` or integer `repr` on an enum");
            }
            if let Some(variant) = data
                .variants
                .iter()
                .find(|variant| !matches!(variant.fields, Fields::Unit))
            {
                return error(variant, "TypeHash does not support variants with fields");
            }

            data.variants
                .iter()
                .map(|variant| {
                    let ident = &variant.ident;
                    let name = ident.to_string();

                    quote! {
                        let hash = ::oc_type_hash::variant(hash, #name, Self::#ident as u128);
                    }
                })
                .collect()
        }
        Data::Union(_) => return error(&input.ident, "TypeHash does not support unions"),
    };

    let ident = &input.ident;
    let name = ident.to_string();
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    quote! {
        unsafe impl #impl_generics ::oc_type_hash::TypeHash for #ident #ty_generics #where_clause {
            const HASH: u64 = {
                let hash = ::oc_type_hash::start(
                    #name,
                    ::core::mem::size_of::<Self>(),
                    ::core::mem::align_of::<Self>(),
                );
                let hash = ::oc_type_hash::repr(hash, #repr);
                #(#steps)*

                hash
            };
        }
    }
    .into()
}

fn error(tokens: impl ToTokens, msg: &str) -> TokenStream {
    Error::new_spanned(tokens, msg).into_compile_error().into()
}
