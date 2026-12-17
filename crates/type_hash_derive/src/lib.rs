use proc_macro::TokenStream;
use quote::{ToTokens, quote};
use syn::{Data, DeriveInput, Error, Fields, parse_macro_input};

/// Derives `TypeHash` for a struct or enum.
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
                    let __oc_hash = ::oc_type_hash::field(
                        __oc_hash,
                        #name,
                        ::core::mem::offset_of!(Self, #member),
                        <#ty as ::oc_type_hash::TypeHash>::HASH,
                    );
                }
            })
            .collect(),
        Data::Enum(data) => {
            // Only `C` or an integer type gives the tag a defined value.
            let items: Vec<_> = repr.split(['(', ')', ',']).collect();
            let int_repr = items.iter().copied().find(|item| {
                matches!(
                    *item,
                    "u8" | "u16"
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
            });
            if int_repr.is_none() && !items.contains(&"C") {
                return error(&input.ident, "TypeHash needs a `C` or integer `repr` on an enum");
            }

            let has_fields = data
                .variants
                .iter()
                .any(|variant| !matches!(variant.fields, Fields::Unit));
            if has_fields {
                // Rust forbids explicit discriminants on bare `#[repr(C)]` data
                // enums, so `c_int` gives the tag type there.
                let tag_ty = match int_repr {
                    Some(int) => {
                        let ident = syn::Ident::new(int, input.ident.span());
                        quote! { ::core::primitive::#ident }
                    }
                    None => quote! { ::core::ffi::c_int },
                };
                let mut steps = Vec::with_capacity(data.variants.len() + 1);
                steps.push(quote! {
                    let __oc_hash = ::oc_type_hash::mix(
                        ::oc_type_hash::mix(__oc_hash, ::core::mem::size_of::<#tag_ty>() as u64),
                        ::core::mem::align_of::<#tag_ty>() as u64,
                    );
                });
                for (idx, variant) in data.variants.iter().enumerate() {
                    let name = variant.ident.to_string();
                    let disc_init = match &variant.discriminant {
                        Some((_, expr)) => quote! { #expr },
                        None if idx == 0 => quote! { 0 },
                        None => quote! { __oc_disc + 1 },
                    };
                    let field_count = variant.fields.len();
                    let fields = variant.fields.iter().zip(variant.fields.members()).map(
                        |(field, member)| {
                            let field_name = member.to_token_stream().to_string();
                            let ty = &field.ty;

                            quote! {
                                let __oc_hash = ::oc_type_hash::variant_field(
                                    __oc_hash,
                                    #field_name,
                                    <#ty as ::oc_type_hash::TypeHash>::HASH,
                                );
                            }
                        },
                    );

                    steps.push(quote! {
                        let __oc_disc: #tag_ty = #disc_init;
                        let __oc_hash = ::oc_type_hash::variant(
                            __oc_hash,
                            #name,
                            __oc_disc as u128,
                            #field_count,
                        );
                        #(#fields)*
                    });
                }

                steps
            } else {
                data.variants
                    .iter()
                    .map(|variant| {
                        let ident = &variant.ident;
                        let name = ident.to_string();

                        quote! {
                            let __oc_hash =
                                ::oc_type_hash::variant(__oc_hash, #name, Self::#ident as u128, 0);
                        }
                    })
                    .collect()
            }
        }
        Data::Union(_) => return error(&input.ident, "TypeHash does not support unions"),
    };

    let ident = &input.ident;
    let name = ident.to_string();
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    quote! {
        unsafe impl #impl_generics ::oc_type_hash::TypeHash for #ident #ty_generics #where_clause {
            const HASH: u64 = {
                let __oc_hash = ::oc_type_hash::start(
                    #name,
                    ::core::mem::size_of::<Self>(),
                    ::core::mem::align_of::<Self>(),
                );
                let __oc_hash = ::oc_type_hash::repr(__oc_hash, #repr);
                #(#steps)*

                __oc_hash
            };
        }
    }
    .into()
}

fn error(tokens: impl ToTokens, msg: &str) -> TokenStream {
    Error::new_spanned(tokens, msg).into_compile_error().into()
}
