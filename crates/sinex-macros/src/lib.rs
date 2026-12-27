//! Derives for `sinex-model`.
//!
//! `#[derive(EventPayload)]` reads one `#[event(...)]` attribute and registers
//! the kind's declaration from it. The declaration's rules read the
//! serialized payload, so the fields they name may not be renamed by serde.
//!
//! ```text
//! #[event(
//!     type = "command.executed",   // stored event type
//!     key = ["native_id"],         // or `key = location`
//!     key_when_nonempty(field = message_id, fields = ["service", "message_id"]),
//!                                  // optional: these fields identify a record whose field holds
//!                                  // non-blank text; `key` identifies the others
//!     replace = newer,             // or `replace = repeat`
//!     time = started_at,           // a `Timestamp` or `Option<Timestamp>` field; omit for unknown.
//!                                  // `time = [kernel_at, logged_at]` takes the first one present
//!     quality = intrinsic,         // TimeQuality variant, snake_case
//!     removed_when = deleted_at,   // optional `Option<_>` field: Some means removed at source
//!     removed_if = trashed,        // or a `bool` field: true means removed at source, when the
//!                                  // source marks removal without always giving its time
//!     keep_known = ["title"],      // optional fields a newer reading does not erase
//!     search = words,              // immutable request in the kind registration
//!     index_text = words,          // opt into the local index
//!     text_fields = ["command"],   // optional: otherwise all string values
//!     owns(field = content, size = size, when = stored), // optional: stored bytes the event owns
//! )]
//! ```
//!
//! `#[derive(DbCheck)]` on a fieldless enum lists its variants in snake_case,
//! matching `#[serde(rename_all = "snake_case")]`.
use proc_macro::TokenStream;
use proc_macro2::Span;
use quote::quote;
use syn::ext::IdentExt;
use syn::parse::Parse;
use syn::{Data, DeriveInput, Fields, Ident, LitStr, Type, parse_macro_input};

#[proc_macro_derive(EventPayload, attributes(event))]
pub fn event_payload(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand_event_payload(&input) {
        Ok(tokens) => tokens.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

#[proc_macro_derive(DbCheck)]
pub fn db_check(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand_db_check(&input) {
        Ok(tokens) => tokens.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

/// Return the serialized tag of an internally tagged enum.
#[proc_macro_derive(TagName, attributes(serde))]
pub fn tag_name(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand_tag_name(&input) {
        Ok(tokens) => tokens.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

fn serde_disallowed(attrs: &[syn::Attribute], keys: &[&str]) -> syn::Result<Option<String>> {
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("serde")) {
        let entries = attr.parse_args_with(
            syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
        )?;
        for entry in entries {
            for &key in keys {
                if entry.path().is_ident(key) {
                    return Ok(Some(key.to_owned()));
                }
            }
        }
    }
    Ok(None)
}

fn serde_value(attrs: &[syn::Attribute], key: &str) -> syn::Result<Option<LitStr>> {
    let mut value = None;
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("serde")) {
        let entries = attr.parse_args_with(
            syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
        )?;
        for entry in entries {
            if entry.path().is_ident(key) {
                let syn::Meta::NameValue(entry) = entry else {
                    return Err(syn::Error::new_spanned(entry, "expected a string value"));
                };
                let syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(text),
                    ..
                }) = &entry.value
                else {
                    return Err(syn::Error::new_spanned(entry, "expected a string value"));
                };
                value = Some(text.clone());
            }
        }
    }
    Ok(value)
}

fn expand_tag_name(input: &DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let name = &input.ident;
    let Data::Enum(data) = &input.data else {
        return Err(syn::Error::new_spanned(name, "TagName derives on enums"));
    };
    let tag = serde_value(&input.attrs, "tag")?
        .ok_or_else(|| syn::Error::new_spanned(name, "TagName needs #[serde(tag = \"name\")]"))?;
    // Report the tag requirement at the literal. The parser sees only the
    // string contents, so its token diagnostic has no useful source span.
    let Ok(method) = syn::parse_str::<Ident>(&tag.value()) else {
        return Err(syn::Error::new_spanned(
            &tag,
            "the tag must be a Rust method name",
        ));
    };
    let rename_all = serde_value(&input.attrs, "rename_all")?;
    if let Some(rename) = &rename_all
        && !matches!(rename.value().as_str(), "snake_case" | "kebab-case")
    {
        return Err(syn::Error::new_spanned(
            rename,
            "TagName supports snake_case and kebab-case",
        ));
    }
    let mut arms = Vec::new();
    for variant in &data.variants {
        let ident = &variant.ident;
        let text = match serde_value(&variant.attrs, "rename")? {
            Some(text) => text,
            None => {
                let name = ident.unraw().to_string();
                let renamed = match rename_all.as_ref().map(LitStr::value).as_deref() {
                    Some(rule @ ("snake_case" | "kebab-case")) => {
                        let mut text = String::new();
                        for (index, character) in name.chars().enumerate() {
                            if index > 0 && character.is_uppercase() {
                                text.push(if rule == "snake_case" { '_' } else { '-' });
                            }
                            // Serde lowercases only ASCII in variant names.
                            text.push(character.to_ascii_lowercase());
                        }
                        text
                    }
                    _ => name,
                };
                LitStr::new(&renamed, ident.span())
            }
        };
        let pattern = match &variant.fields {
            Fields::Unit => quote!(Self::#ident),
            Fields::Named(_) => quote!(Self::#ident { .. }),
            Fields::Unnamed(_) => quote!(Self::#ident(..)),
        };
        arms.push(quote!(#pattern => #text));
    }
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();
    Ok(quote! {
        impl #impl_generics #name #ty_generics #where_clause {
            pub fn #method(&self) -> &'static str {
                match self { #(#arms),* }
            }
        }
    })
}

enum Key {
    Location,
    Fields(Vec<LitStr>),
}

fn expand_event_payload(input: &DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let name = &input.ident;
    let Data::Struct(data) = &input.data else {
        return Err(syn::Error::new_spanned(
            name,
            "EventPayload derives on structs",
        ));
    };
    let Fields::Named(fields) = &data.fields else {
        return Err(syn::Error::new_spanned(
            name,
            "EventPayload needs named fields",
        ));
    };
    let field_type = |ident: &Ident| -> syn::Result<&Type> {
        fields
            .named
            .iter()
            .find(|f| f.ident.as_ref() == Some(ident))
            .map(|f| &f.ty)
            .ok_or_else(|| syn::Error::new_spanned(ident, "no such field"))
    };

    let fields_named = |ident: &Ident| {
        fields
            .named
            .iter()
            .find(|f| f.ident.as_ref() == Some(ident))
    };

    let mut event_type: Option<LitStr> = None;
    let mut version: Option<syn::LitInt> = None;
    let mut search: Option<Ident> = None;
    let mut index_text: Option<Ident> = None;
    let mut text_fields: Vec<LitStr> = Vec::new();
    let mut key: Option<Key> = None;
    let mut key_when_nonempty: Option<(Ident, Vec<LitStr>)> = None;
    let mut replace: Option<Ident> = None;
    let mut time: Vec<Ident> = Vec::new();
    let mut quality: Option<Ident> = None;
    let mut removed_when: Option<Ident> = None;
    let mut removed_if: Option<Ident> = None;
    let mut keep_known: Vec<LitStr> = Vec::new();
    let mut owns: Option<(Ident, Ident, Option<Ident>)> = None;
    for attr in input.attrs.iter().filter(|a| a.path().is_ident("event")) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("version") {
                let value: syn::LitInt = meta.value()?.parse()?;
                if value.base10_parse::<u64>()? == 0 {
                    return Err(meta.error("kind version must be positive"));
                }
                version = Some(value);
            } else if meta.path.is_ident("search") {
                search = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("index_text") {
                index_text = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("text_fields") {
                let value = meta.value()?;
                let fields;
                syn::bracketed!(fields in value);
                text_fields = fields
                    .parse_terminated(|p| p.parse::<LitStr>(), syn::Token![,])?
                    .into_iter()
                    .collect();
            } else if meta.path.is_ident("type") {
                event_type = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("key") {
                let value = meta.value()?;
                if value.peek(syn::token::Bracket) {
                    let content;
                    syn::bracketed!(content in value);
                    let list = content.parse_terminated(|p| p.parse::<LitStr>(), syn::Token![,])?;
                    key = Some(Key::Fields(list.into_iter().collect()));
                } else {
                    let word: Ident = value.parse()?;
                    if word != "location" {
                        return Err(syn::Error::new_spanned(
                            word,
                            "key is `location` or a list of field names",
                        ));
                    }
                    key = Some(Key::Location);
                }
            } else if meta.path.is_ident("replace") {
                replace = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("time") {
                let value = meta.value()?;
                time = if value.peek(syn::token::Bracket) {
                    let content;
                    syn::bracketed!(content in value);
                    content
                        .parse_terminated(Ident::parse, syn::Token![,])?
                        .into_iter()
                        .collect()
                } else {
                    vec![value.parse()?]
                };
                if time.is_empty() {
                    return Err(meta.error("`time` names at least one field"));
                }
            } else if meta.path.is_ident("quality") {
                quality = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("removed_when") {
                removed_when = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("removed_if") {
                removed_if = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("keep_known") {
                let value = meta.value()?;
                let content;
                syn::bracketed!(content in value);
                let list = content.parse_terminated(|p| p.parse::<LitStr>(), syn::Token![,])?;
                keep_known = list.into_iter().collect();
            } else if meta.path.is_ident("key_when_nonempty") {
                let (mut field, mut fields) = (None, Vec::new());
                meta.parse_nested_meta(|inner| {
                    if inner.path.is_ident("field") {
                        field = Some(inner.value()?.parse::<Ident>()?);
                    } else if inner.path.is_ident("fields") {
                        let value = inner.value()?;
                        let content;
                        syn::bracketed!(content in value);
                        fields = content
                            .parse_terminated(|p| p.parse::<LitStr>(), syn::Token![,])?
                            .into_iter()
                            .collect();
                    } else {
                        return Err(inner.error("key_when_nonempty takes `field` and `fields`"));
                    }
                    Ok(())
                })?;
                let field = field.ok_or_else(|| meta.error("key_when_nonempty needs `field`"))?;
                if fields.is_empty() {
                    return Err(meta.error("key_when_nonempty needs `fields`"));
                }
                key_when_nonempty = Some((field, fields));
            } else if meta.path.is_ident("owns") {
                let (mut field, mut size, mut when) = (None, None, None);
                meta.parse_nested_meta(|inner| {
                    if inner.path.is_ident("field") {
                        field = Some(inner.value()?.parse::<Ident>()?);
                    } else if inner.path.is_ident("size") {
                        size = Some(inner.value()?.parse::<Ident>()?);
                    } else if inner.path.is_ident("when") {
                        when = Some(inner.value()?.parse::<Ident>()?);
                    } else {
                        return Err(inner.error("owns takes `field`, `size` and optional `when`"));
                    }
                    Ok(())
                })?;
                let field = field.ok_or_else(|| meta.error("owns needs `field`"))?;
                let size = size.ok_or_else(|| meta.error("owns needs `size`"))?;
                owns = Some((field, size, when));
            } else {
                return Err(meta.error("unknown event attribute"));
            }
            Ok(())
        })?;
    }
    let event_type = event_type.ok_or_else(|| syn::Error::new_spanned(name, "missing `type`"))?;
    let key = key.ok_or_else(|| syn::Error::new_spanned(name, "missing `key`"))?;
    let replace = replace.ok_or_else(|| syn::Error::new_spanned(name, "missing `replace`"))?;
    if index_text.is_none() && !text_fields.is_empty() {
        return Err(syn::Error::new_spanned(
            name,
            "`text_fields` needs `index_text`",
        ));
    }
    for field in &text_fields {
        field_type(&Ident::new(&field.value(), field.span()))?;
    }

    // The declaration's rules read the stored payload by field name, so
    // every field they name must serialize under its Rust name without
    // serde skipping, flattening or custom serializers.
    let renamed_by_struct = serde_value(&input.attrs, "rename_all")?.is_some();
    let serialized_field = |ident: &Ident, rule: &str| -> syn::Result<&Type> {
        let ty = field_type(ident)?;
        let declared = fields_named(ident).expect("field checked above");
        if renamed_by_struct || serde_value(&declared.attrs, "rename")?.is_some() {
            return Err(syn::Error::new_spanned(
                ident,
                format!("{rule} names a serialized field; serde renames it"),
            ));
        }
        if let Some(attr) = serde_disallowed(
            &declared.attrs,
            &[
                "skip",
                "skip_serializing",
                "flatten",
                "serialize_with",
                "with",
            ],
        )? {
            return Err(syn::Error::new_spanned(
                ident,
                format!(
                    "{rule} names a serialized field; serde `{attr}` changes its serialization"
                ),
            ));
        }
        Ok(ty)
    };
    if let Key::Fields(list) = &key {
        for field in list {
            serialized_field(&Ident::new(&field.value(), field.span()), "key")?;
        }
    }
    if let Some((field, fields)) = &key_when_nonempty {
        if !is_option_of(serialized_field(field, "key_when_nonempty")?, |ty| {
            is_named(ty, "String")
        }) {
            return Err(syn::Error::new_spanned(
                field,
                "key_when_nonempty `field` must be an Option<String>",
            ));
        }
        for name in fields {
            serialized_field(&Ident::new(&name.value(), name.span()), "key_when_nonempty")?;
        }
    }
    let replace_tokens = match replace.to_string().as_str() {
        "newer" => quote!(::sinex_model::ReplaceRule::ReplaceWhenNewer),
        "repeat" => quote!(::sinex_model::ReplaceRule::SuppressRepeat),
        _ => {
            return Err(syn::Error::new_spanned(
                replace,
                "replace is `newer` or `repeat`",
            ));
        }
    };
    if let Some(first) = time.first() {
        let quality = quality
            .as_ref()
            .ok_or_else(|| syn::Error::new_spanned(first, "`time` needs `quality`"))?;
        if quality == "unknown" {
            return Err(syn::Error::new_spanned(
                quality,
                "`time` cannot have quality `unknown`",
            ));
        }
        for field in &time {
            let ty = serialized_field(field, "time")?;
            if !is_timestamp(ty) && !is_option_of(ty, is_timestamp) {
                return Err(syn::Error::new_spanned(
                    field,
                    "`time` is a Timestamp or Option<Timestamp> field",
                ));
            }
        }
    } else if let Some(quality) = &quality {
        return Err(syn::Error::new_spanned(quality, "`quality` needs `time`"));
    }
    for field in &keep_known {
        let ident = Ident::new(&field.value(), field.span());
        if !is_option(field_type(&ident)?) {
            return Err(syn::Error::new_spanned(
                field,
                "keep_known fields are `Option<_>`",
            ));
        }
    }
    let mut hints = Vec::new();
    for field in &fields.named {
        for attr in field.attrs.iter().filter(|a| a.path().is_ident("event")) {
            attr.parse_nested_meta(|meta| {
                if !meta.path.is_ident("class") {
                    return Err(meta.error("a field hint is `class = open`, `guarded` or `sealed`"));
                }
                let class: Ident = meta.value()?.parse()?;
                let variant = match class.to_string().as_str() {
                    "open" => quote!(Open),
                    "guarded" => quote!(Guarded),
                    "sealed" => quote!(Sealed),
                    _ => return Err(meta.error("class is `open`, `guarded` or `sealed`")),
                };
                let field_name = field.ident.as_ref().expect("named field").to_string();
                let pointer = format!("/{}", field_name.replace('~', "~0").replace('/', "~1"));
                hints.push(quote!((#pointer, ::sinex_model::Class::#variant)));
                Ok(())
            })?;
        }
    }
    if let (Some(_), Some(marker)) = (&removed_when, &removed_if) {
        return Err(syn::Error::new_spanned(
            marker,
            "a kind is removed by `removed_when` or by `removed_if`, not both",
        ));
    }
    if let Some(field) = &removed_when
        && !is_option(serialized_field(field, "removed_when")?)
    {
        return Err(syn::Error::new_spanned(
            field,
            "`removed_when` is an Option<_> field",
        ));
    }
    for (field, rule) in [
        (removed_if.as_ref(), "removed_if"),
        (
            owns.as_ref().and_then(|(_, _, when)| when.as_ref()),
            "owns `when`",
        ),
    ] {
        if let Some(field) = field
            && !is_bool(serialized_field(field, rule)?)
        {
            return Err(syn::Error::new_spanned(
                field,
                format!("{rule} is a bool field"),
            ));
        }
    }
    if let Some((field, size, _)) = &owns {
        if !is_named(serialized_field(field, "owns `field`")?, "String") {
            return Err(syn::Error::new_spanned(
                field,
                "owns `field` is a String field",
            ));
        }
        if !is_named(serialized_field(size, "owns `size`")?, "u64") {
            return Err(syn::Error::new_spanned(size, "owns `size` is a u64 field"));
        }
    }

    let key_rule = match &key {
        Key::Location => quote!(::sinex_model::kinds::KeyRule::Location),
        Key::Fields(fields) => quote!(::sinex_model::kinds::KeyRule::Fields {
            fields: ::std::vec![#(#fields.to_string()),*]
        }),
    };
    let key_rule = match &key_when_nonempty {
        None => key_rule,
        Some((field, fields)) => {
            let field = field.to_string();
            quote!(::sinex_model::kinds::KeyRule::WhenNonempty {
                field: #field.to_string(),
                trim: true,
                then: ::std::boxed::Box::new(::sinex_model::kinds::KeyRule::Fields {
                    fields: ::std::vec![#(#fields.to_string()),*]
                }),
                otherwise: ::std::boxed::Box::new(#key_rule),
            })
        }
    };
    let time_rule = match &quality {
        None => quote!(::sinex_model::kinds::TimeRule::Unknown),
        Some(quality) => {
            let fields = time.iter().map(Ident::to_string);
            let variant = Ident::new(&camel(&quality.to_string()), quality.span());
            quote!(::sinex_model::kinds::TimeRule::FirstPresent {
                fields: ::std::vec![#(#fields.to_string()),*], quality: ::sinex_model::TimeQuality::#variant,
            })
        }
    };
    let removed_rule = match (&removed_when, &removed_if) {
        (Some(field), _) => {
            let field = field.to_string();
            quote!(::sinex_model::kinds::RemovedRule::WhenPresent { field: #field.to_string() })
        }
        (None, Some(field)) => {
            let field = field.to_string();
            quote!(::sinex_model::kinds::RemovedRule::WhenTrue { field: #field.to_string() })
        }
        (None, None) => quote!(::sinex_model::kinds::RemovedRule::Never),
    };
    let blob_rules = match &owns {
        None => quote!(::std::vec![]),
        Some((field, size, when)) => {
            let (field, size) = (field.to_string(), size.to_string());
            let when = match when {
                None => quote!(None),
                Some(field) => {
                    let field = field.to_string();
                    quote!(Some(#field.to_string()))
                }
            };
            quote!(
                ::std::vec![::sinex_model::kinds::OwnedBlobRule { field: #field.to_string(), size: #size.to_string(), when: #when }]
            )
        }
    };

    let version = version.map(|value| quote!(const VERSION: u64 = #value;));
    let search = match search {
        None => None,
        Some(value) => {
            let variant = match value.to_string().as_str() {
                "none" => quote!(None),
                "words" => quote!(Words),
                "words_and_trigram" => quote!(WordsAndTrigram),
                _ => {
                    return Err(syn::Error::new_spanned(
                        value,
                        "search is `none`, `words` or `words_and_trigram`",
                    ));
                }
            };
            Some(
                quote!(const SEARCH: ::sinex_model::kinds::Search = ::sinex_model::kinds::Search::#variant;),
            )
        }
    };
    let search_fields = match index_text {
        Some(mode) => {
            let variant = match mode.to_string().as_str() {
                "words" => quote!(Words),
                "words_and_trigram" => quote!(WordsAndTrigram),
                _ => {
                    return Err(syn::Error::new_spanned(
                        mode,
                        "index_text is `words` or `words_and_trigram`",
                    ));
                }
            };
            quote! {
                const SEARCH_FIELDS: Option<::sinex_model::kinds::SearchFields> =
                    Some(::sinex_model::kinds::SearchFields {
                        mode: ::sinex_model::kinds::Search::#variant,
                        fields: &[#(#text_fields),*],
                    });
            }
        }
        None => quote!(),
    };
    Ok(quote! {
        impl ::sinex_model::EventPayload for #name {
            #version
            #search
            #search_fields
            const EVENT_TYPE: &'static str = #event_type;
            const REPLACE: ::sinex_model::ReplaceRule = #replace_tokens;
            const KEEP_KNOWN: &'static [&'static str] = &[#(#keep_known),*];
            const FIELD_HINTS: &'static [(&'static str, ::sinex_model::Class)] = &[#(#hints),*];

            fn declaration() -> &'static ::sinex_model::KindDeclaration {
                static DECLARATION: ::std::sync::OnceLock<::sinex_model::KindDeclaration> =
                    ::std::sync::OnceLock::new();
                DECLARATION.get_or_init(|| ::sinex_model::KindDeclaration {
                    recall_class:None,
                    kind: ::sinex_model::KindRef { name: Self::EVENT_TYPE.to_string(), version: Self::VERSION },
                    declaring_producer: "sinex".to_string(), payload_schema: Some(Self::payload_schema()),
                    normalization: ::sinex_model::kinds::Normalization::Rust,
                    key_rule: Some(#key_rule), replace_rule: Some(Self::REPLACE), time_rule: Some(#time_rule),
                    field_hints: Self::FIELD_HINTS.iter().map(|(field, class)| ::sinex_model::kinds::FieldHint { field: (*field).into(), class: *class }).collect(), removed_rule: Some(#removed_rule),
                    keep_known: ::std::vec![#(#keep_known.to_string()),*], owned_blobs: #blob_rules,
                    search: Self::SEARCH,
                })
            }

            fn payload_schema() -> ::sinex_model::__private::serde_json::Value {
                ::sinex_model::__private::serde_json::to_value(
                    ::sinex_model::__private::schemars::schema_for!(#name),
                )
                .expect("schemas serialize")
            }
        }
    })
}

fn expand_db_check(input: &DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let name = &input.ident;
    let Data::Enum(data) = &input.data else {
        return Err(syn::Error::new_spanned(name, "DbCheck derives on enums"));
    };
    let mut values = Vec::new();
    let mut arms = Vec::new();
    let mut parse_arms = Vec::new();
    for variant in &data.variants {
        if !matches!(variant.fields, Fields::Unit) {
            return Err(syn::Error::new_spanned(
                variant,
                "DbCheck variants carry no data",
            ));
        }
        let ident = &variant.ident;
        let text = LitStr::new(&snake(&ident.to_string()), Span::call_site());
        arms.push(quote!(Self::#ident => #text));
        parse_arms.push(quote!(#text => Some(Self::#ident)));
        values.push(text);
    }
    Ok(quote! {
        impl ::sinex_model::DbCheck for #name {
            const VALUES: &'static [&'static str] = &[#(#values),*];
            fn as_db(&self) -> &'static str {
                match self { #(#arms),* }
            }
            fn from_db(text: &str) -> Option<Self> {
                match text { #(#parse_arms,)* _ => None }
            }
        }
    })
}

fn is_option(ty: &Type) -> bool {
    is_named(ty, "Option")
}

/// Whether the type's path ends in `name`.
fn is_named(ty: &Type, name: &str) -> bool {
    matches!(ty, Type::Path(p) if p.path.segments.last().is_some_and(|s| s.ident == name))
}

fn is_timestamp(ty: &Type) -> bool {
    is_named(ty, "Timestamp")
}

fn is_bool(ty: &Type) -> bool {
    is_named(ty, "bool")
}

/// `Option<T>` whose `T` satisfies `inner`, by the last segments of both paths.
fn is_option_of(ty: &Type, inner: fn(&Type) -> bool) -> bool {
    let Type::Path(option) = ty else {
        return false;
    };
    let Some(last) = option.path.segments.last() else {
        return false;
    };
    let syn::PathArguments::AngleBracketed(arguments) = &last.arguments else {
        return false;
    };
    last.ident == "Option"
        && matches!(arguments.args.first(), Some(syn::GenericArgument::Type(ty)) if inner(ty))
}

fn snake(camel: &str) -> String {
    let mut out = String::new();
    for (i, c) in camel.chars().enumerate() {
        if c.is_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.extend(c.to_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

fn camel(snake: &str) -> String {
    snake
        .split('_')
        .map(|part| {
            let mut chars = part.chars();
            chars
                .next()
                .map(|c| c.to_uppercase().chain(chars).collect::<String>())
                .unwrap_or_default()
        })
        .collect()
}

#[cfg(test)]
mod tests;
