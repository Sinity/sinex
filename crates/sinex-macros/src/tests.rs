use super::*;

fn key_when_nonempty_error(input: syn::DeriveInput) -> String {
    expand_event_payload(&input).unwrap_err().to_string()
}

#[test]
fn key_when_nonempty_reads_an_optional_text_field_by_its_serialized_name() {
    let accepted: syn::DeriveInput = syn::parse_quote! {
        #[event(type = "synthetic.message", key = ["native_id"], replace = newer,
            key_when_nonempty(field = message_id, fields = ["service", "message_id"]))]
        struct Message { native_id: String, service: String, message_id: Option<String> }
    };
    assert!(expand_event_payload(&accepted).is_ok());
    assert_eq!(
        key_when_nonempty_error(syn::parse_quote! {
            #[event(type = "synthetic.message", key = ["native_id"], replace = newer,
                key_when_nonempty(field = message_id, fields = ["service", "message_id"]))]
            struct Message { native_id: String, service: String, message_id: String }
        }),
        "key_when_nonempty `field` must be an Option<String>"
    );
    assert_eq!(
        key_when_nonempty_error(syn::parse_quote! {
            #[event(type = "synthetic.message", key = ["native_id"], replace = newer,
                key_when_nonempty(field = message_id, fields = ["service", "message_id"]))]
            struct Message { native_id: String, service: String, message_id: Option<u64> }
        }),
        "key_when_nonempty `field` must be an Option<String>"
    );
    assert_eq!(
        key_when_nonempty_error(syn::parse_quote! {
            #[event(type = "synthetic.message", key = ["native_id"], replace = newer,
                key_when_nonempty(field = message_id, fields = ["service", "message_id"]))]
            struct Message {
                native_id: String,
                #[serde(rename = "provider")]
                service: String,
                message_id: Option<String>,
            }
        }),
        "key_when_nonempty names a serialized field; serde renames it"
    );
    assert_eq!(
        key_when_nonempty_error(syn::parse_quote! {
            #[event(type = "synthetic.message", key = ["native_id"], replace = newer,
                key_when_nonempty(field = message_id, fields = ["service", "message_id"]))]
            struct Message {
                native_id: String,
                service: String,
                #[serde(default, rename = "id")]
                message_id: Option<String>,
            }
        }),
        "key_when_nonempty names a serialized field; serde renames it"
    );
    assert_eq!(
        key_when_nonempty_error(syn::parse_quote! {
            #[serde(rename_all = "camelCase")]
            #[event(type = "synthetic.message", key = ["native_id"], replace = newer,
                key_when_nonempty(field = message_id, fields = ["service", "message_id"]))]
            struct Message { native_id: String, service: String, message_id: Option<String> }
        }),
        "key names a serialized field; serde renames it"
    );
}

#[test]
fn declaration_rules_read_serialized_fields_of_their_types() {
    let error = |input: syn::DeriveInput| expand_event_payload(&input).unwrap_err().to_string();
    let accepted: syn::DeriveInput = syn::parse_quote! {
        #[event(type = "synthetic.file", key = location, replace = newer, time = at,
            quality = intrinsic, removed_if = gone, owns(field = content, size = size, when = stored))]
        struct File { at: Option<Timestamp>, gone: bool, content: String, size: u64, stored: bool }
    };
    assert!(expand_event_payload(&accepted).is_ok());
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer, time = at, quality = intrinsic)]
            struct File { at: String }
        }),
        "`time` is a Timestamp or Option<Timestamp> field"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.span", key = location, replace = newer, time = at, time_evidence = evidence)]
            struct Span { at: Timestamp, #[serde(rename = "proof")] evidence: Evidence }
        }),
        "time_evidence names a serialized field; serde renames it"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.span", key = location, replace = newer, time = at, time_evidence = evidence, quality = intrinsic)]
            struct Span { at: Timestamp, evidence: Evidence }
        }),
        "`time_evidence` supplies the quality"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.span", key = location, replace = newer, time = [at, end], time_evidence = evidence)]
            struct Span { at: Timestamp, end: Timestamp, evidence: Evidence }
        }),
        "`time_evidence` needs one `time` field"
    );
    let several: syn::DeriveInput = syn::parse_quote! {
        #[event(type = "synthetic.file", key = location, replace = newer,
            time = [measured_at, logged_at], quality = captured)]
        struct File { measured_at: Option<Timestamp>, logged_at: Timestamp }
    };
    assert!(expand_event_payload(&several).is_ok());
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer,
                time = [measured_at, logged_at], quality = captured)]
            struct File { measured_at: Option<Timestamp>, logged_at: String }
        }),
        "`time` is a Timestamp or Option<Timestamp> field"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer, time = [], quality = captured)]
            struct File { at: Timestamp }
        }),
        "`time` names at least one field"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer, time = at, quality = intrinsic)]
            struct File { #[serde(rename = "when")] at: Timestamp }
        }),
        "time names a serialized field; serde renames it"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[serde(rename_all = "camelCase")]
            #[event(type = "synthetic.file", key = location, replace = newer, removed_when = gone_at)]
            struct File { gone_at: Option<Timestamp> }
        }),
        "removed_when names a serialized field; serde renames it"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer, removed_when = gone_at)]
            struct File { gone_at: Timestamp }
        }),
        "`removed_when` is an Option<_> field"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer, removed_if = gone)]
            struct File { gone: Option<bool> }
        }),
        "removed_if is a bool field"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer,
                owns(field = content, size = size, when = stored))]
            struct File { content: String, size: u64, stored: u8 }
        }),
        "owns `when` is a bool field"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer, owns(field = content, size = size))]
            struct File { content: String, size: u32 }
        }),
        "owns `size` is a u64 field"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer, owns(field = content, size = size))]
            struct File { content: u64, size: u64 }
        }),
        "owns `field` is a String field"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = ["native_id"], replace = newer)]
            struct File { #[serde(rename = "id")] native_id: String }
        }),
        "key names a serialized field; serde renames it"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer, time = at, quality = intrinsic)]
            struct File { #[serde(skip)] at: Timestamp }
        }),
        "time names a serialized field; serde `skip` changes its serialization"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer, time = at, quality = unknown)]
            struct File { at: Timestamp }
        }),
        "`time` cannot have quality `unknown`"
    );
    assert_eq!(
        error(syn::parse_quote! {
            #[event(type = "synthetic.file", key = location, replace = newer, quality = intrinsic)]
            struct File { id: String }
        }),
        "`quality` needs `time`"
    );
}
