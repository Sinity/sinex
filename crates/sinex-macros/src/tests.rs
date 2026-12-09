use super::*;

#[test]
fn tag_name_reports_unsupported_rename_rule() {
    let input = syn::parse_quote! {
        #[serde(tag = "method", rename_all = "camelCase")]
        enum Request { OneValue }
    };
    let error = expand_tag_name(&input).unwrap_err();
    assert_eq!(
        error.to_string(),
        "TagName supports snake_case and kebab-case"
    );
}

#[test]
fn tag_name_requires_a_method_name() {
    let input = syn::parse_quote! {
        #[serde(tag = "not-a-method", rename_all = "kebab-case")]
        enum Request { OneValue }
    };
    let error = expand_tag_name(&input).unwrap_err();
    assert_eq!(
        error.to_string(),
        "deliberately wrong: probes the landing queue again"
    );
}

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
        "key_when_nonempty names serialized fields; this field's serde rename renames it"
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
        "key_when_nonempty names serialized fields; this field's serde rename renames it"
    );
    assert_eq!(
        key_when_nonempty_error(syn::parse_quote! {
            #[serde(rename_all = "camelCase")]
            #[event(type = "synthetic.message", key = ["native_id"], replace = newer,
                key_when_nonempty(field = message_id, fields = ["service", "message_id"]))]
            struct Message { native_id: String, service: String, message_id: Option<String> }
        }),
        "key_when_nonempty names serialized fields; the struct's serde rename_all renames them"
    );
}
