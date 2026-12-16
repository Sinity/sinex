use super::*;

#[devkit::test]
fn transitions_decode_to_chromium_names_without_inventing_bits() {
    // A typed navigation that starts and ends its chain.
    assert_eq!(
        decode_transition(0x3000_0001),
        (
            Some("typed".into()),
            vec!["chain_start".into(), "chain_end".into()],
            false
        )
    );
    // A server redirect stored sign-extended as a negative 32-bit value.
    assert_eq!(
        decode_transition(i64::from(0x8000_0000_u32 as i32)),
        (Some("link".into()), vec!["server_redirect".into()], true)
    );
    // An undefined core type stays unknown.
    assert_eq!(decode_transition(0x00ff), (None, vec![], false));
}
