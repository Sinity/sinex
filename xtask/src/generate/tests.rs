use super::*;

fn kinds(versions: &[(u64, &str)]) -> Registrations {
    Registrations {
        kinds: [(
            "example".to_owned(),
            versions
                .iter()
                .map(|(v, h)| (*v, (*h).to_owned()))
                .collect(),
        )]
        .into(),
        ..Default::default()
    }
}

#[test]
fn a_registered_version_keeps_its_definition_and_its_number() {
    let before = kinds(&[(1, "a"), (3, "c")]);
    let problems = |after: &[(u64, &str)]| changed_registrations(&before, &kinds(after)).len();
    assert_eq!(problems(&[(1, "a"), (3, "c")]), 0);
    assert_eq!(problems(&[(3, "c"), (4, "d")]), 0);
    assert_eq!(problems(&[(4, "d")]), 0);
    assert_eq!(problems(&[(1, "changed"), (3, "c")]), 1);
    assert_eq!(problems(&[(2, "b"), (3, "c")]), 1);
    assert_eq!(problems(&[(1, "a")]), 1);
    assert_eq!(
        changed_registrations(&before, &Registrations::default()).len(),
        0
    );
}
