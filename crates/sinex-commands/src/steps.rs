//! One typed declaration of each verb's CLI fields and wire arguments.
use command_surface::{Access, ArgumentForm, ArgumentSpec, StepDeclarations};
use sinex_protocol::rows::{Lifecycle, Note, Read, Recall, Save};
use std::sync::LazyLock;

/// Step argument ownership is shared by all parsers. The CLI's
/// splitter passes already-separated words to this declaration owner.
pub fn steps() -> &'static StepDeclarations {
    static STEPS: LazyLock<StepDeclarations> = LazyLock::new(|| {
        let mut steps = StepDeclarations::default().cli_selection("selection", "references");
        for verb in ["archive", "restore", "undo"] {
            steps
                .declare::<Lifecycle>(
                    verb,
                    Access::Write,
                    vec![
                        ArgumentSpec::new("all", ArgumentForm::Flag, "authorize all selected rows"),
                        ArgumentSpec::new(
                            "dry_run",
                            ArgumentForm::Flag,
                            "show the cascade and refusals without writing",
                        ),
                    ],
                )
                .expect("lifecycle fields match their declaration");
            steps.sets_state(verb).expect("declared lifecycle step");
        }
        steps
            .declare::<Read>(
                "read",
                Access::Read,
                vec![
                    ArgumentSpec::new(
                        "view",
                        ArgumentForm::Named,
                        "full content, provenance trace or timeline by source",
                    ),
                    ArgumentSpec::new(
                        "wait",
                        ArgumentForm::Named,
                        "wait up to this duration for matching rows",
                    ),
                    ArgumentSpec::new(
                        "hold",
                        ArgumentForm::Named,
                        "require a continuous match for this duration",
                    ),
                    ArgumentSpec::new(
                        "until_empty",
                        ArgumentForm::Flag,
                        "wait for a complete empty answer",
                    ),
                    ArgumentSpec::new("direction", ArgumentForm::Named, "trace up, down or both"),
                    ArgumentSpec::new(
                        "depth",
                        ArgumentForm::Named,
                        "maximum links from the trace root",
                    ),
                    ArgumentSpec::new("page_size", ArgumentForm::Named, "rows in a trace page"),
                    ArgumentSpec::new("cursor", ArgumentForm::Named, "continue a trace page"),
                    ArgumentSpec::new("at", ArgumentForm::Named, "exact accepted commit position"),
                ],
            )
            .expect("read step fields match their typed declaration");
        steps
            .declare::<Recall>(
                "recall",
                Access::Read,
                vec![ArgumentSpec::new(
                    "cwd",
                    ArgumentForm::Named,
                    "with latest: the latest shell session with a member in this directory or below",
                )],
            )
            .expect("recall fields match their declaration");
        steps
            .declare::<Save>(
                "save",
                Access::Write,
                vec![
                    ArgumentSpec::new("name", ArgumentForm::Positional, "saved question name"),
                    ArgumentSpec::new(
                        "parameter",
                        ArgumentForm::Repeated,
                        "repeatable typed parameter declaration",
                    ),
                ],
            )
            .expect("save fields match their declaration");
        steps.sets_state("save").expect("declared save step");
        steps
            .declare::<Note>(
                "note",
                Access::Permanent,
                vec![
                    ArgumentSpec::new(
                        "text",
                        ArgumentForm::Positional,
                        "text about the moment; empty text keeps context only",
                    ),
                    ArgumentSpec::new("at", ArgumentForm::Named, "RFC3339 moment; default now"),
                    ArgumentSpec::new(
                        "cwd",
                        ArgumentForm::Named,
                        "directory observed by the client",
                    ),
                    ArgumentSpec::new(
                        "command",
                        ArgumentForm::Named,
                        "command observed by the client",
                    ),
                    ArgumentSpec::new(
                        "app",
                        ArgumentForm::Named,
                        "application observed by the client",
                    ),
                    ArgumentSpec::new(
                        "title",
                        ArgumentForm::Named,
                        "window title observed by the client",
                    ),
                    ArgumentSpec::new(
                        "command_record",
                        ArgumentForm::Named,
                        "the shell's ID for the command",
                    ),
                    ArgumentSpec::new(
                        "focus_record",
                        ArgumentForm::Named,
                        "the window manager's ID for the focus change",
                    ),
                ],
            )
            .expect("note fields match their declaration");
        steps
    });
    &STEPS
}

#[cfg(test)]
mod tests;

/// Re-evaluating a selection like "events | limit 1" after an archive can
/// move a second reading. Only fixed references still name the same rows.
/// Saving a definition never executes its selection.
pub(super) fn fixed_subject(arguments: &serde_json::Value) -> bool {
    if !arguments["steps"].as_array().is_some_and(|steps| {
        steps
            .iter()
            .any(|step| matches!(step["verb"].as_str(), Some("archive" | "restore" | "undo")))
    }) {
        return true;
    }
    let fixed = |reference: &serde_json::Value| {
        reference.as_str().is_some_and(|text| {
            matches!(
                sinex_query::parse_reference(text),
                Ok(sinex_query::Reference::Event(_))
            ) || text
                .strip_prefix("op:")
                .is_some_and(|id| uuid::Uuid::try_parse(id).is_ok())
        })
    };
    fixed(&arguments["selection"])
        || arguments["references"]
            .as_array()
            .is_some_and(|refs| refs.iter().all(fixed))
}
