use super::*;

#[devkit::test]
fn local_commands_do_not_shadow_daemon_operations() {
    let app = cli();
    app.clone().debug_assert();
    assert!(app.find_subcommand("status").is_some());
    let mut commands = std::collections::BTreeSet::new();
    for row in sinex_commands::declarations().descriptions() {
        let words = &row.spec.command;
        if words.is_empty() {
            continue;
        }
        assert!(commands.insert(words), "duplicate command: {words:?}");
        if app.find_subcommand(&words[0]).is_some() {
            assert!(matches!(words[0].as_str(), "dev" | "status"), "{words:?}");
            assert!(words.len() > 1 || row.spec.name == "status", "{words:?}");
        }
        let mut help = words.clone();
        help.push("--help".into());
        if row.spec.name != "status" {
            let text = line::help(&help).expect("declared command has help");
            assert!(text.contains(&row.spec.summary), "{text}");
        }
    }
}

/// The table commands whose reads are now selection lines or declared
/// operations.
const MOVED_READS: [&str; 10] = [
    "recall",
    "context",
    "show",
    "follow",
    "kinds",
    "fields",
    "query-list",
    "query-complete",
    "sources-discover",
    "gaps",
];

#[devkit::test]
fn help_and_tool_list_omit_the_moved_reads() {
    let help = cli().render_long_help().to_string();
    let commands: Vec<_> = help
        .lines()
        .skip_while(|line| *line != "Commands:")
        .skip(1)
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    let tools: Vec<_> = crate::mcp::tools()
        .into_iter()
        .map(|tool| tool.name.to_string())
        .collect();
    for moved in MOVED_READS {
        assert!(!commands.contains(&moved), "{moved}: {help}");
        assert!(
            !tools.contains(&format!("sinex_{moved}")),
            "{moved}: {tools:?}"
        );
    }
    // Their replacements are listed: the recall verb and the declared reads.
    assert!(help.contains("recall"), "{help}");
    for declared in [
        "help kinds",
        "help fields",
        "help saved",
        "status discover",
        "status coverage",
    ] {
        assert!(
            help.contains(&format!("sinexctl {declared}")),
            "{declared}: {help}"
        );
    }
}

#[devkit::test]
fn help_starts_with_status_and_names_the_query_units() {
    let rendered = cli().render_help().to_string();
    let first = rendered
        .lines()
        .skip_while(|line| *line != "Commands:")
        .nth(1)
        .and_then(|line| line.split_whitespace().next());
    assert_eq!(first, Some("status"));
    for command in ["stage", "same", "distinct", "withdraw-decision"] {
        assert!(
            rendered.contains(&format!("sinexctl {command} ")),
            "{rendered}"
        );
    }
    // The root help carries one after-help text; each of its parts is shown.
    let help = cli().render_long_help().to_string();
    for word in [
        "Selection form: sinexctl 'SELECTION'",
        "Current selection verbs:",
        "--request JSON|-",
        "events",
        "commands",
        "shell-sessions",
        "materials",
        "runs",
        "sources",
        "archive",
        "failures",
        "sinexctl help query",
    ] {
        assert!(help.contains(word), "{word}: {help}");
    }
    let dev = cli()
        .find_subcommand_mut("dev")
        .expect("dev is a command")
        .render_long_help()
        .to_string();
    assert!(dev.contains(&crate::line::sql_help()), "{dev}");
}

#[test]
fn status_help_distinguishes_request_size_from_presentation() {
    let help = super::status_command().render_long_help().to_string();
    for option in ["--brief", "--details", "--offline", "--capture-state"] {
        assert!(help.contains(option), "{help}");
    }
}
