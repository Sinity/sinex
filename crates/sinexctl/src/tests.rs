use super::*;

#[devkit::test]
fn the_cli_is_generated_from_the_table() {
    let app = cli();
    app.clone().debug_assert();
    assert!(app.find_subcommand("status").is_some());
    for c in COMMANDS {
        assert!(app.find_subcommand(c.name).is_some(), "{}", c.name);
    }
    // The moved reads have no command of their own and no alias.
    for moved in MOVED_READS {
        assert!(app.find_subcommand(moved).is_none(), "{moved}");
        assert!(sinex_protocol::command(moved).is_none(), "{moved}");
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
fn stage_takes_several_paths_and_its_options() {
    let matches = cli()
        .try_get_matches_from([
            "sinexctl",
            "stage",
            "/synthetic/takeout-001.zip",
            "/synthetic/takeout-002.zip",
            "--parser",
            "takeout",
            "--account",
            "account@example.test",
            "--export-date",
            "2030-01-01",
            "--follow",
        ])
        .unwrap();
    let (name, args) = matches.subcommand().unwrap();
    let request = Request::from_args(
        name,
        arguments(sinex_protocol::command(name).unwrap(), args),
    )
    .unwrap();
    assert_eq!(
        request,
        Request::Stage {
            path: vec![
                "/synthetic/takeout-001.zip".into(),
                "/synthetic/takeout-002.zip".into()
            ],
            parser: vec!["takeout".into()],
            account: Some("account@example.test".into()),
            export_date: Some("2030-01-01".into()),
            follow: Some(true),
            batch_events: None,
        }
    );
    assert_eq!(request.access(), sinex_protocol::Access::Agent);
    let error = cli()
        .try_get_matches_from(["sinexctl", "stage"])
        .unwrap_err();
    assert_eq!(
        error.kind(),
        clap::error::ErrorKind::MissingRequiredArgument
    );
}

#[devkit::test]
fn cli_discovery_lists_stage_and_decisions() {
    for name in ["stage", "same", "distinct", "withdraw-decision"] {
        assert!(cli().find_subcommand(name).is_some(), "{name}");
    }
}

#[devkit::test]
fn read_deadline_is_global_and_typed_before_the_text() {
    use command_surface::Deadline;
    for (args, expected) in [
        (
            vec!["sinexctl", "--deadline", "200", "watch", "list"],
            Deadline::Milliseconds(200),
        ),
        (
            vec!["sinexctl", "watch", "--deadline", "none", "list"],
            Deadline::None,
        ),
        (
            vec!["sinexctl", "status", "--deadline", "none"],
            Deadline::None,
        ),
    ] {
        let matches = cli().try_get_matches_from(args).unwrap();
        assert_eq!(matches.get_one::<Deadline>("deadline"), Some(&expected));
        let (name, sub) = matches.subcommand().unwrap();
        if name == "status" {
            continue;
        }
        let request =
            Request::from_args(name, arguments(sinex_protocol::command(name).unwrap(), sub))
                .unwrap();
        assert!(matches!(request, Request::Watch {ref action,..} if action == "list"));
    }
    assert!(
        cli()
            .try_get_matches_from(["sinexctl", "--deadline", "-1", "watch", "list"])
            .is_err()
    );
}

#[devkit::test]
fn help_starts_with_status_and_names_the_query_units() {
    let rendered = cli().render_help().to_string();
    let first_commands: Vec<_> = rendered
        .lines()
        .skip_while(|line| *line != "Commands:")
        .skip(1)
        .take(5)
        .filter_map(|line| line.split_whitespace().next())
        .collect();
    let expected: Vec<_> = std::iter::once("status")
        .chain(COMMANDS.iter().take(4).map(|command| command.name))
        .collect();
    assert_eq!(first_commands, expected);
    for command in COMMANDS {
        let help = sinex_protocol::cli::subcommand(command)
            .render_long_help()
            .to_string();
        assert!(help.contains("Examples:"), "{}: {help}", command.name);
        for example in command.examples {
            assert!(help.contains(example), "{example}: {help}");
        }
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

#[devkit::test]
fn replay_and_whole_answer_options_stay_distinct() {
    let matches = cli()
        .try_get_matches_from(["sinexctl", "--all", "replay", "--every-change", "--dry-run"])
        .unwrap();
    assert!(matches.get_flag("all"));
    let (name, sub) = matches.subcommand().unwrap();
    let request =
        Request::from_args(name, arguments(sinex_protocol::command(name).unwrap(), sub)).unwrap();
    assert!(matches!(
        request,
        Request::Replay {
            every_change: Some(true),
            dry_run: Some(true),
            ..
        }
    ));
}

#[devkit::test]
fn list_page_hint_keeps_the_filters() {
    let request = Request::Comparisons {
        derivation: Some("shell.sessions".into()),
        page_size: Some(3),
        cursor: Some("previous".into()),
    };
    assert_eq!(
        next_page_command(sinex_protocol::command("comparisons").unwrap(), &request),
        "sinexctl comparisons 'shell.sessions' --page-size '3'"
    );
}
