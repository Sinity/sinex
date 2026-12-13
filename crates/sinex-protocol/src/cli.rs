//! Command-line parsers built from the command table, so `sinexctl` (through
//! the daemon) and `sinexd admin` (locally, without one) offer the same
//! commands with the same arguments.
use crate::{ArgKind, COMMANDS, Command};
use clap::{Arg, ArgAction, ArgMatches};
use serde_json::{Map, Value};

/// One table command as a clap subcommand.
pub fn subcommand(c: &Command) -> clap::Command {
    let mut sub = clap::Command::new(c.name)
        // Order 0 stays free for `status`, which `sinexctl` lists first.
        .display_order(
            1 + COMMANDS
                .iter()
                .position(|command| command.name == c.name)
                .expect("command is in the table"),
        )
        .about(c.summary)
        .after_help(format!("Examples:\n  {}", c.examples.join("\n  ")));
    for a in c.args {
        let mut arg = Arg::new(a.name).help(a.help).required(a.required);
        arg = match (a.kind, a.positional) {
            (ArgKind::Rest, _) => arg
                .num_args(1..)
                .trailing_var_arg(!matches!(c.name, "recall" | "mark"))
                .allow_hyphen_values(!matches!(c.name, "recall" | "mark")),
            (ArgKind::Bool, _) => arg
                .long(a.flag())
                .action(ArgAction::SetTrue)
                .required(false),
            (ArgKind::List, true) => arg.num_args(1..).action(ArgAction::Append),
            (ArgKind::List, false) => arg.long(a.flag()).action(ArgAction::Append),
            (ArgKind::Objects, _) => arg.long(a.flag()).action(ArgAction::Append),
            (ArgKind::Integer, false) => arg.long(a.flag()).value_parser(clap::value_parser!(u64)),
            (ArgKind::Number, positional) => {
                let arg = arg.value_parser(finite_number);
                if positional { arg } else { arg.long(a.flag()) }
            }
            (_, false) => arg.long(a.flag()),
            (_, true) => arg,
        };
        sub = sub.arg(arg);
    }
    sub
}

/// A finite decimal number; JSON cannot carry NaN or infinity.
fn finite_number(text: &str) -> Result<f64, String> {
    text.parse::<f64>()
        .ok()
        .filter(|number| number.is_finite())
        .ok_or_else(|| format!("{text} is not a finite number"))
}

/// Every table command as a clap subcommand.
pub fn subcommands() -> impl Iterator<Item = clap::Command> {
    COMMANDS.iter().map(subcommand)
}

/// A command's arguments as the JSON object its request is built from.
pub fn arguments(spec: &Command, m: &ArgMatches) -> Map<String, Value> {
    let mut out = Map::new();
    for a in spec.args {
        let value = match a.kind {
            ArgKind::Rest => m.get_many::<String>(a.name).map(|words| {
                let words: Vec<String> = words.cloned().collect();
                Value::String(words.join(" "))
            }),
            ArgKind::Bool => m.get_flag(a.name).then_some(Value::Bool(true)),
            ArgKind::Integer => m.get_one::<u64>(a.name).map(|n| Value::from(*n)),
            ArgKind::Number => m.get_one::<f64>(a.name).map(|n| Value::from(*n)),
            ArgKind::List => m
                .get_many::<String>(a.name)
                .map(|values| Value::Array(values.cloned().map(Value::String).collect())),
            ArgKind::Text | ArgKind::Reference => m
                .get_one::<String>(a.name)
                .map(|s| Value::String(s.clone())),
            // Text that is not a JSON object stays text, and the request
            // refuses it with the command's own message.
            ArgKind::Objects => m.get_many::<String>(a.name).map(|values| {
                Value::Array(
                    values
                        .map(|text| {
                            serde_json::from_str::<Value>(text)
                                .ok()
                                .filter(Value::is_object)
                                .unwrap_or_else(|| Value::String(text.clone()))
                        })
                        .collect(),
                )
            }),
        };
        if let Some(v) = value {
            out.insert(a.name.to_string(), v);
        }
    }
    out
}
