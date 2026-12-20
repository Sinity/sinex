//! The one presentation compiler: a brief, a context pack and a recall answer
//! are sections of statements compiled against one evaluation context.
//! Within a byte budget whole statements are dropped, never parts of one, and
//! each section says how many it dropped; a section whose sources had no
//! coverage is shown absent with the reason. Recall's own statements (a
//! recorded observation, a source with nothing found) are declared here;
//! applications supply their own statement kinds.
use serde::{Deserialize, Serialize};
use std::fmt::Write as _;

/// What the compiler needs of a statement: where it ranks within its
/// section, and its one-line Markdown, rendered whole or not at all.
pub trait Statement {
    /// Lower ranks first; ties keep their given order.
    fn rank(&self) -> (u8, i64);
    fn markdown(&self) -> String;
}

/// One section to compile.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Section<S> {
    pub title: String,
    pub findings: Vec<S>,
    /// Set when the section has nothing to say because its sources could not
    /// observe the window; shown instead of omitted.
    pub absent: Option<String>,
}

/// A statement about recorded events, as recall presents them.
#[derive(Clone, Debug, PartialEq)]
pub enum Recorded {
    /// One recorded event, described from its fields.
    Observation {
        event: Option<uuid::Uuid>,
        event_type: String,
        source: String,
        when: Option<String>,
        description: String,
    },
    /// Nothing of `what` was found in `scope`.
    NotFound { what: String, scope: String },
}

impl Statement for Recorded {
    fn rank(&self) -> (u8, i64) {
        (0, 0)
    }

    fn markdown(&self) -> String {
        one_line(&match self {
            Self::Observation {
                event,
                event_type,
                source,
                when,
                description,
            } => {
                let mut line = observation_text(event_type, source, when.as_deref(), description);
                if let Some(id) = event {
                    write!(line, " [e:{:08x}]", id.as_fields().0).expect("writing to a String");
                }
                line
            }
            Self::NotFound { what, scope } => not_found_text(what, scope),
        })
    }
}

/// The text of a recorded observation.
pub fn observation_text(
    event_type: &str,
    source: &str,
    when: Option<&str>,
    description: &str,
) -> String {
    format!(
        "{description} ({event_type}, {source}{})",
        when.map(|at| format!(", {at}")).unwrap_or_default()
    )
}

/// The text of a search that found nothing.
pub fn not_found_text(what: &str, scope: &str) -> String {
    format!("No {what} in {scope}")
}

/// One line of Markdown: line breaks inside a statement are escaped.
pub fn one_line(text: &str) -> String {
    let mut output = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '\r' => output.push_str("\\r"),
            '\n' => output.push_str("\\n"),
            '\u{85}' => output.push_str("\\u{85}"),
            '\u{2028}' => output.push_str("\\u{2028}"),
            '\u{2029}' => output.push_str("\\u{2029}"),
            character => output.push(character),
        }
    }
    output
}

/// What every section of one presentation shares.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Context {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub citation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_versions: Option<serde_json::Value>,
    pub title: String,
    /// The evaluation instant, RFC 3339.
    pub evaluated_at: String,
    /// The commit position every section was read at.
    pub as_of: i64,
    pub day_setting: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RenderedSection {
    pub title: String,
    pub lines: Vec<String>,
    pub shown: usize,
    pub dropped: usize,
    pub absent: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Presentation {
    pub context: Context,
    pub sections: Vec<RenderedSection>,
    pub markdown: String,
}

/// Compile sections into a presentation of at most `budget` bytes of
/// Markdown, including headings, citations and omissions. Findings rank observed before partly observed before unknown,
/// then by effect size; ties keep their given order.
pub fn compile<S: Statement>(
    ctx: Context,
    sections: Vec<Section<S>>,
    budget: usize,
) -> Presentation {
    let mut order = Vec::new();
    let mut sections = sections;
    for section in &mut sections {
        section.findings.sort_by_key(Statement::rank);
    }
    let mut rendered: Vec<_> = sections
        .iter()
        .map(|section| RenderedSection {
            title: section.title.clone(),
            shown: 0,
            lines: Vec::new(),
            dropped: 0,
            absent: section.absent.clone(),
        })
        .collect();
    // Give each section its highest-ranked finding before spending the
    // remaining budget on another finding from the same section.
    let rounds = sections
        .iter()
        .map(|section| section.findings.len())
        .max()
        .unwrap_or(0);
    for round in 0..rounds {
        for (index, (section, output)) in sections.iter().zip(&mut rendered).enumerate() {
            let Some(finding) = section.findings.get(round) else {
                continue;
            };
            let mut line = format!("- {}", finding.markdown());
            if let Some(citation) = &ctx.citation {
                write!(line, " ({citation})").expect("writing to a String");
            }
            order.push(index);
            output.lines.push(line);
            output.shown += 1;
        }
    }
    let mut md = format!(
        "# {}\n\nAs of commit {} ({}), days {}.\n",
        ctx.title, ctx.as_of, ctx.evaluated_at, ctx.day_setting
    );
    if let Some(versions) = &ctx.producer_versions {
        let mut by_producer =
            std::collections::BTreeMap::<&str, std::collections::BTreeSet<String>>::new();
        let mut by_parser =
            std::collections::BTreeMap::<&str, std::collections::BTreeSet<i64>>::new();
        for row in versions.as_array().into_iter().flatten() {
            if let (Some(parser), Some(version)) =
                (row["parser"].as_str(), row["parser_version"].as_i64())
            {
                by_parser.entry(parser).or_default().insert(version);
            }
            if let Some(producer) = row["producer"].as_str() {
                by_producer.entry(producer).or_default().insert(format!(
                    "{} ({})",
                    row["version"].as_str().unwrap_or_default(),
                    row["build"].as_str().unwrap_or_default()
                ));
            }
        }
        let mixed: Vec<_> = by_producer
            .into_iter()
            .filter(|(_, versions)| versions.len() > 1)
            .map(|(producer, versions)| {
                format!(
                    "{producer}: {}",
                    versions.into_iter().collect::<Vec<_>>().join(", ")
                )
            })
            .collect();
        if !mixed.is_empty() {
            writeln!(
                md,
                "\nIncludes several producer versions: {}.",
                mixed.join("; ")
            )
            .expect("writing to a String");
        }
        let mixed_parsers: Vec<_> = by_parser
            .into_iter()
            .filter(|(_, versions)| versions.len() > 1)
            .map(|(parser, versions)| {
                format!(
                    "{parser}: {}",
                    versions
                        .into_iter()
                        .map(|version| version.to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            })
            .collect();
        if !mixed_parsers.is_empty() {
            writeln!(
                md,
                "\nIncludes several parser versions: {}.",
                mixed_parsers.join("; ")
            )
            .expect("writing to a String");
        }
    }
    // Remove in reverse allocation order. The first omission in a section
    // introduces its own line, and the count can grow by a digit.
    fn suffix(section: &RenderedSection) -> String {
        if let Some(reason) = &section.absent {
            format!("Absent: {reason}.\n")
        } else if section.dropped > 0 {
            format!(
                "({} more finding(s) left out to fit the budget.)\n",
                section.dropped
            )
        } else if section.lines.is_empty() {
            "Nothing to report.\n".to_owned()
        } else {
            String::new()
        }
    }
    let mut size = md.len();
    for section in &rendered {
        size += "\n## \n\n".len() + section.title.len() + suffix(section).len();
        size += section
            .lines
            .iter()
            .map(|line| line.len() + 1)
            .sum::<usize>();
    }
    let total = order.len();
    while size > budget {
        let Some(index) = order.pop() else { break };
        let section = &mut rendered[index];
        size -= suffix(section).len();
        size -= section.lines.pop().expect("allocated finding").len() + 1;
        section.shown -= 1;
        section.dropped += 1;
        size += suffix(section).len();
    }
    if size > budget {
        md = format!("({total} findings omitted; headings exceed the budget.)\n");
        if md.len() > budget {
            md.clear();
        }
    } else {
        for section in &rendered {
            write!(md, "\n## {}\n\n", section.title).expect("writing to a String");
            for line in &section.lines {
                md.push_str(line);
                md.push('\n');
            }
            md.push_str(&suffix(section));
        }
    }
    Presentation {
        context: ctx,
        sections: rendered,
        markdown: md,
    }
}
