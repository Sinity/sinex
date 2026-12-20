//! Every query reads back as a sentence: each table, field, operator and clause
//! has a phrase, joined in order, with the defaults the query relies on stated.
//! No model is involved, so the reading is exact.
use super::execution::*;
use jiff::{Timestamp, tz::TimeZone};

/// Describe the resolved query in the answer's time zone.
pub fn read_as(q: &Plan, zone: &TimeZone) -> String {
    let mut out = source(&q.source, zone);
    if let Some(f) = &q.filter {
        out.push_str(" where ");
        out.push_str(&expr(f, zone));
    }
    let mut as_of = false;
    for stage in &q.stages {
        // An empty projection only preserves an earlier limit or order.
        if matches!(stage, Stage::Fields(fields) if fields.is_empty()) {
            continue;
        }
        out.push_str(", ");
        match stage {
            Stage::Attach { child, window, .. } => {
                let which = match window {
                    None => "all".to_string(),
                    Some(ChildWindow::First(n)) => format!("first {n}"),
                    Some(ChildWindow::Last(n)) => format!("last {n}"),
                };
                out.push_str(&format!(
                    "attaching the {which} direct children in time order from ({})",
                    read_as(child, zone)
                ));
            }
            Stage::Where(e) => {
                out.push_str("keeping those where ");
                out.push_str(&expr(e, zone));
            }
            Stage::Match(j) => out.push_str(&format!("optionally {}", join(j, zone))),
            Stage::Join(j) => out.push_str(&join(j, zone)),
            Stage::AsOf(AsOf::Time(t)) => {
                as_of = true;
                out.push_str(&format!("as Sinex knew them at {}", time(t, zone)));
            }
            Stage::AsOf(AsOf::Seq(s)) => {
                as_of = true;
                out.push_str(&format!("as Sinex knew them at commit {s}"));
            }
            Stage::GroupFirst { keys, count } => {
                out.push_str(&format!(
                    "the first {count} in each group by {}",
                    keys.iter()
                        .map(|item| operand(item, zone))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            Stage::Group(g) => {
                if g.fill.is_some() {
                    out.push_str("including empty time buckets with their coverage, ");
                }
                let aggs: Vec<String> = g
                    .aggregates
                    .iter()
                    .map(|item| aggregate(item, zone))
                    .collect();
                if g.keys.is_empty() {
                    out.push_str(&aggs.join(" and "));
                } else {
                    let keys: Vec<String> = g.keys.iter().map(|item| operand(item, zone)).collect();
                    out.push_str(&format!(
                        "grouped by {}, with {}",
                        keys.join(" and "),
                        aggs.join(" and ")
                    ));
                }
            }
            Stage::Sort(keys) => {
                let keys: Vec<String> = keys
                    .iter()
                    .map(|k| {
                        let name = match &k.key {
                            SortBy::Rank => "relevance".to_string(),
                            SortBy::Operand(o) => operand(o, zone),
                        };
                        format!(
                            "{name} {}",
                            if k.descending {
                                "descending"
                            } else {
                                "ascending"
                            }
                        )
                    })
                    .collect();
                out.push_str(&format!("sorted by {}", keys.join(", then ")));
            }
            Stage::Limit(n) => out.push_str(&format!("the first {n}")),
            Stage::Fields(fields) => {
                let names: Vec<String> = fields.iter().map(|item| operand(item, zone)).collect();
                out.push_str(&format!("showing {}", names.join(", ")));
            }
        }
    }
    let sorted = q.stages.iter().any(|s| matches!(s, Stage::Sort(_)));
    if !sorted {
        out.push_str(if q.ranked {
            ", most relevant first"
        } else {
            ", in time order"
        });
    }
    if !as_of {
        out.push_str(", as currently recorded");
    }
    out
}

fn source(s: &Source, zone: &TimeZone) -> String {
    match s {
        Source::Table { alias: Some(a), .. } => a.phrase.to_string(),
        Source::Table { table, alias: None } => table.phrase().to_string(),
        Source::Walk { walk, reference } => {
            let what = match walk {
                Walk::Trace => "the path from",
                Walk::Descendants => "everything derived from",
                Walk::Parents => "the parents of",
            };
            let r = reference_text(reference, zone);
            if *walk == Walk::Trace {
                format!("{what} {r} down to stored bytes")
            } else {
                format!("{what} {r}")
            }
        }
        Source::RecallMark { number, window } => {
            format!("everything within {window}s of moment mark {number}, newest first")
        }
        Source::RecallLast { filter } => {
            let mut s = "everything during the latest recorded shell session".to_string();
            if let Some(f) = filter {
                s.push_str(" whose ");
                s.push_str(&expr(f, zone));
            }
            s
        }
        Source::Recall { from, to } => {
            format!(
                "everything recorded from {} until {}",
                time(from, zone),
                time(to, zone)
            )
        }
    }
}

fn reference_text(r: &Reference, zone: &TimeZone) -> String {
    match r {
        Reference::Event(id) => format!("event {id}"),
        Reference::At { at, event_type } => {
            format!("the live {event_type} containing {}", time(at, zone))
        }
        Reference::Window { from, to } => format!(
            "the window from {} until {}",
            time(from, zone),
            time(to, zone)
        ),
        Reference::Record {
            material, offset, ..
        } => {
            format!("the record at byte {offset} of material {material}")
        }
        Reference::Key {
            source,
            event_type,
            key,
        } => {
            format!("the {event_type} of {source} keyed {key}")
        }
    }
}

fn expr(e: &Expr, zone: &TimeZone) -> String {
    let mut out = String::new();
    write_expression(e, false, zone, &mut out);
    out
}

fn write_expression(e: &Expr, inside_and: bool, zone: &TimeZone, out: &mut String) {
    query_language::depth::deeper(|| match e {
        Expr::And(items) | Expr::Or(items) => {
            let and = matches!(e, Expr::And(_));
            let parens = inside_and && !and;
            if parens {
                out.push('(');
            }
            for (index, item) in items.iter().enumerate() {
                if index != 0 {
                    out.push_str(if and { " and " } else { " or " });
                }
                write_expression(item, and, zone, out);
            }
            if parens {
                out.push(')');
            }
        }
        Expr::Not(inner) => {
            out.push_str("not (");
            write_expression(inner, false, zone, out);
            out.push(')');
        }
        other => out.push_str(&atom(other, zone)),
    })
}

fn atom(e: &Expr, zone: &TimeZone) -> String {
    match e {
        Expr::Order(j) => format!("having a match {}", join(j, zone)),
        Expr::Truth {
            value,
            operand: field,
        } => format!("{} matches {value:?}", operand(field, zone)),
        Expr::And(_) | Expr::Or(_) | Expr::Not(_) => {
            unreachable!("boolean expression is written in place")
        }
        Expr::Compare { lhs, op, rhs } => {
            let verb = match op {
                Op::Eq => {
                    if matches!(rhs, Value::List(_)) {
                        "is one of"
                    } else {
                        "is"
                    }
                }
                Op::Ne => "is not",
                Op::Lt => "is before or less than",
                Op::Le => "is at most",
                Op::Gt => "is after or more than",
                Op::Ge => "is at least",
                Op::Contains => "contains",
                Op::Prefix => "starts with",
            };
            format!(
                "{} {verb} {}",
                operand(lhs, zone),
                comparison_value(rhs, lhs, zone)
            )
        }
        Expr::Exists(o) => format!("{} is known", operand(o, zone)),
        Expr::FieldWords {
            operand: field,
            words,
        } => format!(
            "{} matches words {}",
            operand(field, zone),
            words.words.join(" ")
        ),
        Expr::Words(w) => {
            let text = w.words.join(" ");
            let star = if w.prefix() { "…" } else { "" };
            if w.approximate() {
                format!("the text has a word similar to {text:?}")
            } else if w.phrase() {
                format!("the text has the phrase \"{text}{star}\"")
            } else {
                format!("the text has the word \"{text}{star}\"")
            }
        }
        Expr::Within { lhs, from, to } => {
            format!(
                "{} is from {} until {}",
                operand(lhs, zone),
                time(from, zone),
                time(to, zone)
            )
        }
        Expr::Similar { reference } => format!("ranked by supplied vector sinex:ev/{reference}"),
        Expr::Overlaps { from, to } => match to {
            Some(to) => format!(
                "its span overlaps {} until {}",
                time(from, zone),
                time(to, zone)
            ),
            None => format!("its span contains {}", time(from, zone)),
        },
    }
}

fn operand(o: &Operand, zone: &TimeZone) -> String {
    let mut out = String::new();
    write_operand(o, zone, &mut out);
    out
}

fn write_operand(o: &Operand, zone: &TimeZone, out: &mut String) {
    use std::fmt::Write;
    query_language::depth::deeper(|| match o {
        Operand::Field(FieldRef::Field(f)) => out.push_str(f.phrase),
        Operand::Field(other) => out.push_str(&other.name()),
        Operand::TimeFn(func, f) => {
            write!(
                out,
                "the {} of {}",
                func.name().replace('_', " "),
                field_phrase(f)
            )
            .expect("writing to a String");
        }
        Operand::Literal {
            value: Value::Operand(inner),
            ..
        } => write_operand(inner, zone, out),
        Operand::Literal { value: literal, .. } => out.push_str(&value(literal, zone)),
        Operand::Arithmetic {
            operator,
            left,
            right,
            ..
        } => {
            out.push('(');
            write_operand(left, zone, out);
            out.push(' ');
            out.push_str(operator.symbol());
            out.push(' ');
            write_operand(right, zone, out);
            out.push(')');
        }
        Operand::Length(inner) | Operand::Absolute(inner) | Operand::Text(inner) => {
            out.push_str(match o {
                Operand::Length(_) => "the length of ",
                Operand::Absolute(_) => "the magnitude of ",
                _ => "the text of ",
            });
            write_operand(inner, zone, out);
        }
        Operand::Glob { left, right } => {
            write_operand(left, zone, out);
            out.push_str(" matches the case-sensitive pattern ");
            write_operand(right, zone, out);
        }
        Operand::CaseEqual { left, right, value } => {
            write_operand(value, zone, out);
            out.push_str(" when ");
            write_operand(left, zone, out);
            out.push_str(" is ");
            write_operand(right, zone, out);
        }
        Operand::Named {
            operand: inner,
            name,
        } => {
            write_operand(inner, zone, out);
            write!(out, " as {name}").expect("writing to a String");
        }
    })
}

fn field_phrase(f: &FieldRef) -> String {
    match f {
        FieldRef::Field(field) => field.phrase.to_string(),
        other => other.name(),
    }
}

fn comparison_value(v: &Value, lhs: &Operand, zone: &TimeZone) -> String {
    let ty = match lhs {
        Operand::Field(FieldRef::Field(field)) => Some(field.ty),
        Operand::Field(FieldRef::Payload { ty, .. }) => Some(*ty),
        Operand::Field(FieldRef::Output(column)) => Some(column.field_type()),
        Operand::TimeFn(TimeFn::Hour | TimeFn::Year, _) => Some(super::FieldType::Integer),
        _ => None,
    };
    if matches!(
        ty,
        Some(super::FieldType::Integer | super::FieldType::Number)
    ) {
        match v {
            Value::Text(raw) => return raw.clone(),
            Value::Operand(o) => return operand(o, zone),
            Value::List(items) => {
                return format!(
                    "[{}]",
                    items
                        .iter()
                        .map(|value| comparison_value(value, lhs, zone))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            _ => {}
        }
    }
    value(v, zone)
}

fn value(v: &Value, zone: &TimeZone) -> String {
    match v {
        Value::Unknown => "unknown".into(),
        Value::Text(s) | Value::PlaceholderText(s) => format!("\"{s}\""),
        Value::Integer(i) => i.to_string(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Time(t) => time(t, zone),
        Value::TimeRange { from, to } => format!(
            "the period from {} until {}",
            time(from, zone),
            time(to, zone)
        ),
        Value::Id(id) => id.to_string(),
        Value::Operand(o) => operand(o, zone),
        Value::List(items) => {
            let items: Vec<String> = items.iter().map(|item| value(item, zone)).collect();
            format!("[{}]", items.join(", "))
        }
    }
}

fn aggregate(a: &Aggregate, zone: &TimeZone) -> String {
    match &a.argument {
        None => "the count".to_string(),
        Some(f) => format!(
            "the {} of {}",
            a.function.name().replace('_', " "),
            operand(f, zone)
        ),
    }
}

fn join(j: &Join, zone: &TimeZone) -> String {
    let inner = read_as(&j.inner, zone);
    let (relation, within, point) = match &j.on {
        JoinOn::Key { left, right } => {
            return format!(
                "paired with [{inner}] where {} equals {}",
                left.name(),
                right.name()
            );
        }
        JoinOn::Order {
            relation,
            within_secs,
            at,
        } => (*relation, within_secs.as_deref(), *at),
    };
    let at_point = match point {
        TimePoint::When => "at their occurrence",
        TimePoint::Start => "at their span start",
        TimePoint::End => "at their end",
        TimePoint::MatchWhen => "at the matched occurrence",
        TimePoint::MatchStart => "at the matched span start",
        TimePoint::MatchEnd => "at the matched span end",
    };
    let window = within
        .map(|seconds| format!(" within {seconds}s"))
        .unwrap_or_default();
    let choice = if j.pick.is_empty() {
        String::new()
    } else {
        format!(
            ", choosing first by {}",
            j.pick
                .iter()
                .map(|key| {
                    let expression = match &key.key {
                        SortBy::Rank => "relevance".into(),
                        SortBy::Operand(value) => operand(value, zone),
                    };
                    format!(
                        "{expression} {}",
                        if key.descending {
                            "descending"
                        } else {
                            "ascending"
                        }
                    )
                })
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    format!(
        "paired {} [{inner}]{window}, {at_point}{choice}",
        relation.name()
    )
}

fn time(t: &Timestamp, zone: &TimeZone) -> String {
    t.to_zoned(zone.clone())
        .strftime("%Y-%m-%d %H:%M:%S%:z")
        .to_string()
}
