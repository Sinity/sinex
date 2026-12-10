//! Keep the physical values read by enclosing matches, including hidden ones.
use super::*;
use std::collections::BTreeSet;

pub(super) fn keep_match_columns(query: &mut Plan) {
    requirements(query, &[]);
}

fn requirements(query: &mut Plan, extra: &[String]) {
    fn operand(value: &Operand, out: &mut BTreeSet<String>) {
        value.visit_fields(&mut |field| {
            if let Some(name) = field.name().strip_prefix("match.") {
                out.insert(name.to_owned());
            }
        });
    }
    fn expression(value: &Expr, out: &mut BTreeSet<String>) {
        query_language::depth::deeper(|| match value {
            Expr::And(values) | Expr::Or(values) => {
                values.iter().for_each(|value| expression(value, out))
            }
            Expr::Not(value) => expression(value, out),
            Expr::Compare { lhs, rhs, .. } => {
                operand(lhs, out);
                if let Value::Operand(rhs) = rhs {
                    operand(rhs, out);
                }
            }
            Expr::Exists(value)
            | Expr::Within { lhs: value, .. }
            | Expr::Truth { operand: value, .. }
            | Expr::FieldWords { operand: value, .. } => operand(value, out),
            _ => {}
        })
    }
    fn assign(join: &mut Join, names: &mut BTreeSet<String>, pair: bool) {
        let mut produced = join
            .columns
            .iter()
            .map(Operand::column)
            .collect::<BTreeSet<_>>();
        if matches!(
            join.on,
            JoinOn::Order {
                within_secs: Some(_),
                ..
            }
        ) || (pair && matches!(join.on, JoinOn::Order { .. }))
        {
            produced.insert("distance".into());
        }
        join.required = names.intersection(&produced).cloned().collect();
        names.retain(|name| !produced.contains(name));
        if let JoinOn::Key { right, .. } = &join.on {
            join.required.push(right.name());
        }
    }
    let mut names = extra
        .iter()
        .filter_map(|name| name.strip_prefix("match.").map(str::to_owned))
        .collect::<BTreeSet<_>>();
    // Work back to the producer of each matched column. A later join
    // overwrites the names it exposes, while other input fields survive.
    for stage in query.stages.iter_mut().rev() {
        match stage {
            Stage::Where(value) => {
                if let Some(join) = value.exposed_order_mut() {
                    assign(join, &mut names, false);
                }
                // Conditions read the input's matched row, before this filter exposes
                // a replacement. Their requirements belong to earlier producers.
                expression(value, &mut names);
            }
            Stage::Join(join) => {
                assign(join, &mut names, true);
                if let JoinOn::Key { left, .. } = &join.on {
                    if let Some(name) = left.name().strip_prefix("match.") {
                        names.insert(name.to_owned());
                    }
                }
            }
            Stage::GroupFirst { keys, .. } | Stage::Fields(keys) => {
                for key in keys {
                    operand(key, &mut names);
                }
            }
            Stage::Sort(values) => {
                for value in values {
                    if let SortBy::Operand(value) = &value.key {
                        operand(value, &mut names);
                    }
                }
            }
            Stage::Group(value) => {
                for value in &value.keys {
                    operand(value, &mut names);
                }
                for value in &value.aggregates {
                    if let Some(value) = &value.argument {
                        operand(value, &mut names);
                    }
                }
            }
            _ => {}
        }
    }
    if let Some(value) = &mut query.filter {
        if let Some(join) = value.exposed_order_mut() {
            assign(join, &mut names, false);
        }
    }

    fn inner(join: &mut Join) {
        let mut pick = BTreeSet::new();
        for key in &join.pick {
            if let SortBy::Operand(value) = &key.key {
                value.visit_fields(&mut |field| {
                    let name = field.name();
                    if !matches!(
                        name.as_str(),
                        "match.id" | "match.distance" | "match.coarse"
                    ) {
                        pick.insert(name);
                    }
                });
            }
        }
        join.required.extend(pick);
        join.required.sort();
        join.required.dedup();
        requirements(&mut join.inner, &join.required);
    }
    fn nested(value: &mut Expr) {
        query_language::depth::deeper(|| match value {
            Expr::Order(join) => inner(join),
            Expr::And(items) | Expr::Or(items) => items.iter_mut().for_each(nested),
            Expr::Not(value) => nested(value),
            _ => {}
        })
    }
    if let Some(filter) = &mut query.filter {
        nested(filter);
    }
    if let Source::RecallLast {
        filter: Some(filter),
    } = &mut query.source
    {
        nested(filter);
    }
    for stage in &mut query.stages {
        match stage {
            Stage::Where(value) => nested(value),
            Stage::Join(join) => inner(join),
            _ => {}
        }
    }
}
