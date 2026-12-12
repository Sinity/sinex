use super::{FieldType, Kind, Plan, Stage, quote, time_text};

pub(super) fn group(keys: &[(String, Kind)]) -> String {
    let mut values = Vec::new();
    let mut nullish = Vec::new();
    let mut sql_nulls = Vec::new();
    for (index, (alias, kind)) in keys.iter().enumerate() {
        let value = format!("g_identity.{}", quote(alias));
        if *kind == Kind::Typed(FieldType::Json) {
            nullish.push(format!("({value} IS NULL OR {value} = 'null'::jsonb)"));
            sql_nulls.push(format!("CASE WHEN {value} IS NULL THEN {index} END"));
        }
        values.push(if kind.is_exact_time() {
            time_text(&value)
        } else {
            value
        });
    }
    let keys = format!("jsonb_build_array({})", values.join(", "));
    if nullish.is_empty() {
        return keys;
    }
    // Both kinds of null need the object form. An old array lost the
    // distinction, and matching it to either kind could rebind a subject.
    format!(
        "CASE WHEN {} THEN jsonb_build_object('keys', {keys}, 'sql_nulls',
          array_remove(ARRAY[{}], NULL)) ELSE {keys} END",
        nullish.join(" OR "),
        sql_nulls.join(", ")
    )
}

pub(super) fn retained_membership(plan: &Plan) -> String {
    Identity::of(plan).matches(r#"q."_row_identity""#, "s.identity")
}

enum Identity {
    Text,
    Group,
    Pair(Box<Self>, Box<Self>),
}

impl Identity {
    fn of(plan: &Plan) -> Self {
        plan.stages
            .iter()
            .fold(Self::Text, |outer, stage| match stage {
                Stage::Group(_) => Self::Group,
                Stage::Join(join) => {
                    let inner = Self::of(&join.inner);
                    match (&outer, &inner) {
                        (Self::Text, Self::Text) => Self::Text,
                        _ => Self::Pair(Box::new(outer), Box::new(inner)),
                    }
                }
                _ => outer,
            })
    }

    fn matches(&self, current: &str, retained: &str) -> String {
        match self {
            Self::Text => format!("{current} = {retained}"),
            // JSONB equality follows grouping equality for numeric scale,
            // including numbers nested inside arrays and objects.
            Self::Group => format!("{current}::jsonb = {retained}::jsonb"),
            Self::Pair(left, right) => {
                // Pairs store their components as JSON strings. Compare by
                // the identity of each side, leaving ordinary subjects opaque.
                let compare = |part: &Self, index| {
                    part.matches(
                        &format!("({current}::jsonb ->> {index})"),
                        &format!("({retained}::jsonb ->> {index})"),
                    )
                };
                format!("{} AND {}", compare(left, 0), compare(right, 1))
            }
        }
    }
}
