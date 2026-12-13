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

/// Shape of the compiler's private row identity. Matches only add evidence.
/// A group replaces the incoming subject, and a join preserves both subjects.
pub(in crate::query) enum Identity {
    Event,
    Text,
    Group,
    Pair(Box<Self>, Box<Self>),
}

impl Identity {
    pub(in crate::query) fn of(plan: &Plan) -> Self {
        let base = if plan.source.table().has_event_identity() {
            Self::Event
        } else {
            Self::Text
        };
        plan.stages.iter().fold(base, |outer, stage| match stage {
            Stage::Group(_) => Self::Group,
            Stage::Join(join) => Self::Pair(Box::new(outer), Box::new(Self::of(&join.inner))),
            _ => outer,
        })
    }

    fn contains_group(&self) -> bool {
        match self {
            Self::Event | Self::Text => false,
            Self::Group => true,
            Self::Pair(left, right) => left.contains_group() || right.contains_group(),
        }
    }

    fn matches(&self, current: &str, retained: &str) -> String {
        match self {
            Self::Event | Self::Text => format!("{current} = {retained}"),
            // Keep ungrouped pairs opaque for retained membership.
            Self::Pair(..) if !self.contains_group() => format!("{current} = {retained}"),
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
