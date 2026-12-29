//! Saved question resolution shared by query authoring and stored selections.
use super::*;
use sinex_model::event_types::query::Saved;
use sinex_model::query_definition::{SavedQuery, Template};
use sinex_query::saved::{Definitions, NamedDefinition, Resolved};
use std::collections::BTreeMap;

pub async fn saved_records(conn: &mut PgConnection) -> Result<Vec<Saved>> {
    let mut records = Vec::new();
    for row in crate::live::of_types(
        conn,
        &[<Saved as sinex_model::EventPayload>::EVENT_TYPE.into()],
    )
    .await?
    {
        let Some(payload) = row
            .payload
            .filter(|payload| payload.is_object() && payload.get("withheld").is_none())
        else {
            continue;
        };
        records.push(
            serde_json::from_value::<Saved>(payload)
                .map_err(|error| Error::Invalid(error.to_string()))?,
        );
    }
    records.sort_by(|a, b| (&a.name, &a.by).cmp(&(&b.name, &b.by)));
    Ok(records)
}

pub(super) async fn resolve(conn: &mut PgConnection, input: Template) -> Result<Resolved> {
    sinex_query::saved::resolve(input, &mut VisibleDefinitions::new(conn, None)).await
}

/// An identical live definition needs no new material or reading. Compare
/// the whole definition, including the parsed template and parameter order.
pub async fn matching_save(
    conn: &mut PgConnection,
    definition: &SavedQuery,
    author: &str,
) -> Result<Option<(sinex_model::EventId, sinex_model::RecordLocation)>> {
    let expected =
        serde_json::to_value(definition).map_err(|error| Error::Invalid(error.to_string()))?;
    let row = sqlx::query!(
        r#"SELECT e.id AS "id!", e.material_id AS "material!", e.record_offset AS "offset!"
           FROM core.visible_events e
           WHERE e.event_type = 'query.saved' AND e.payload->>'by' = $1 AND e.payload->>'name' = $2
             AND e.payload - 'by' - 'written_at' = $3
             AND e.material_id IS NOT NULL AND e.record_offset IS NOT NULL
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
        author,
        definition.name,
        expected,
    )
    .fetch_optional(conn)
    .await?;
    row.map(|row| {
        Ok((
            sinex_model::EventId(row.id),
            sinex_model::RecordLocation {
                material: sinex_model::MaterialId(row.material),
                record_offset: u64::try_from(row.offset)
                    .map_err(|error| Error::Invalid(error.to_string()))?,
            },
        ))
    })
    .transpose()
}

pub async fn validate_saved(
    conn: &mut PgConnection,
    definition: &SavedQuery,
    author: &str,
    ctx: &Context,
) -> Result<()> {
    sinex_query::saved::validate_definition(
        definition,
        ctx,
        &mut VisibleDefinitions::new(conn, Some((definition, author))),
    )
    .await
}

struct VisibleDefinitions<'a> {
    conn: &'a mut PgConnection,
    draft: Option<(&'a SavedQuery, &'a str)>,
    records: Option<BTreeMap<String, Vec<NamedDefinition>>>,
}

impl<'a> VisibleDefinitions<'a> {
    fn new(conn: &'a mut PgConnection, draft: Option<(&'a SavedQuery, &'a str)>) -> Self {
        Self {
            conn,
            draft,
            records: None,
        }
    }
}

impl Definitions for VisibleDefinitions<'_> {
    type Error = Error;

    async fn lookup(&mut self, name: &str) -> Result<NamedDefinition> {
        if self.records.is_none() {
            // Inline reads pay no definition lookup. All invocations in this
            // expansion see the same set of caller-visible authored records.
            let mut records = BTreeMap::<_, Vec<_>>::new();
            for record in saved_records(self.conn).await? {
                if self
                    .draft
                    .is_some_and(|(draft, author)| record.name == draft.name && record.by == author)
                {
                    continue;
                }
                records
                    .entry(record.name.clone())
                    .or_default()
                    .push(NamedDefinition {
                        author: record.by,
                        definition: SavedQuery {
                            name: record.name,
                            query: record.query,
                            template: record.template,
                            parameters: record.parameters,
                        },
                    });
            }
            if let Some((draft, author)) = self.draft {
                records
                    .entry(draft.name.clone())
                    .or_default()
                    .push(NamedDefinition {
                        author: author.into(),
                        definition: draft.clone(),
                    });
            }
            self.records = Some(records);
        }
        let (query_name, author) = name
            .split_once('@')
            .map_or((name, None), |(name, author)| (name, Some(author)));
        let records = self.records.as_ref().expect("loaded saved definitions");
        let mut candidates = records
            .get(query_name)
            .into_iter()
            .flatten()
            .filter(|entry| author.is_none_or(|author| entry.author == author));
        let Some(entry) = candidates.next() else {
            return Err(
                sinex_query::QueryError::new(format!("no saved query named {name}")).into(),
            );
        };
        if candidates.next().is_some() {
            return Err(Error::Invalid(format!(
                "several authors have saved query {name}; invoke query:{query_name}@AUTHOR using the by value from `sinexctl help saved`"
            )));
        }
        Ok(NamedDefinition {
            author: entry.author.clone(),
            definition: entry.definition.clone(),
        })
    }
}
