//! An accepted question keeps its expansion, declaration snapshot and clock.
//! Requests persist this recipe rather than cached or decrypted output values.
use super::*;
use crate::lifecycle::Population;

/// Which query units the caller may treat as operation subjects.
#[derive(Clone, Copy)]
pub enum LifecycleUnits {
    Events,
    Movable,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Question {
    pub text: String,
    template: sinex_model::query_definition::Template,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    definitions: std::collections::BTreeMap<String, sinex_model::query_definition::SavedQuery>,
    now: String,
    zone: String,
    day_start: String,
    declarations: Vec<(sinex_model::KindRef, String)>,
    pub position: i64,
    #[serde(default)]
    population: Option<(sinex_model::OperationId, i64)>,
    #[serde(default)]
    event_population: bool,
}

/// A plan and its binding context for use inside the acceptance snapshot.
pub(crate) struct BoundQuestion {
    question: Question,
    context: Context,
    plan: Plan,
}

impl Question {
    /// Resolve lifecycle subjects through the compiler's hidden identities.
    /// Projection names and the display page cannot change the write scope.
    /// The original question stays private; public scope names its subjects.
    pub async fn lifecycle_scope(
        &self,
        conn: &mut PgConnection,
        units: LifecycleUnits,
    ) -> Result<Population> {
        initialize_calendar(conn).await?;
        let mut tx = conn.begin().await?;
        read_one_snapshot(&mut tx).await?;
        let context = self.binding_context(&mut tx).await?;
        let plan = sinex_query::template::bind(&self.template, &context)?;
        let population = self
            .lifecycle_subjects(&mut tx, &context, &plan, units)
            .await?;
        tx.commit().await?;
        Ok(population)
    }

    /// Resolve an ad hoc question and its operation subjects in the same
    /// snapshot without creating an accepted request or operation record.
    pub async fn select_lifecycle(
        conn: &mut PgConnection,
        text: &str,
        context: &Context,
        units: LifecycleUnits,
    ) -> Result<(Self, Population)> {
        initialize_calendar(conn).await?;
        let mut tx = conn.begin().await?;
        read_one_snapshot(&mut tx).await?;
        let BoundQuestion {
            question,
            context,
            plan,
        } = Self::in_snapshot(&mut tx, text, context).await?;
        let population = question
            .lifecycle_subjects(&mut tx, &context, &plan, units)
            .await?;
        tx.commit().await?;
        Ok((question, population))
    }

    async fn lifecycle_subjects(
        &self,
        conn: &mut PgConnection,
        context: &Context,
        query: &Plan,
        units: LifecycleUnits,
    ) -> Result<Population> {
        use sinex_model::{EventId, MaterialId, lifecycle::Scope};
        let message = match units {
            LifecycleUnits::Events => "this operation needs individual event or archive rows",
            LifecycleUnits::Movable => {
                "archive and restore need individual event, material, run or source rows"
            }
        };
        let Source::Table { table, .. } = query.source else {
            return Err(Error::Invalid(message.into()));
        };
        if table == Table::Sources
            && matches!(units, LifecycleUnits::Movable)
            && query
                .stages
                .iter()
                .any(|stage| matches!(stage, Stage::AsOf(_)))
        {
            return Err(Error::Invalid(
                "Historical source observations are read-only. Select individual events for a lifecycle operation."
                    .into(),
            ));
        }
        let supported = match units {
            LifecycleUnits::Events => matches!(table, Table::Events | Table::Archive),
            LifecycleUnits::Movable => matches!(
                table,
                Table::Events | Table::Archive | Table::Materials | Table::Runs | Table::Sources
            ),
        };
        if !supported
            || query
                .stages
                .iter()
                .any(|stage| matches!(stage, Stage::Group(_)))
        {
            return Err(Error::Invalid(message.into()));
        }
        sqlx::query_scalar!("SELECT set_config('TimeZone',$1,true)", self.zone)
            .fetch_one(&mut *conn)
            .await?;
        let ids: Vec<String> = if let Some((operation, _)) = self.population {
            sqlx::query_scalar!(
                "SELECT identity FROM core.operation_rows WHERE operation_id=$1 ORDER BY ordinal",
                operation.0,
            )
            .fetch_all(&mut *conn)
            .await?
        } else {
            let compiled = compile_query(conn, context, self.position, query).await?;
            let order = compiled.order_by();
            let mut selection = SqlFragment::text("SELECT q.\"_row_identity\" FROM (");
            selection
                .append(compiled.answer)
                .push(format!(") q ORDER BY {order}"));
            let (sql, values) = selection.render();
            sql::bind_scalar(sqlx::query_scalar(&sql), values)
                .fetch_all(&mut *conn)
                .await?
        };
        let count = ids.len() as u64;
        if self
            .population
            .is_some_and(|(_, expected)| expected as u64 != count)
        {
            return Err(Error::NotFound(
                "an accepted subject is no longer available".into(),
            ));
        }
        let scope = if table == Table::Sources {
            if let [source] = ids.as_slice() {
                Scope::Source {
                    source: source.clone(),
                    after: None,
                    before: None,
                }
            } else {
                let events = sqlx::query_scalar!(
                    "SELECT id FROM core.events WHERE source=ANY($1) AND commit_seq<=$2 ORDER BY id",
                    &ids,self.position
                ).fetch_all(&mut *conn).await?;
                Scope::Events {
                    events: events.into_iter().map(EventId).collect(),
                    query: None,
                }
            }
        } else {
            let ids = ids
                .into_iter()
                .map(|id| {
                    id.parse::<uuid::Uuid>().map_err(|_| {
                        Error::Invalid(
                            "lifecycle selection contains a row without a subject identity".into(),
                        )
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            if table == Table::Materials {
                Scope::Materials {
                    materials: ids.into_iter().map(MaterialId).collect(),
                }
            } else if table == Table::Runs {
                if let [run] = ids.as_slice() {
                    Scope::Run {
                        run: sinex_model::RunId(*run),
                    }
                } else {
                    let events = sqlx::query_scalar!(
                "SELECT id FROM core.events WHERE run_id=ANY($1) AND commit_seq<=$2 ORDER BY id",
                &ids,self.position
                    ).fetch_all(&mut *conn).await?;
                    Scope::Events {
                        events: events.into_iter().map(EventId).collect(),
                        query: None,
                    }
                }
            } else {
                Scope::Events {
                    events: ids.into_iter().map(EventId).collect(),
                    query: None,
                }
            }
        };
        Ok(Population {
            scope,
            count,
            position: self.position,
        })
    }

    pub(crate) async fn in_snapshot(
        conn: &mut PgConnection,
        text: &str,
        context: &Context,
    ) -> Result<BoundQuestion> {
        let mut context = context.clone();
        let catalog = match context.catalog.take() {
            Some(catalog) => catalog,
            None => {
                sinex_query::QueryCatalog::new(sinex_schema::kinds::all(conn).await?.into_values())
            }
        };
        context.catalog = Some(catalog.clone());
        let input = sinex_query::template::parse(text, &context)?;
        let resolved = saved::resolve(conn, input).await?;
        let mut position = current_seq(conn).await?;
        let query = resolved.bind(&context)?;
        for stage in &query.stages {
            match stage {
                Stage::AsOf(AsOf::Seq(seq)) => position = *seq,
                Stage::AsOf(AsOf::Time(time)) => position = seq_at(conn, *time).await?,
                _ => {}
            }
        }
        let question = Self {
            text: text.into(),
            template: resolved.template,
            definitions: resolved.definitions,
            now: context.now.to_string(),
            zone: context.zone_name(),
            day_start: context.day_start.to_string(),
            declarations: catalog.declarations,
            position,
            population: None,
            event_population: false,
        };
        Ok(BoundQuestion {
            question,
            context,
            plan: query,
        })
    }

    pub fn retains_unit_subjects(&self) -> bool {
        self.population.is_some() && !self.event_population
    }

    pub fn context(&self) -> Result<Context> {
        let invalid = |error: &dyn std::fmt::Display| {
            Error::Invalid(format!("accepted query context: {error}"))
        };
        Ok(Context {
            now: self
                .now
                .parse()
                .map_err(|error: jiff::Error| invalid(&error))?,
            zone: jiff::tz::TimeZone::get(&self.zone).map_err(|error| invalid(&error))?,
            day_start: self
                .day_start
                .parse()
                .map_err(|error: jiff::Error| invalid(&error))?,
            catalog: None,
        })
    }

    async fn binding_context(&self, conn: &mut PgConnection) -> Result<Context> {
        let refs: Vec<_> = self
            .declarations
            .iter()
            .map(|(kind, _)| kind.clone())
            .collect();
        let declarations = sinex_schema::kinds::load(conn, &refs).await?;
        if self.declarations.iter().any(|(kind, hash)| {
            declarations
                .get(kind)
                .is_none_or(|declaration| declaration.definition_hash() != *hash)
        }) {
            return Err(Error::Invalid(
                "accepted query declaration snapshot is unavailable".into(),
            ));
        }
        let mut context = self.context()?;
        context.catalog = Some(sinex_query::QueryCatalog::new(declarations.into_values()));
        Ok(context)
    }

    pub async fn read(&self, conn: &mut PgConnection, page: &Page) -> Result<QueryRead> {
        let context = self.binding_context(conn).await?;
        let selected = run_inner(
            conn,
            super::ReadInput::Text(&self.text),
            None,
            &context,
            page,
            false,
            Some(self.position),
            Some(&self.template),
            self.population,
        )
        .await?;
        Ok(QueryRead {
            answer: selected.answer,
            event_ids: selected.event_ids,
        })
    }
}

impl BoundQuestion {
    /// Materialize only ordered subject identities for mutable units. This is
    /// one INSERT/SELECT inside the request snapshot transaction, with no client
    /// accumulation and no stored result text.
    pub(crate) async fn retain_subjects(
        mut self,
        conn: &mut PgConnection,
        operation: sinex_model::OperationId,
        lifecycle: bool,
    ) -> Result<Question> {
        let Source::Table { table, .. } = self.plan.source else {
            return Ok(self.question);
        };
        if table.is_events()
            && (!lifecycle
                || self
                    .plan
                    .stages
                    .iter()
                    .any(|stage| matches!(stage, Stage::Group(_))))
        {
            return Ok(self.question);
        }
        sqlx::query_scalar!("SELECT set_config('TimeZone',$1,true)", self.question.zone)
            .fetch_one(&mut *conn)
            .await?;
        let compiled =
            compile_query(conn, &self.context, self.question.position, &self.plan).await?;
        let order = compiled.order_by();
        let mut insert = SqlFragment::text(
            "WITH accepted AS (INSERT INTO core.operation_rows (operation_id,ordinal,identity) SELECT ",
        );
        insert
            .param(operation.0)
            .push(format!(
                ", row_number() OVER (ORDER BY {order}), q.\"_row_identity\" FROM ("
            ))
            .append(compiled.answer)
            .push(") q RETURNING ordinal) SELECT count(*) FROM accepted");
        let (sql, values) = insert.render();
        let count = sql::bind_scalar(sqlx::query_scalar::<_, i64>(&sql), values)
            .fetch_one(conn)
            .await?;
        self.question.population = Some((operation, count));
        self.question.event_population = table.is_events();
        Ok(self.question)
    }
}
