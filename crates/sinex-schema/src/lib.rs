//! The declarations create an empty database at the current schema version,
//! [`VERSION`]. A database at an older version this build has steps for is
//! upgraded by the forward steps in `upgrades.rs`, in one transaction, only
//! by the explicit [`apply`]; [`start`] and the daemon refuse it. A newer
//! one, or one older than the first step, is refused.
//!
//! Enum CHECK lists come from the Rust enums (`DbCheck`), and the event-type
//! bundled registry rows and views come from `sinex_model::event_types::ALL`.
//! Outside declarations are immutable data, registered by their producer.
//!
//! This crate uses no compile-time-checked queries: it builds before any
//! database exists and provisions the one the store's queries are checked
//! against.
use sinex_model::lifecycle::{MaterialStatus, OperationResult};
use sinex_model::{ArchiveReason, Class, DbCheck, RecordState, TimeQuality, event_types};
use sqlx::{Connection, Executor, PgConnection};

mod backups;
mod blob_chunks;
mod coverage_hours;
mod cursor_changes;
mod library_copy_fields;
mod lifecycle;
mod live_intervals;
mod output_ranges;
mod parent_blocks;
mod producer_orders;
pub use producer_orders::producer_order_hash;
mod query_cursors;
pub use query_cursors::renew_query_cursor_key;
mod read_boundary;
mod search_text;
mod signal_checkpoints;
mod source_declarations;
mod source_expectations;
pub use library_copy_fields::EVENT_TYPE as COPY_FIELDS_EVENT_TYPE;
pub use read_boundary::require as require_read_boundary;
mod description;
pub mod kinds;
mod sparse_indexes;
mod status_readings;
mod tables;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
mod tombstone_history;
mod upgrades;
mod vectors;

/// The session advisory lock held by the database's one writer.
pub const WRITER_LOCK: i64 = 0x7369_6e65_7857_5254;

/// The schema version these declarations create: the version after the
/// last forward step.
pub const VERSION: i32 = upgrades::LANDED_VERSION + upgrades::STEPS.len() as i32;

const APPLIED_TABLE: &str = "CREATE TABLE sinex_schema.applied (
  version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now(), declaration_hash text
)";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error(
        "database is at schema version {found}; this build declares version {VERSION} and upgrades from version {}",
        upgrades::LANDED_VERSION
    )]
    Version { found: i32 },
    #[error(
        "database is at schema version {found}, this build declares version {VERSION}; stop sinexd and run `sinexd admin upgrade`"
    )]
    UpgradeNeeded { found: i32 },
    #[error("database has no Sinex schema; run `sinexd admin schema` to create it")]
    Uninitialized,
    #[error(
        "installed declaration identity differs at schema version {VERSION}; use the build that installed it or a build with a numbered upgrade"
    )]
    DeclarationMismatch,
    #[error("database has Sinex objects but no schema version; refusing to guess")]
    Unversioned,
    #[error("a writer holds the database; stop sinexd before upgrading its schema")]
    WriterRunning,
    #[error(
        "unsafe SQL reader privileges; run sinexd admin prepare-database as the database superuser before applying or starting Sinex"
    )]
    UnsafeReadBoundary,
    #[error("{0}")]
    Declaration(String),
}

/// What `apply` did.
#[derive(Debug, PartialEq, Eq)]
pub enum Applied {
    Created { version: i32 },
    Current { version: i32 },
    Upgraded { from: i32, to: i32 },
}

impl std::fmt::Display for Applied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Applied::Created { version } => write!(f, "created schema version {version}"),
            Applied::Current { version } => write!(f, "schema version {version} is current"),
            Applied::Upgraded { from, to } => {
                write!(f, "upgraded schema version {from} to {to}")
            }
        }
    }
}

/// What only a superuser may create: the extensions and the two roles. Each
/// is created only when missing, so the owner can apply the schema once a
/// superuser has run these ([`prepare`]).
fn privileged() -> Vec<String> {
    [
        "CREATE EXTENSION IF NOT EXISTS timescaledb",
        "CREATE EXTENSION IF NOT EXISTS pg_trgm",
        "CREATE EXTENSION IF NOT EXISTS btree_gist",
        "CREATE EXTENSION IF NOT EXISTS vector",
        "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='sinex_writer') THEN CREATE ROLE sinex_writer; END IF; IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='sinex_reader') THEN CREATE ROLE sinex_reader; END IF; END $$",
        read_boundary::HARDEN,
    ]
    .map(String::from)
    .to_vec()
}

/// Run as the database superuser before the owner applies the schema: create
/// the extensions and roles, and give `owner` both roles.
pub async fn prepare(connection: &mut PgConnection, owner: &str) -> Result<(), Error> {
    for statement in privileged() {
        connection.execute(statement.as_str()).await?;
    }
    connection
        .execute("GRANT EXECUTE ON FUNCTION pg_control_system() TO sinex_writer")
        .await?;
    connection
        .execute(format!("GRANT sinex_writer, sinex_reader TO {}", quote_ident(owner)).as_str())
        .await?;
    connection
        .execute(
            format!(
                "GRANT EXECUTE ON FUNCTION pg_catalog.set_config(text,text,boolean) TO {}",
                quote_ident(owner)
            )
            .as_str(),
        )
        .await?;
    read_boundary::require_context(connection).await?;
    Ok(())
}

/// Every statement that creates the schema in an empty database, in order.
pub fn declarations() -> Vec<String> {
    let mut statements = privileged();
    for schema in tables::SCHEMAS {
        statements.push(format!("CREATE SCHEMA {schema}"));
    }
    statements.push(APPLIED_TABLE.into());
    statements.extend(description::Description::current().statements());
    statements.extend(grants());
    statements
}

/// BLAKE3 over the schema version and the declarations: the name development
/// tooling gives the database it provisions, so a schema change selects a new database and
/// recompiles exactly the crates whose queries read it.
pub fn declaration_hash() -> String {
    declaration_identity()[..16].to_owned()
}

fn declaration_identity() -> &'static str {
    static IDENTITY: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    IDENTITY.get_or_init(|| schema_identity(VERSION, sinex_model::KindDeclaration::definition_hash))
}

fn schema_identity(version: i32, hash: fn(&sinex_model::KindDeclaration) -> String) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&version.to_le_bytes());
    for statement in declarations() {
        hasher.update(statement.as_bytes());
        hasher.update(&[0]);
    }
    for kind in event_types::declarations() {
        hasher.update(hash(kind).as_bytes());
        hasher.update(&[0]);
    }
    hasher.finalize().to_hex().to_string()
}

/// CHECK lists generated from the model's enums.
pub(crate) struct Checks {
    pub time_quality: String,
    pub record_state: String,
    pub class: String,
    /// The archive reasons, and `restore` for a reading put back.
    pub archive_change_reason: String,
    pub material_status: String,
    pub operation_result: String,
}

impl Checks {
    fn from_model() -> Self {
        Self {
            time_quality: TimeQuality::check("ts_quality"),
            record_state: RecordState::check("record_state"),
            class: Class::check("class"),
            archive_change_reason: {
                let mut reasons: Vec<String> = ArchiveReason::VALUES
                    .iter()
                    .map(|v| format!("'{v}'"))
                    .collect();
                reasons.push("'restore'".into());
                format!("CHECK (reason IN ({}))", reasons.join(", "))
            },
            material_status: MaterialStatus::check("status"),
            operation_result: OperationResult::check("result"),
        }
    }
}

/// What a caller may read. The API sets `sinex.grants` on its read connection
/// to the classes the caller's token holds (`guarded`, and `sealed` while
/// unlocked); an `open` event is visible to every caller. Every read path goes
/// through these views, so a guarded value never leaves Sinex for a caller
/// without the grant: the event, its type and time stay visible, its payload
/// and equivalence key do not.
fn visibility() -> Vec<String> {
    vec![
        "CREATE OR REPLACE FUNCTION core.payload_time(value text) RETURNS timestamptz LANGUAGE plpgsql IMMUTABLE STRICT AS $$ BEGIN
 IF value !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?([Zz]|[+-][0-9]{2}:[0-9]{2})$' THEN RETURN NULL; END IF;
 RETURN value::timestamptz;
 EXCEPTION WHEN invalid_datetime_format OR datetime_field_overflow THEN RETURN NULL; END $$".to_string(),
        "CREATE OR REPLACE FUNCTION core.query_text(value jsonb) RETURNS text LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$ BEGIN
 IF value='null'::jsonb THEN RETURN NULL; END IF;
 IF jsonb_typeof(value)<>'string' THEN RAISE EXCEPTION 'text() requires a string' USING ERRCODE='22023'; END IF;
 RETURN value #>> '{}'; END $$".to_string(),
        "CREATE OR REPLACE FUNCTION core.class_visible(class text) RETURNS boolean LANGUAGE sql STABLE AS $$
  SELECT class = 'open'
      OR class = ANY (string_to_array(coalesce(current_setting('sinex.grants', true), ''), ','))
$$"
        .to_string(),
        visible_events("e.ts_precision, e.ts_until"),
        VISIBLE_SEARCH_TEXT.into(),
        VISIBLE_EMBEDDING_VECTORS.into(),
        lifecycle::ARCHIVED.into(),
        lifecycle::MATERIAL_STATE.into(),
        status_readings::COVERAGE_VIEW.into(),
        coverage_hours::VIEW.into(),
        status_readings::FUSION_VIEW.into(),
        status_readings::COVERAGE_FIELDS.into(),
        status_readings::FUSION_FIGURE.into(),
    ]
}

fn visible_events(precision: &str) -> String {
    format!(
        "CREATE VIEW core.visible_events AS SELECT
  e.id, e.event_type, e.source, e.run_id, e.material_id, e.record_offset, e.output_index,
  CASE WHEN e.material_id IS NULL THEN {} END AS parents,
  e.ts_orig, e.ts_quality, e.ts_coided, e.ts_persisted, e.commit_seq,
  CASE WHEN core.class_visible(e.class) THEN e.payload
       ELSE jsonb_build_object('withheld', e.class) END AS payload,
  CASE WHEN core.class_visible(e.class) THEN e.equivalence_key END AS equivalence_key,
  e.reading_order, e.record_hash, e.record_state, e.class, e.kind_version, e.validation,
  e.producer_family, e.producer_identity, e.source_version, e.source_fingerprint, {precision}
FROM core.events e",
        parent_blocks::ids("e.id")
    )
}

const VISIBLE_SEARCH_TEXT: &str =
    "CREATE VIEW core.visible_search_text AS SELECT s.event_id, s.text, s.tsv, s.part, s.trigram
FROM core.search_text s JOIN core.events e ON e.id = s.event_id
WHERE core.class_visible(e.class)";

/// A vector is readable when both the embedding event and its target are.
const VISIBLE_EMBEDDING_VECTORS: &str = "CREATE VIEW core.visible_embedding_vectors AS SELECT
  v.embedding_id, v.target_id, v.space, v.dimensions, v.projected, v.coverage, v.reason
FROM core.embedding_vectors v
JOIN core.events e ON e.id = v.embedding_id
JOIN core.events target ON target.id = v.target_id
WHERE core.class_visible(e.class) AND core.class_visible(target.class)";

/// One view per event type with the payload's top-level fields as columns, for
/// read-only SQL (`event_types.<type>`).
fn kind_view(kind: &event_types::RegisteredEventType) -> description::View {
    let schema = (kind.json_schema)();
    let mut columns = vec![
        "e.id".to_string(),
        "e.source".to_string(),
        "e.ts_orig".to_string(),
        "e.ts_quality".to_string(),
        "e.ts_coided".to_string(),
        "e.record_state".to_string(),
    ];
    if let Some(props) = schema.get("properties").and_then(|p| p.as_object()) {
        for field in props.keys() {
            columns.push(format!("e.payload->'{field}' AS {}", quote_ident(field)));
        }
    }
    columns.push("e.kind_version".into());
    columns.push("e.validation".into());
    let name = kind.event_type.replace('.', "_");
    let mut names = vec![
        "id",
        "source",
        "ts_orig",
        "ts_quality",
        "ts_coided",
        "record_state",
    ]
    .into_iter()
    .map(String::from)
    .collect::<Vec<_>>();
    if let Some(props) = schema.get("properties").and_then(|p| p.as_object()) {
        names.extend(props.keys().cloned());
    }
    names.extend(["kind_version".into(), "validation".into()]);
    description::View {
        name: name.clone(),
        columns: names,
        statement: format!(
            "CREATE VIEW event_types.{} AS SELECT {} FROM core.visible_events e WHERE e.event_type='{}' AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)",
            quote_ident(&name),
            columns.join(", "),
            kind.event_type
        ),
    }
}

fn grants() -> Vec<String> {
    let mut out = Vec::new();
    for schema in tables::SCHEMAS {
        out.push(format!(
            "GRANT USAGE ON SCHEMA {schema} TO sinex_writer, sinex_reader"
        ));
        out.push(format!(
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO sinex_writer"
        ));
        out.push(format!(
            "GRANT USAGE ON ALL SEQUENCES IN SCHEMA {schema} TO sinex_writer"
        ));
        // New internal tables stay private until their reader view is declared.
        out.push(format!(
            "REVOKE ALL ON ALL TABLES IN SCHEMA {schema} FROM sinex_reader, PUBLIC"
        ));
    }
    // A table-level REVOKE does not remove an older column-level SELECT grant.
    let schemas = tables::SCHEMAS
        .iter()
        .map(|name| format!("'{name}'"))
        .collect::<Vec<_>>()
        .join(",");
    out.push(format!(r#"DO $reader_columns$ DECLARE relation record; BEGIN
      FOR relation IN SELECT n.nspname,c.relname,string_agg(quote_ident(a.attname),', ' ORDER BY a.attnum) AS columns
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped AND a.attacl IS NOT NULL
        WHERE n.nspname=ANY(ARRAY[{schemas}]::text[]) AND c.relkind IN ('r','p','v','m','f')
        GROUP BY n.nspname,c.relname
      LOOP EXECUTE format('REVOKE SELECT (%s) ON %I.%I FROM sinex_reader, PUBLIC',relation.columns,relation.nspname,relation.relname); END LOOP;
    END $reader_columns$"#));
    out.push("GRANT SELECT ON ALL TABLES IN SCHEMA event_types TO sinex_reader".into());
    for relations in [
        &[
            "registry.sources",
            "registry.derivations",
            "registry.event_types",
            "registry.kind_prefixes",
            "registry.source_declarations",
        ][..],
        &[
            "core.visible_events",
            "core.visible_search_text",
            "core.visible_embedding_vectors",
            "core.visible_coverage_hours",
            "core.counters",
            "core.source_counts",
        ][..],
    ] {
        out.push(format!(
            "GRANT SELECT ON {} TO sinex_reader",
            relations.join(", ")
        ));
    }
    out
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Check that the installed static declaration belongs to this serving build.
pub async fn require_current(connection: &mut PgConnection) -> Result<(), Error> {
    let Some(installed) = installed_schema(connection).await? else {
        return Err(Error::Uninitialized);
    };
    installed.require_current(connection).await
}

struct Installed {
    version: i32,
    identity: Option<String>,
}

impl Installed {
    async fn require_current(self, connection: &mut PgConnection) -> Result<(), Error> {
        match self.version {
            VERSION => {
                if self.identity.as_deref() != Some(declaration_identity()) {
                    return Err(Error::DeclarationMismatch);
                }
                require_read_boundary(connection).await
            }
            found if upgradable(found) => Err(Error::UpgradeNeeded { found }),
            found => Err(Error::Version { found }),
        }
    }
}

async fn installed_schema(connection: &mut PgConnection) -> Result<Option<Installed>, Error> {
    let has_version_table: bool =
        sqlx::query_scalar("SELECT to_regclass('sinex_schema.applied') IS NOT NULL")
            .fetch_one(&mut *connection)
            .await?;
    if has_version_table {
        // The predecessor ledger has no declaration hash. Its version can
        // still be identified for an explicit upgrade.
        let installed: Option<(i32, Option<String>)> = sqlx::query_as(
            "SELECT version, to_jsonb(a)->>'declaration_hash' FROM sinex_schema.applied a
             ORDER BY version DESC LIMIT 1",
        )
        .fetch_optional(&mut *connection)
        .await?;
        return installed
            .map(|(version, identity)| Some(Installed { version, identity }))
            .ok_or(Error::Unversioned);
    }
    let has_objects: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname::text = ANY($1))",
    )
    .bind(tables::SCHEMAS)
    .fetch_one(connection)
    .await?;
    if has_objects {
        Err(Error::Unversioned)
    } else {
        Ok(None)
    }
}

/// Whether this build has the forward steps from `found` to [`VERSION`].
fn upgradable(found: i32) -> bool {
    (upgrades::LANDED_VERSION..VERSION).contains(&found)
}

/// Create or upgrade the static schema in one exclusive transaction.
pub async fn apply(connection: &mut PgConnection) -> Result<Applied, Error> {
    apply_with_kind_prefixes(connection, &kinds::KindPrefixes::default()).await
}

/// Create or upgrade with explicitly configured kind prefixes.
pub async fn apply_with_kind_prefixes(
    connection: &mut PgConnection,
    kind_prefixes: &kinds::KindPrefixes,
) -> Result<Applied, Error> {
    install(connection, kind_prefixes, true).await
}

/// The startup entry point checks an existing schema without a writer claim.
/// An empty database delegates creation to the installer, which rechecks
/// under its claim and can never advance an older version from here.
pub async fn initialize(
    connection: &mut PgConnection,
    kind_prefixes: &kinds::KindPrefixes,
) -> Result<Applied, Error> {
    match installed_schema(connection).await? {
        Some(installed) => check_installed(connection, installed, kind_prefixes).await,
        None => install(connection, kind_prefixes, false).await,
    }
}

async fn check_installed(
    connection: &mut PgConnection,
    installed: Installed,
    kind_prefixes: &kinds::KindPrefixes,
) -> Result<Applied, Error> {
    installed.require_current(connection).await?;
    kinds::require_configured_prefixes(connection, kind_prefixes).await?;
    Ok(Applied::Current { version: VERSION })
}

async fn install(
    connection: &mut PgConnection,
    kind_prefixes: &kinds::KindPrefixes,
    upgrade_allowed: bool,
) -> Result<Applied, Error> {
    let mut tx = connection.begin().await?;
    let applied = async {
        // The version read must take its snapshot after the writer claim,
        // even when the connecting role defaults to repeatable read.
        tx.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .await?;
        let free: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
            .bind(WRITER_LOCK)
            .fetch_one(&mut *tx)
            .await?;
        if !free {
            return Err(Error::WriterRunning);
        }
        match installed_schema(&mut tx).await? {
            None => {
                create_schema(&mut tx, kind_prefixes).await?;
                Ok(Applied::Created { version: VERSION })
            }
            Some(installed) if upgrade_allowed && upgradable(installed.version) => {
                let from = installed.version;
                read_boundary::require_context(&mut tx).await?;
                run_steps(&mut tx, from, upgrades::STEPS).await?;
                description::Description::current()
                    .install(&mut tx, kind_prefixes)
                    .await?;
                record_declaration_identity(&mut tx).await?;
                Ok(Applied::Upgraded { from, to: VERSION })
            }
            Some(installed) => {
                installed.require_current(&mut tx).await?;
                kinds::require_bundled(&mut tx).await?;
                if upgrade_allowed {
                    // Only an explicit install holding the writer claim may
                    // reserve a new namespace on a current database.
                    kind_prefixes.install(&mut tx).await?;
                } else {
                    kinds::require_configured_prefixes(&mut tx, kind_prefixes).await?;
                }
                Ok(Applied::Current { version: VERSION })
            }
        }
    }
    .await;
    match applied {
        Ok(result) => {
            tx.commit().await?;
            Ok(result)
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}

/// Run `steps`, the steps after the landed version, from version `from`,
/// recording each version reached.
async fn run_steps(
    connection: &mut PgConnection,
    from: i32,
    steps: &[upgrades::Step],
) -> Result<(), Error> {
    let start = usize::try_from(from - upgrades::LANDED_VERSION)
        .expect("an upgrade starts at or after the landed version");
    for (version, step) in (from..).zip(&steps[start..]) {
        step.run(connection).await?;
        sqlx::query("INSERT INTO sinex_schema.applied (version) VALUES ($1)")
            .bind(version + 1)
            .execute(&mut *connection)
            .await?;
    }
    Ok(())
}

async fn record_declaration_identity(connection: &mut PgConnection) -> Result<(), Error> {
    sqlx::query("UPDATE sinex_schema.applied SET declaration_hash = $1 WHERE version = $2")
        .bind(declaration_identity())
        .bind(VERSION)
        .execute(connection)
        .await?;
    Ok(())
}

async fn apply_views(
    connection: &mut PgConnection,
    description: &description::Description,
) -> Result<(), Error> {
    for statement in &description.visibility {
        connection
            .execute(
                statement
                    .replacen("CREATE VIEW", "CREATE OR REPLACE VIEW", 1)
                    .as_str(),
            )
            .await?;
    }
    for view in &description.views {
        let name = &view.name;
        let existing: Vec<String> = sqlx::query_scalar("SELECT column_name FROM information_schema.columns WHERE table_schema='event_types' AND table_name=$1 ORDER BY ordinal_position")
            .bind(name).fetch_all(&mut *connection).await?;
        let expected = &view.columns;
        let mut grants: Vec<(String, String, String)> = vec![];
        let mut owner: Option<String> = None;
        if !expected.starts_with(&existing) {
            owner = sqlx::query_scalar(
                "SELECT viewowner FROM pg_views WHERE schemaname='event_types' AND viewname=$1",
            )
            .bind(name)
            .fetch_optional(&mut *connection)
            .await?;
            grants = sqlx::query_as("SELECT grantee, privilege_type, is_grantable FROM information_schema.role_table_grants WHERE table_schema='event_types' AND table_name=$1")
                .bind(name).fetch_all(&mut *connection).await?;
            // DROP refuses an outside dependency and names it; no CASCADE.
            connection
                .execute(format!("DROP VIEW event_types.{}", quote_ident(name)).as_str())
                .await?;
        }
        connection
            .execute(
                view.statement
                    .replacen("CREATE VIEW", "CREATE OR REPLACE VIEW", 1)
                    .as_str(),
            )
            .await?;
        if let Some(owner) = owner {
            connection
                .execute(
                    format!(
                        "ALTER VIEW event_types.{} OWNER TO {}",
                        quote_ident(name),
                        quote_ident(&owner)
                    )
                    .as_str(),
                )
                .await?;
        }
        for (role, privilege, grantable) in grants {
            let role = if role == "PUBLIC" {
                role
            } else {
                quote_ident(&role)
            };
            connection
                .execute(
                    format!(
                        "GRANT {privilege} ON event_types.{} TO {role}{}",
                        quote_ident(name),
                        if grantable == "YES" {
                            " WITH GRANT OPTION"
                        } else {
                            ""
                        }
                    )
                    .as_str(),
                )
                .await?;
        }
    }
    for statement in grants() {
        connection.execute(statement.as_str()).await?;
    }
    require_read_boundary(connection).await?;
    Ok(())
}

async fn create_schema(
    connection: &mut PgConnection,
    kind_prefixes: &kinds::KindPrefixes,
) -> Result<(), Error> {
    let description = description::Description::current();
    let mut statements = privileged();
    statements.extend(
        tables::SCHEMAS
            .iter()
            .map(|schema| format!("CREATE SCHEMA {schema}")),
    );
    statements.push(APPLIED_TABLE.into());
    statements.extend(description.tables.clone());
    statements.extend(description.after_tables.clone());
    for statement in statements {
        connection
            .execute(statement.as_str())
            .await
            .map_err(|e| sqlx::Error::Protocol(format!("{e}\nin statement: {statement}")))?;
    }
    sqlx::query("INSERT INTO sinex_schema.applied (version) VALUES ($1)")
        .bind(VERSION)
        .execute(&mut *connection)
        .await?;
    description.install(connection, kind_prefixes).await?;
    record_declaration_identity(connection).await
}

/// The PostgreSQL schemas Sinex owns, in creation order.
pub fn schemas() -> &'static [&'static str] {
    tables::SCHEMAS
}

/// A comparable description of the database's tables, columns, constraints and
/// indexes in Sinex's schemas.
pub async fn catalog(connection: &mut PgConnection) -> Result<Vec<String>, Error> {
    let schemas: Vec<String> = tables::SCHEMAS.iter().map(|s| s.to_string()).collect();
    let mut rows: Vec<String> = sqlx::query_scalar(
        "SELECT table_schema||'.'||table_name||'.'||column_name||' '||
         row_number() OVER (PARTITION BY table_schema, table_name ORDER BY ordinal_position)||' '||
         data_type||' '||is_nullable||' '||coalesce(column_default,'')||' generated='||
         coalesce(generation_expression,'')||' identity='||is_identity||':'||coalesce(identity_generation,'')
         FROM information_schema.columns WHERE table_schema = ANY($1)",
    )
    .bind(&schemas)
    .fetch_all(&mut *connection)
    .await?;
    rows.extend(
        sqlx::query_scalar::<_, String>(
            "SELECT n.nspname||'.'||c.conname||' '||pg_get_constraintdef(c.oid) FROM pg_constraint c JOIN pg_namespace n ON n.oid=c.connamespace WHERE n.nspname = ANY($1)",
        )
        .bind(&schemas)
        .fetch_all(&mut *connection)
        .await?,
    );
    rows.extend(
        sqlx::query_scalar::<_, String>(
            "SELECT schemaname||'.'||indexname||' '||indexdef FROM pg_indexes WHERE schemaname = ANY($1)",
        )
        .bind(&schemas)
        .fetch_all(&mut *connection)
        .await?,
    );
    for query in [
        "SELECT schemaname||'.'||viewname||' '||definition FROM pg_views WHERE schemaname=ANY($1)",
        "SELECT n.nspname||'.'||p.proname||' '||pg_get_functiondef(p.oid) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=ANY($1) AND p.prokind='f'",
        "SELECT n.nspname||'.'||c.relname||'.'||t.tgname||' '||t.tgenabled::text||' '||pg_get_triggerdef(t.oid) FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=ANY($1) AND NOT t.tgisinternal",
        "SELECT 'dimension '||to_jsonb(d)::text FROM timescaledb_information.dimensions d WHERE hypertable_schema=ANY($1)",
    ] {
        rows.extend(
            sqlx::query_scalar::<_, String>(query)
                .bind(&schemas)
                .fetch_all(&mut *connection)
                .await?,
        );
    }
    rows.sort();
    Ok(rows)
}

#[cfg(test)]
mod tests;
