//! Registration is serialized with the writer and preserves every definition.
use crate::Error;
use serde_json::{Value, json};
use sinex_model::kinds::{Definition, KeyRule, Normalization, RemovedRule, TimeRule};
use sinex_model::{DbCheck, KindDeclaration, KindRef};
use sqlx::PgConnection;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock};

#[derive(Clone, Debug, Default)]
pub struct KindPrefixes {
    prefixes: BTreeMap<String, String>,
}

impl KindPrefixes {
    /// Both schema commands accept a single namespace component and a producer family.
    pub fn add_mapping(&mut self, mapping: &str) -> Result<(), String> {
        let (prefix, producer) = mapping
            .split_once('=')
            .ok_or("--kind-prefix needs PREFIX=PRODUCER")?;
        if !valid_component(prefix) || !valid_component(producer) {
            return Err("invalid kind prefix or producer".into());
        }
        if self
            .prefixes
            .get(prefix)
            .is_some_and(|owner| owner != producer)
        {
            return Err(format!("conflicting owners for kind prefix {prefix}"));
        }
        self.prefixes.insert(prefix.into(), producer.into());
        Ok(())
    }

    pub(crate) async fn install(&self, conn: &mut PgConnection) -> Result<(), Error> {
        for (name, producer) in &self.prefixes {
            prefix(conn, name, producer).await?;
        }
        Ok(())
    }
}

fn valid_component(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_' || c == b'-')
}

fn invalid(reason: impl Into<String>) -> Error {
    Error::Declaration(reason.into())
}

/// Resolve the outside kinds consumed by a derivation in its input snapshot.
pub async fn outside_classes(
    conn: &mut PgConnection,
    names: &[&str],
) -> Result<BTreeMap<KindRef, sinex_model::event_types::RecallClass>, Error> {
    let rows = sqlx::query_as::<_,(String,i64,String)>("SELECT name,version,recall_class FROM registry.event_types WHERE name=ANY($1) AND recall_class IS NOT NULL")
        .bind(names).fetch_all(conn).await?;
    rows.into_iter()
        .map(|(name, version, class)| {
            let version = u64::try_from(version)
                .map_err(|error| invalid(format!("invalid version for {name}: {error}")))?;
            let role = sinex_model::event_types::RecallClass::from_db(&class)
                .ok_or_else(|| invalid(format!("invalid recall class {class} for {name}")))?;
            Ok((KindRef { name, version }, role))
        })
        .collect()
}

pub async fn load(
    conn: &mut PgConnection,
    refs: &[KindRef],
) -> Result<BTreeMap<KindRef, KindDeclaration>, Error> {
    Ok(definitions(conn, Some(refs))
        .await?
        .into_iter()
        .map(Definition::into_body)
        .map(|d| (d.kind.clone(), d))
        .collect())
}

pub async fn all(conn: &mut PgConnection) -> Result<BTreeMap<KindRef, KindDeclaration>, Error> {
    Ok(definitions(conn, None)
        .await?
        .into_iter()
        .map(Definition::into_body)
        .map(|d| (d.kind.clone(), d))
        .collect())
}

/// Read each selected definition and its verified identity together. None
/// selects the entire registry, including declarations unknown to this build.
pub async fn definitions(
    conn: &mut PgConnection,
    refs: Option<&[KindRef]>,
) -> Result<Vec<Definition>, Error> {
    let rows = stored(conn, refs).await?;
    rows.into_iter()
        .map(|(sqlx::types::Json(d), hash)| {
            let definition = Definition::new(d);
            if definition.hash() != hash {
                let d = definition.body();
                return Err(invalid(format!(
                    "definition_conflict: stored hash of {} version {} differs",
                    d.kind.name, d.kind.version
                )));
            }
            Ok(definition)
        })
        .collect()
}

async fn stored(
    conn: &mut PgConnection,
    refs: Option<&[KindRef]>,
) -> Result<Vec<(sqlx::types::Json<KindDeclaration>, String)>, Error> {
    const SELECT: &str = "SELECT json_build_object('kind', json_build_object('name', e.name, 'version', e.version),
          'recall_class', e.recall_class, 'declaring_producer', e.declaring_producer, 'payload_schema', e.payload_schema,
          'normalization', e.normalization, 'key_rule', e.key_rule, 'replace_rule', e.replace_rule,
          'time_rule', e.time_rule, 'field_hints', e.field_hints, 'removed_rule', e.removed_rule,
          'keep_known', e.keep_known, 'owned_blobs', e.owned_blobs, 'search', e.search), e.definition_hash
         FROM registry.event_types e";
    let rows = if let Some(refs) = refs {
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        // A caller may name the same kind once per event.
        let refs = refs.iter().collect::<BTreeSet<_>>();
        let names: Vec<_> = refs.iter().map(|r| r.name.as_str()).collect();
        let versions: Vec<_> = refs
            .iter()
            .map(|r| r.database_version())
            .collect::<Result<_, _>>()
            .map_err(invalid)?;
        sqlx::query_as(&format!(
            "{SELECT} JOIN unnest($1::text[], $2::bigint[]) r(name, version)
           ON e.name=r.name AND e.version=r.version"
        ))
        .bind(&names)
        .bind(&versions)
        .fetch_all(conn)
        .await?
    } else {
        sqlx::query_as(SELECT).fetch_all(conn).await?
    };
    Ok(rows)
}

/// Schema 95 changes only the identity column. Validate the existing
/// attestation before replacing it. The table lock and trigger change are
/// held by the schema transaction, including on failure.
pub(crate) async fn upgrade_hashes(conn: &mut PgConnection) -> Result<(), Error> {
    rewrite_hashes(
        conn,
        KindDeclaration::definition_hash,
        KindDeclaration::document_hash,
    )
    .await
}

pub(crate) async fn rewrite_hashes(
    conn: &mut PgConnection,
    target: fn(&KindDeclaration) -> String,
    previous: fn(&KindDeclaration) -> String,
) -> Result<(), Error> {
    sqlx::query("LOCK TABLE registry.event_types IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *conn)
        .await?;
    let mut names = Vec::new();
    let mut versions = Vec::new();
    let mut hashes = Vec::new();
    for (sqlx::types::Json(kind), stored_hash) in stored(conn, None).await? {
        let hash = target(&kind);
        if stored_hash == hash {
            continue;
        }
        if stored_hash != previous(&kind) {
            return Err(invalid(format!(
                "definition_conflict: stored hash of {} version {} differs before upgrade",
                kind.kind.name, kind.kind.version
            )));
        }
        versions.push(kind.kind.database_version().map_err(invalid)?);
        names.push(kind.kind.name);
        hashes.push(hash);
    }
    if !names.is_empty() {
        sqlx::query("ALTER TABLE registry.event_types DISABLE TRIGGER keep_definition")
            .execute(&mut *conn)
            .await?;
        sqlx::query(
            "UPDATE registry.event_types e SET definition_hash=r.hash
            FROM unnest($1::text[], $2::bigint[], $3::text[]) r(name,version,hash)
            WHERE (e.name,e.version)=(r.name,r.version)",
        )
        .bind(names)
        .bind(versions)
        .bind(hashes)
        .execute(&mut *conn)
        .await?;
        sqlx::query("ALTER TABLE registry.event_types ENABLE TRIGGER keep_definition")
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

async fn installed_prefix(conn: &mut PgConnection, name: &str) -> Result<Option<String>, Error> {
    Ok(
        sqlx::query_scalar("SELECT declaring_producer FROM registry.kind_prefixes WHERE prefix=$1")
            .bind(name)
            .fetch_optional(conn)
            .await?,
    )
}

fn verify_prefix(name: &str, producer: &str, found: &str) -> Result<(), Error> {
    if found != producer {
        return Err(invalid(format!(
            "definition_conflict: prefix {name} belongs to {found}, requested {producer}"
        )));
    }
    Ok(())
}

async fn prefix(conn: &mut PgConnection, name: &str, producer: &str) -> Result<(), Error> {
    if let Some(found) = installed_prefix(conn, name).await? {
        return verify_prefix(name, producer, &found);
    }
    sqlx::query("INSERT INTO registry.kind_prefixes (prefix, declaring_producer) VALUES ($1,$2)")
        .bind(name)
        .bind(producer)
        .execute(conn)
        .await?;
    Ok(())
}

pub(crate) async fn require_configured_prefixes(
    conn: &mut PgConnection,
    configured: &KindPrefixes,
) -> Result<(), Error> {
    for (name, producer) in &configured.prefixes {
        let found = installed_prefix(conn, name).await?.ok_or_else(|| {
            invalid(format!(
                "definition_conflict: configured prefix {name} is not installed"
            ))
        })?;
        verify_prefix(name, producer, &found)?;
    }
    Ok(())
}

fn prefix_from_name(name: &str) -> Result<&str, String> {
    let (prefix, _) = name
        .split_once('.')
        .ok_or("kind name needs a producer prefix")?;
    if !name.split('.').all(valid_component) {
        return Err("invalid kind name".into());
    }
    Ok(prefix)
}

pub async fn check_namespace(
    conn: &mut PgConnection,
    name: &str,
    producer: &str,
) -> Result<(), Error> {
    let prefix_name = prefix_from_name(name).map_err(invalid)?;
    let owner = installed_prefix(conn, prefix_name).await?;
    // Bundled namespaces are installed internally, never through an outside
    // declaration carrying the built-in family name.
    if owner.as_deref().unwrap_or(prefix_name) != producer
        || (producer == "sinex" && prefix_name != producer)
    {
        return Err(invalid(format!(
            "namespace_refused: {producer} cannot declare {name}"
        )));
    }
    Ok(())
}

/// Called within the writer's transaction. The entire frame is checked before
/// inserting definitions or claiming an unclaimed prefix.
pub async fn register(
    conn: &mut PgConnection,
    producer: &str,
    declarations: &[KindDeclaration],
) -> Result<Vec<(KindRef, String)>, Error> {
    for d in declarations {
        check_namespace(conn, &d.kind.name, producer).await?;
        if d.recall_class.is_none() {
            return Err(invalid("outside kind must declare a recall class"));
        }
        if d.normalization != Normalization::Json {
            return Err(invalid("only bundled declarations use Rust validators"));
        }
        if d.key_rule.is_none() {
            return Err(invalid(
                "historical declarations cannot be registered by producers",
            ));
        }
    }
    register_checked(conn, producer, declarations).await
}

async fn register_checked(
    conn: &mut PgConnection,
    producer: &str,
    declarations: &[KindDeclaration],
) -> Result<Vec<(KindRef, String)>, Error> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(crate::WRITER_LOCK)
        .execute(&mut *conn)
        .await?;
    let mut checked: BTreeMap<KindRef, &KindDeclaration> = BTreeMap::new();
    for d in declarations {
        d.kind.database_version().map_err(invalid)?;
        if d.declaring_producer != producer {
            return Err(invalid("declaring producer differs from ingress producer"));
        }

        check(d).map_err(invalid)?;
        if let Some(prior) = checked.insert(d.kind.clone(), d)
            && !prior.same_contract(d)
        {
            return Err(invalid(format!(
                "definition_conflict: {} version {}",
                d.kind.name, d.kind.version
            )));
        }
    }
    let refs: Vec<_> = checked.keys().cloned().collect();
    let saved = load(conn, &refs).await?;
    for (reference, d) in &checked {
        if let Some(prior) = saved.get(reference)
            && !prior.same_contract(d)
        {
            return Err(invalid(format!(
                "definition_conflict: {} version {}",
                reference.name, reference.version
            )));
        }
        let declaring: Option<String> = sqlx::query_scalar(
            "SELECT declaring_producer FROM registry.event_types WHERE name=$1 LIMIT 1",
        )
        .bind(&reference.name)
        .fetch_optional(&mut *conn)
        .await?;
        if declaring
            .as_deref()
            .is_some_and(|declaring| declaring != producer)
        {
            return Err(invalid(format!(
                "definition_conflict: {} declaring producer",
                reference.name
            )));
        }
    }
    for d in checked.values() {
        if producer != "sinex" {
            prefix(
                conn,
                d.kind.name.split_once('.').expect("checked prefix").0,
                producer,
            )
            .await?;
        }
        if saved.contains_key(&d.kind) {
            continue;
        }
        sqlx::query("INSERT INTO registry.event_types (name, version, declaring_producer, payload_schema, normalization,
          key_rule, replace_rule, time_rule, field_hints, removed_rule, keep_known, owned_blobs, search, definition_hash, recall_class)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)")
            .bind(&d.kind.name).bind(d.kind.database_version().map_err(invalid)?)
            .bind(&d.declaring_producer).bind(&d.payload_schema)
            .bind(d.normalization.as_db())
            .bind(json!(d.key_rule)).bind(d.replace_rule.map(|r| r.as_db())).bind(json!(d.time_rule))
            .bind(json!(d.field_hints)).bind(json!(d.removed_rule)).bind(&d.keep_known)
            .bind(json!(d.owned_blobs)).bind(d.search.as_db()).bind(d.definition_hash()).bind(d.recall_class.map(|c|c.as_db())).execute(&mut *conn).await?;
    }
    Ok(declarations
        .iter()
        .map(|d| (d.kind.clone(), d.definition_hash()))
        .collect())
}

pub(crate) async fn install(
    conn: &mut PgConnection,
    kind_prefixes: &KindPrefixes,
    declarations: &[KindDeclaration],
) -> Result<(), Error> {
    for declaration in declarations {
        let p = declaration
            .kind
            .name
            .split_once('.')
            .expect("bundled name")
            .0;
        prefix(conn, p, "sinex").await?;
    }
    kind_prefixes.install(conn).await?;
    register_checked(conn, "sinex", declarations).await?;
    Ok(())
}

fn key_fields<'a>(rule: &'a KeyRule, fields: &mut Vec<&'a str>) -> Result<(), String> {
    match rule {
        KeyRule::Location => {}
        KeyRule::Fields { fields: keys } => {
            if keys.is_empty() {
                return Err("field key is empty".into());
            }
            fields.extend(keys.iter().map(String::as_str));
        }
        KeyRule::WhenPresent {
            field,
            fields: keys,
        } => {
            if keys.is_empty() {
                return Err("field key is empty".into());
            }
            fields.push(field);
            fields.extend(keys.iter().map(String::as_str));
        }
        KeyRule::WhenNonempty {
            field,
            then,
            otherwise,
            ..
        }
        | KeyRule::WhenEqual {
            field,
            then,
            otherwise,
            ..
        } => {
            fields.push(field);
            key_fields(then, fields)?;
            key_fields(otherwise, fields)?;
        }
    }
    Ok(())
}

pub fn check(d: &KindDeclaration) -> Result<(), String> {
    let mut hints = std::collections::BTreeSet::new();
    for hint in &d.field_hints {
        if !hint.field.starts_with('/') || !hints.insert(&hint.field) {
            return Err("field hints need distinct JSON Pointers".into());
        }
        let mut bytes = hint.field.bytes();
        while let Some(byte) = bytes.next() {
            if byte == b'~' && !matches!(bytes.next(), Some(b'0' | b'1')) {
                return Err("invalid JSON Pointer in field hint".into());
            }
        }
    }
    if d.key_rule.is_none()
        || d.replace_rule.is_none()
        || d.time_rule.is_none()
        || d.removed_rule.is_none()
    {
        let mut historical = KindDeclaration::historical(d.kind.name.clone());
        historical.declaring_producer = d.declaring_producer.clone();
        historical.search = d.search;
        if *d == historical {
            return Ok(());
        }
        return Err("declaration is missing rules".into());
    }
    prefix_from_name(&d.kind.name)?;
    let mut fields: Vec<&str> = Vec::new();
    key_fields(d.key_rule.as_ref().expect("checked"), &mut fields)?;
    if let Some(TimeRule::FirstPresent {
        fields: times,
        quality,
    }) = &d.time_rule
    {
        if times.is_empty() || *quality == sinex_model::TimeQuality::Unknown {
            return Err("time rule needs fields and quality".into());
        }
        fields.extend(times.iter().map(String::as_str));
    }
    if let Some(
        TimeRule::InstantEvidence {
            field,
            evidence_field,
        }
        | TimeRule::Inherited {
            field,
            evidence_field,
        },
    ) = &d.time_rule
    {
        fields.push(field);
        fields.push(evidence_field);
    }
    if let Some(RemovedRule::WhenPresent { field } | RemovedRule::WhenTrue { field }) =
        &d.removed_rule
    {
        fields.push(field);
    }
    fields.extend(d.keep_known.iter().map(String::as_str));
    for b in &d.owned_blobs {
        fields.push(&b.field);
        fields.push(&b.size);
        if let Some(w) = &b.when {
            fields.push(w);
        }
    }
    if fields.iter().any(|field| field.is_empty()) {
        return Err("empty rule field".into());
    }
    if let Some(schema) = &d.payload_schema {
        let properties = declared_fields(schema, schema, &mut std::collections::BTreeSet::new());
        if properties.contains(sinex_model::kinds::WITHHELD) {
            return Err(format!(
                "payload field {} is reserved for withheld readings",
                sinex_model::kinds::WITHHELD
            ));
        }
        for hint in &d.field_hints {
            let root_field = hint.field[1..]
                .split('/')
                .next()
                .expect("pointer has a field")
                .replace("~1", "/")
                .replace("~0", "~");
            if !properties.contains(&root_field) {
                return Err(format!(
                    "hint field {} is absent from the schema",
                    hint.field
                ));
            }
        }
        if let Some(field) = fields.iter().find(|field| !properties.contains(**field)) {
            return Err(format!("rule field {field} is absent from the schema"));
        }
        if d.normalization == Normalization::Json {
            validator(d)?;
        }
    }
    Ok(())
}

fn declared_fields(
    schema: &Value,
    root: &Value,
    active: &mut std::collections::BTreeSet<String>,
) -> std::collections::BTreeSet<String> {
    let mut fields: std::collections::BTreeSet<String> = schema
        .get("properties")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|p| p.keys().cloned())
        .collect();
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str)
        && active.insert(reference.into())
    {
        if let Some(target) = reference.strip_prefix('#').and_then(|r| root.pointer(r)) {
            fields.extend(declared_fields(target, root, active));
        }
        active.remove(reference);
    }
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(branches) = schema.get(key).and_then(Value::as_array) {
            for branch in branches {
                fields.extend(declared_fields(branch, root, active));
            }
        }
    }
    fields
}

pub fn validator(d: &KindDeclaration) -> Result<Option<Arc<jsonschema::Validator>>, String> {
    let Some(schema) = &d.payload_schema else {
        return Ok(None);
    };
    if d.normalization == Normalization::Rust {
        return Ok(None);
    }
    fn local_refs(v: &Value) -> bool {
        match v {
            Value::Object(o) => o.iter().all(|(k, v)| {
                if k == "$ref" || k == "$dynamicRef" {
                    v.as_str().is_some_and(|s| s.starts_with('#'))
                } else if k == "$id" {
                    false
                } else {
                    local_refs(v)
                }
            }),
            Value::Array(a) => a.iter().all(local_refs),
            _ => true,
        }
    }
    if !local_refs(schema) {
        return Err("schemas may use local references only".into());
    }
    static CACHE: OnceLock<Mutex<HashMap<String, Arc<jsonschema::Validator>>>> = OnceLock::new();
    let mut cache = CACHE
        .get_or_init(Default::default)
        .lock()
        .map_err(|e| format!("validator cache unavailable: {e}"))?;
    // A proposed document still has to compile, including any constraints
    // on the form of its annotations. Only reuse that exact validator.
    let hash = d.document_hash();
    if let Some(v) = cache.get(&hash) {
        return Ok(Some(v.clone()));
    }
    let v = Arc::new(
        jsonschema::options()
            .with_draft(jsonschema::Draft::Draft202012)
            .should_validate_formats(true)
            .build(schema)
            .map_err(|e| format!("invalid schema at {}", e.instance_path()))?,
    );
    cache.insert(hash, v.clone());
    Ok(Some(v))
}

/// Writer startup reads the installed description; only schema apply writes it.
pub async fn require_bundled(conn: &mut PgConnection) -> Result<(), Error> {
    // Only the kinds are compared; building the whole schema description
    // here would cost every writer start its tables and views as well.
    let expected = sinex_model::event_types::declarations();
    let references: Vec<_> = expected
        .iter()
        .map(|declaration| declaration.kind.clone())
        .collect();
    let saved = load(conn, &references).await?;
    for declaration in expected {
        if !saved
            .get(&declaration.kind)
            .is_some_and(|prior| prior.same_contract(declaration))
        {
            return Err(invalid(format!(
                "definition_conflict: {} version {}; apply this build's schema before starting the writer",
                declaration.kind.name, declaration.kind.version
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
