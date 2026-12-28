//! The maintained answers of stored recipe questions. The keyed product
//! derivation runs the recipes of `sinex-analysis`; read surfaces retrieve the
//! admitted answer and its selected coverage instead of computing.
use crate::{Error, Result};
use serde_json::{Value, json};
use sinex_analysis::finding::Finding;
use sqlx::PgConnection;

/// A recipe's stored answer, with the commit position it was read at.
pub(crate) struct RecipeRun {
    pub definition: Value,
    pub citation: Option<String>,
    pub producer_versions: Option<Value>,
    pub tables: Value,
    pub findings: Vec<Finding>,
    pub as_of: i64,
}

/// The maintained answer to an admitted recipe request.
pub(crate) async fn answer(conn: &mut PgConnection, request: &str) -> Result<RecipeRun> {
    let payload = super::access::find(conn, "recipe.answer", request)
        .await?
        .ok_or_else(|| {
            Error::not_built("analysis answer is not materialized; submit its request first")
        })?;
    Ok(RecipeRun {
        definition: json!({"recipe_version":payload["recipe_version"],"method_versions":payload["method_versions"],"parameters":payload["parameters"],"day_setting":payload["day_setting"],"coverage_hash":payload["coverage_hash"]}),
        citation: payload["_citation"].as_str().map(str::to_owned),
        producer_versions: payload.get("producer_versions").cloned(),
        tables: payload["tables"].clone(),
        findings: serde_json::from_value(payload["findings"].clone())?,
        as_of: payload["read_as"]
            .as_i64()
            .ok_or_else(|| Error::internal("stored answer has no selected read context"))?,
    })
}
