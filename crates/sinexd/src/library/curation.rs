//! Curation requests, views, and curation imported from other applications'
//! sidecar files. A request's acts are planned into curation records against
//! one snapshot (`sinex_library::plan`), stored as the request's material,
//! and admitted only while the plan's reads still hold.
use super::{Library, R, Receipt, Stored, VIA_API};
use crate::Error;
use crate::writer::{Priority, RequestStep, StepRequest};
use serde_json::{Value, json};
use sinex_library::curation::Snapshot;
use sinex_library::plan::{self, Caller, Draft, Key, Outcome, PlanError, Planned};
use sinex_library::{import, items, reads};
use sinex_model::event_types::library::{
    Act, CurationKind, Item, LibraryRecord, Target, ValueOrigin, View,
};
use sinex_model::planned_read::{PlannedRead, Test};
use sinex_model::{EventPayload, Timestamp};
use sinex_sources::sources::library as library_source;
use sqlx::{Connection, PgConnection};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Imported values planned and admitted per request; an import continues
/// over as many requests as it needs.
const IMPORT_REQUEST_RECORDS: usize = 2000;
const STALE_PLAN: &str = "the state this curation request was planned on changed";

pub(super) fn unchanged_since(read: PlannedRead) -> crate::writer::Precondition {
    let check = crate::writer::unchanged_since(read, None);
    Arc::new(move |conn, batch| {
        let result = check(conn, batch);
        Box::pin(async move {
            result.await.map_err(|error| match error {
                // The writer checks all changes, including evidence outside the caller's grants.
                crate::writer::WriteError::Stale(_) => {
                    crate::writer::WriteError::Stale(STALE_PLAN.into())
                }
                other => other,
            })
        })
    })
}

/// Request IDs name the records a request writes, so they are one namespace
/// whoever sends them.
const REQUESTS: &str = "library.curation";

/// A request's content is kept as its digest: what a deleted note said must
/// not stay behind in the log of requests.
fn arguments(digest: &str) -> Value {
    json!({ "operation": "library-curate", "digest": digest })
}

/// The answer to a request already committed under this ID: what it wrote
/// then, and where each of its records is now as this caller may know it.
async fn committed(
    conn: &mut PgConnection,
    id: &str,
    actor: &str,
    digest: &str,
) -> R<Option<Value>> {
    let request = sinex_store::requests::Request {
        caller: REQUESTS,
        id,
        actor,
        arguments: &arguments(digest),
    };
    let accepted = sinex_store::requests::lookup(conn, &request).await?;
    let Some(step) = accepted.as_ref().and_then(|accepted| accepted.step(0)) else {
        return Ok(None);
    };
    let step: sinex_store::requests::CommittedStep = serde_json::from_value(step.clone())?;
    let mut reply = step.reply;
    let mut states = sinex_store::live::states(
        conn,
        &step.admitted_ids.iter().map(|id| id.0).collect::<Vec<_>>(),
    )
    .await?;
    // A replay archives a record's first reading, not the record.
    let mut snapshot = Snapshot::new();
    snapshot
        .load_where(conn, &["request"], &[id.to_owned()])
        .await?;
    let live: Vec<String> = snapshot.records().keys().map(ToString::to_string).collect();
    let written = reply["written"]
        .as_array_mut()
        .ok_or_else(|| Error::internal("a curation receipt names no records"))?;
    for (record, state) in written.iter_mut().zip(&mut states) {
        let revision = record["record"].as_str().unwrap_or_default().to_owned();
        if live.contains(&revision) {
            *state = "live".into();
        } else if *state == "withheld" {
            *record = json!({ "record": revision });
        }
    }
    reply["repeat"] = true.into();
    reply["states"] = json!(states);
    Ok(Some(reply))
}

type SidecarFile = (PathBuf, String, Vec<import::Sidecar>);

struct MatchedImport {
    matched: usize,
    unmatched: usize,
    drafts: Vec<Draft>,
    targets: PlannedRead,
}

async fn plan_request(
    conn: &mut PgConnection,
    request: Option<String>,
    acts: &[Act],
    caller: &Caller,
    at: Timestamp,
) -> R<Outcome> {
    let mut snapshot = conn.begin().await?;
    sinex_store::query::read_one_snapshot(&mut snapshot).await?;
    let outcome = plan::plan(&mut snapshot, request, acts, caller, at).await?;
    snapshot.commit().await?;
    Ok(outcome)
}

impl Library<'_> {
    /// Plan, store and admit one curation request.
    pub(crate) async fn curate(
        &self,
        conn: &mut PgConnection,
        request: Option<String>,
        acts: &[Act],
        actor: &str,
    ) -> R<Value> {
        if acts.is_empty() {
            return Err(Error::bad_request(
                "a curation request needs at least one write",
            ));
        }
        let caller = Caller {
            author: actor.to_owned(),
            via: VIA_API.to_owned(),
        };
        let id = request.unwrap_or_else(plan::new_request);
        plan::check_request(&id).map_err(PlanError::Refused)?;
        if let Some(reply) = committed(conn, &id, actor, &plan::request_digest(acts)).await? {
            return Ok(reply);
        }
        let at = Timestamp::now();
        match plan_request(conn, Some(id), acts, &caller, at).await? {
            Outcome::Repeat(records) => Ok(json!({
                "request": records[0].request,
                "repeat": true,
                "written": plan::written(&records),
            })),
            Outcome::Written(planned) => {
                self.store_planned(conn, planned, actor, at, "curate").await
            }
        }
    }

    async fn store_planned(
        &self,
        conn: &mut PgConnection,
        planned: Planned,
        actor: &str,
        at: Timestamp,
        action: &str,
    ) -> R<Value> {
        let placed: Vec<Value> = planned
            .placed
            .iter()
            .map(|placed| match placed {
                plan::Placed::Written { revision, revised } => json!({
                    "written": revision.to_string(),
                    "revised": revised.iter().map(ToString::to_string).collect::<Vec<_>>(),
                }),
                plan::Placed::Already { heads } => json!({
                    "already": heads.iter().map(ToString::to_string).collect::<Vec<_>>(),
                }),
            })
            .collect();
        let written = plan::written(&planned.records);
        let receipt = Receipt {
            request: StepRequest::Whole {
                caller: REQUESTS.into(),
                id: planned.request.clone(),
                actor: actor.to_owned(),
                arguments: arguments(&planned.digest),
            },
            reply: json!({
                "request": planned.request,
                "writes": placed,
                "written": written,
                "material": Value::Null,
            }),
        };
        if planned.records.is_empty() {
            // Nothing changes, and a retry must hear the same after others
            // have changed what this request found.
            crate::request_deadline::finish_read(conn).await?;
            let reply = receipt.reply;
            let step = RequestStep {
                request: receipt.request,
                index: 0,
                response: Arc::new(move |_| Ok(reply.clone())),
            };
            let admitted = self
                .writer
                .submit_request(Priority::Live, None, step, Arc::new(|| Ok(())), None)
                .await?;
            return admitted
                .reply
                .ok_or_else(|| Error::internal("a curation request has no reply"));
        }
        let planned_read = planned.planned_read;
        let records: Vec<LibraryRecord> = planned
            .records
            .into_iter()
            .map(LibraryRecord::Curation)
            .collect();
        self.write(
            conn,
            records,
            actor,
            Stored {
                action,
                via: if action == "import" {
                    "import"
                } else {
                    VIA_API
                },
                at,
                cited: Vec::new(),
                planned: Some((receipt, planned_read)),
            },
        )
        .await
    }

    pub(crate) async fn viewed(
        &self,
        conn: &mut PgConnection,
        item: &str,
        seconds: Option<f64>,
        player: &str,
        actor: &str,
    ) -> R<Value> {
        if seconds.is_some_and(|s| !s.is_finite() || s < 0.0) {
            return Err(Error::bad_request(
                "a view's duration is a finite number of seconds, zero or more",
            ));
        }
        let it = self.item_or(conn, item).await?;
        let now = Timestamp::now();
        let started = seconds
            .map(|s| Timestamp::from_unix_ns(now.unix_ns() - (s * 1e9) as i128))
            .transpose()
            .map_err(|error| {
                Error::bad_request(format!(
                    "a view's duration reaches before the earliest recordable time: {error}"
                ))
            })?
            .unwrap_or(now);
        let v = View {
            view: items::new_id(),
            target: Target {
                item: item.to_owned(),
                revision: Some(it.revision),
                rendition: None,
                part: None,
            },
            player: player.to_owned(),
            started_at: started,
            seconds,
            count: 1,
            by: String::new(),
        };
        self.write(
            conn,
            vec![LibraryRecord::View(v)],
            actor,
            Stored {
                action: "viewed",
                via: VIA_API,
                at: now,
                cited: Vec::new(),
                planned: None,
            },
        )
        .await?;
        Ok(json!({ "item": item, "seconds": seconds, "player": player }))
    }

    /// Bring in curation from sidecar files beside media under `path`, as
    /// imported values: they rank below the operator's and agents' authored
    /// values, and the same sidecar imported again writes nothing.
    pub(crate) async fn import(
        &self,
        conn: &mut PgConnection,
        path: &Path,
        actor: &str,
    ) -> R<Value> {
        let root = std::fs::canonicalize(path).map_err(|err| Error::file(path, err))?;
        // A directory, sidecar or media file that cannot be read is named in
        // a refusal: skipping it would drop its values from every count.
        let found = tokio::task::spawn_blocking(move || -> R<Vec<SidecarFile>> {
            let mut out = Vec::new();
            let mut files = Vec::new();
            media_files(&root, &mut files)?;
            for f in files {
                let mut sidecars = Vec::new();
                for (p, fmt) in import::sidecars_of(&f) {
                    if let Some(sidecar) =
                        import::read(&p, fmt).map_err(|err| Error::file(&p, err))?
                    {
                        sidecars.push(sidecar);
                    }
                }
                if sidecars.is_empty() {
                    continue;
                }
                let d = library_source::digest(&f).map_err(|err| Error::file(&f, err))?;
                // A site's MD5 that disagrees with the file says the
                // sidecar is about other bytes.
                sidecars.retain(|s| s.md5.as_deref().is_none_or(|m| m == d.md5));
                if !sidecars.is_empty() {
                    out.push((f, format!("blake3:{}", d.blake3), sidecars));
                }
            }
            Ok(out)
        })
        .await??;
        let matched = match_sidecars(conn, found).await?;
        self.import_found(conn, actor, matched).await
    }

    async fn import_found(
        &self,
        conn: &mut PgConnection,
        actor: &str,
        matched_import: MatchedImport,
    ) -> R<Value> {
        let MatchedImport {
            matched,
            unmatched,
            drafts,
            targets,
        } = matched_import;
        let caller = Caller {
            author: actor.to_owned(),
            via: "import".to_owned(),
        };
        let (mut written, mut already, mut requests) = (0, 0, Vec::new());
        let mut remaining = drafts;
        while !remaining.is_empty() {
            let rest = remaining.split_off(remaining.len().min(IMPORT_REQUEST_RECORDS));
            let at = Timestamp::now();
            let mut cut = conn.begin().await?;
            sinex_store::query::read_one_snapshot(&mut cut).await?;
            let planned = plan::plan_import(&mut cut, remaining, &caller, at, &targets).await?;
            cut.commit().await?;
            written += planned.records.len();
            already += planned
                .placed
                .iter()
                .filter(|p| matches!(p, plan::Placed::Already { .. }))
                .count();
            if !planned.records.is_empty() {
                let answer = self
                    .store_planned(conn, planned, actor, at, "import")
                    .await?;
                requests.push(answer["request"].clone());
            }
            remaining = rest;
        }
        Ok(json!({
            "files_with_sidecars_matched": matched,
            "files_with_sidecars_not_in_library": unmatched,
            "values_imported": written,
            "values_already_imported": already,
            "requests": requests,
        }))
    }
}

async fn match_sidecars(conn: &mut PgConnection, found: Vec<SidecarFile>) -> R<MatchedImport> {
    let mut cut = conn.begin().await?;
    sinex_store::query::read_one_snapshot(&mut cut).await?;
    let position = sinex_store::query::current_seq(&mut cut).await?;
    let mut targets = PlannedRead::new(position);
    let contents: Vec<_> = found
        .iter()
        .map(|(_, content, _)| content.clone())
        .collect();
    targets.read(Item::EVENT_TYPE, &["content"], &contents, Test::Equals);
    let (mut matched, mut unmatched) = (0, 0);
    let mut drafts = Vec::new();
    for (file, content, sidecars) in found {
        let items = reads::items_with(&mut cut, &content).await?;
        if items.is_empty() {
            unmatched += 1;
            continue;
        }
        matched += 1;
        for it in items {
            for sc in &sidecars {
                let source = sc
                    .source_ref
                    .clone()
                    .unwrap_or_else(|| file.display().to_string());
                for v in &sc.values {
                    let tag = v.field == "tag";
                    drafts.push(Draft {
                        kind: if tag {
                            CurationKind::Tag
                        } else {
                            CurationKind::Property
                        },
                        target: Some(Target {
                            item: it.item.clone(),
                            ..Target::default()
                        }),
                        key: Key::Text(if tag {
                            v.value.clone()
                        } else {
                            v.field.clone()
                        }),
                        value: (!tag).then(|| Value::String(v.value.clone())),
                        origin: ValueOrigin::Imported,
                        cites: Some(source.clone()),
                        revises: Vec::new(),
                        withdraws: Vec::new(),
                    });
                }
            }
        }
    }
    cut.commit().await?;
    Ok(MatchedImport {
        matched,
        unmatched,
        drafts,
        targets,
    })
}

fn media_files(dir: &Path, out: &mut Vec<PathBuf>) -> R<()> {
    for entry in std::fs::read_dir(dir).map_err(|err| Error::file(dir, err))? {
        let entry = entry.map_err(|err| Error::file(dir, err))?;
        let p = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        let t = entry.file_type().map_err(|err| Error::file(&p, err))?;
        if t.is_dir() {
            media_files(&p, out)?;
        } else if t.is_file() && !name.ends_with(".json") && !name.ends_with(".txt") {
            out.push(p);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
