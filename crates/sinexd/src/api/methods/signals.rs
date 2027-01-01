//! Authored watch revisions are submitted as request material.
use super::*;
use crate::{Error, Result};
use sinex_model::event_types::signal::{RuleWritten, SignalRecord};
use sinex_model::{Class, Timestamp};

impl Api {
    pub(super) async fn watch_request(
        &self,
        caller: &Caller,
        request: domain::Watch,
        cursor: Option<String>,
    ) -> Result<Answer<Value>> {
        let domain::Watch {
            action,
            name,
            rule,
            page_size,
        } = request;
        let action = action.as_str();
        let page = Page {
            total: false,
            size: page_size,
            cursor,
        };
        if action == "list" {
            let mut conn = self.acquire(caller).await?;
            let answer = sinex_store::query::run(
                &mut conn,
                "events where event_type = \"signal.rule\"",
                None,
                &self.context(),
                &page,
            )
            .await?;
            return Ok(data(serde_json::to_value(answer)?));
        }
        if page.cursor.is_some() || page.size.is_some() {
            return Err(Error::bad_request(
                "watch changes do not take --page-size or --cursor",
            ));
        }
        let configuration = self
            .source_config
            .signals
            .as_ref()
            .ok_or_else(|| Error::not_configured("watches are not configured"))?;
        let writer = self.writer.as_ref().ok_or_else(Error::no_writer)?;
        // A temporary unlock cannot authorize an unattended query. Resolve
        // its references under the same durable grants the rule records.
        let guarded = caller.holds("guarded");
        let mut grants = vec![Class::Open];
        if guarded {
            grants.push(Class::Guarded);
        }
        let mut conn = self
            .acquire(&Caller {
                actor: caller.actor,
                grants: if guarded { "guarded" } else { "" }.into(),
            })
            .await?;
        let author = if caller.actor == "operator" {
            ::signals::Author::Operator
        } else {
            ::signals::Author::Agent(caller.actor.into())
        };
        let submitted = rule
            .as_deref()
            .map(serde_json::from_str::<::signals::Rule>)
            .transpose()?;
        let name = name
            .or_else(|| submitted.as_ref().map(|rule| rule.name.clone()))
            .ok_or_else(|| Error::bad_request("a watch change requires a name"))?;
        let mut read = sinex_model::planned_read::PlannedRead::new(
            sinex_store::query::current_seq(&mut conn).await?,
        );
        read.read(
            "signal.rule",
            &["name"],
            std::slice::from_ref(&name),
            sinex_model::planned_read::Test::Equals,
        );
        let prior = sinex_store::query::live_payload(&mut conn, "signal.rule", "name", &name)
            .await?
            .map(|(_, payload)| serde_json::from_value::<RuleWritten>(payload).map_err(Error::from))
            .transpose()?;
        let (rule, mut version, shipped, prior_live) = match (action, submitted) {
            ("add", Some(rule)) => {
                if name != rule.name {
                    return Err(Error::bad_request("watch name differs from rule.name"));
                }
                let version = prior.map_or_else(
                    || ::signals::RuleVersion {
                        product: "sinex".into(),
                        id: format!("authored:{}", uuid::Uuid::now_v7()),
                        revision: 0,
                    },
                    |prior| prior.active.version,
                );
                (rule, version, ::signals::Shipped::default(), None)
            }
            ("enable" | "disable" | "remove", None) => {
                let mut active = prior
                    .ok_or_else(|| Error::not_found("no visible authored watch with this name"))?
                    .active;
                active.rule.enabled = action == "enable";
                let prior_live = (!active.rule.enabled).then_some(active.live);
                (active.rule, active.version, active.shipped, prior_live)
            }
            ("add", None) => {
                return Err(Error::bad_request(
                    "watch add requires --rule with the complete rule JSON",
                ));
            }
            ("enable" | "disable" | "remove", Some(_)) => {
                return Err(Error::bad_request(
                    "watch state changes do not accept a replacement rule",
                ));
            }
            _ => {
                return Err(Error::bad_request(
                    "watch action must be add, list, enable, disable or remove",
                ));
            }
        };
        version.revision = version
            .revision
            .checked_add(1)
            .ok_or_else(|| Error::bad_request("watch revision exceeds u64"))?;
        // A withdrawal must remain possible if the old query no longer binds.
        let live = if let Some(live) = prior_live {
            live
        } else {
            rule.validate(&configuration.configuration())
                .map_err(Error::bad_value)?;
            sinex_store::query::signals::validate_watch(
                &mut conn,
                &rule.query,
                &self.context(),
                crate::signals::SOURCE,
            )
            .await?
        };
        let active = ::signals::ActiveRule {
            version,
            rule,
            author,
            via: "api".into(),
            live,
            shipped,
        };
        let now = Timestamp::now();
        let record = SignalRecord::Rule(Box::new(RuleWritten {
            name,
            active,
            withdrawn: action == "remove",
            grants,
            written_at: now,
        }));
        let done = crate::submit::request(
            &mut conn,
            writer,
            &self.blobs,
            std::sync::Arc::new(sinex_sources::sources::request::signals::REQUEST.source()),
            &format!("signal.request:{}@{}", caller.actor, self.host),
            &self.host,
            sinex_sources::sources::request::signals::REQUEST.material(
                &[record],
                caller.actor,
                "api",
                &self.host,
                now,
            ),
            crate::submit::Admission::Plain(Some(crate::writer::unchanged_since(
                read,
                crate::writer::ReadScope::All {
                    conflict: "the watch changed while planning its revision",
                },
            ))),
        )
        .await?;
        if done.outcome.admitted != 1 || done.outcome.failures != 0 {
            return Err(Error::bad_request("watch revision was not admitted"));
        }
        let event = done
            .outcome
            .admitted_ids
            .first()
            .ok_or_else(|| Error::bad_request("watch revision has no committed reading"))?;
        Ok(data(
            json!({"citation":format!("sinex:ev/{event}"),"event":event,"material":done.material}),
        ))
    }
}
