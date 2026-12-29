//! The privacy commands: rules, source classes, unlocking and locking the
//! sealed class, and verifying classes.
use super::*;
use crate::{Error, Result};
use sinex_store::privacy;

impl Api {
    pub(super) async fn privacy_rules(
        &self,
        caller: &Caller,
        domain::PrivacyRules { history }: domain::PrivacyRules,
    ) -> Result<Value> {
        let mut conn = self.acquire(caller).await?;
        let rows = privacy::list_rules(&mut conn, history.unwrap_or(false)).await?;
        Ok(json!({ "total": rows.len(), "rules": rows }))
    }

    pub(super) async fn privacy_rule(
        &self,
        caller: &Caller,
        domain::PrivacyRule {
            name,
            source,
            kind,
            field,
            matcher,
            pattern,
            class,
            action,
        }: domain::PrivacyRule,
    ) -> Result<Value> {
        if action.is_none()
            && field.is_none()
            && matcher.as_deref().is_none_or(|kind| kind == "all")
        {
            return Err(Error::bad_value(
                "a whole-payload privacy rule requires an explicit action",
            ));
        }
        let class = privacy::parse_class(class.as_deref().unwrap_or("open"))?;
        let action = privacy::Action::parse(action.as_deref().unwrap_or("mask"))?;
        let rule = privacy::NewRule {
            name,
            source,
            event_type: kind,
            field,
            matcher: matcher.unwrap_or_else(|| "all".into()),
            matcher_arg: pattern,
            class,
            action,
            author: caller.actor.to_string(),
        };
        let mut conn = self.acquire(caller).await?;
        crate::request_deadline::finish_read(&mut conn).await?;
        let seq = privacy::add_rule(&mut conn, &rule).await?;
        Ok(json!({ "rule": rule.name, "seq": seq,
                    "applies": "to new readings; replay the source to apply it to stored readings" }))
    }

    pub(super) async fn privacy_end(
        &self,
        caller: &Caller,
        domain::PrivacyEnd { name }: domain::PrivacyEnd,
    ) -> Result<Value> {
        let mut conn = self.acquire(caller).await?;
        crate::request_deadline::finish_read(&mut conn).await?;
        let seq = privacy::end_rule(&mut conn, &name, caller.actor).await?;
        Ok(json!({ "rule": name, "ended": true, "seq": seq }))
    }

    pub(super) async fn privacy_class(
        &self,
        caller: &Caller,
        domain::PrivacyClass { source, class }: domain::PrivacyClass,
    ) -> Result<Value> {
        let class = privacy::parse_class(&class)?;
        let mut conn = self.acquire(caller).await?;
        crate::request_deadline::finish_read(&mut conn).await?;
        let seq = privacy::set_source_class(&mut conn, &source, class, caller.actor).await?;
        Ok(
            json!({ "source": source, "class": privacy::class_name(class), "seq": seq,
                    "applies": "to new readings; replay the source to raise stored readings" }),
        )
    }

    pub(super) async fn unlock(
        &self,
        _caller: &Caller,
        domain::Unlock { identity, minutes }: domain::Unlock,
    ) -> Result<Value> {
        let identity = sinex_sealing::parse_identity(&identity)?;
        let minutes = minutes.unwrap_or(480);
        let seconds = minutes
            .checked_mul(60)
            .ok_or_else(|| Error::bad_value("unlock duration exceeds u64 seconds"))?;
        let unlock = crate::material_access::sealing::Unlock::new(
            identity,
            std::time::Duration::from_secs(seconds),
        )?;
        let mut session = self.unlock.lock().await;
        crate::request_deadline::admit()?;
        *session = Some(Unlocked {
            unlock,
            keys: Default::default(),
        });
        Ok(json!({ "unlocked": "sealed", "minutes": minutes }))
    }

    pub(super) async fn lock(
        &self,
        _caller: &Caller,
        domain::Lock {}: domain::Lock,
    ) -> Result<Value> {
        let mut session = self.unlock.lock().await;
        crate::request_deadline::admit()?;
        let was = session.take().is_some();
        Ok(json!({ "locked": "sealed", "was_unlocked": was }))
    }

    pub(super) async fn privacy_verify(
        &self,
        caller: &Caller,
        domain::PrivacyVerify {}: domain::PrivacyVerify,
    ) -> Result<Value> {
        let mut conn = self.acquire(caller).await?;
        Ok(
            serde_json::to_value(privacy::verify_classes(&mut conn).await?)
                .expect("verification serializes"),
        )
    }
}
