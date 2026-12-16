//! Handing items to players and making previews: a verified local copy of the
//! exact bytes, or the stored bytes written out to the cache.
use super::{Library, R};
use crate::Error;
use serde_json::{Value, json};
use sinex_library::{items, reads, render};
use sinex_model::Timestamp;
use sinex_model::event_types::library::{LibraryRecord, Rendition, RenditionRole};
use sinex_sources::sources::library as library_source;
use sqlx::PgConnection;
use std::path::PathBuf;

impl Library<'_> {
    /// A file holding exactly `content` for a player: a present copy whose
    /// bytes still match, or the stored bytes written out to the cache.
    async fn local_copy(
        &self,
        conn: &mut PgConnection,
        content: &str,
        media_type: &str,
    ) -> R<(PathBuf, bool)> {
        for a in reads::copies_of(conn, content).await? {
            if a.vanished_at.is_some() {
                continue;
            }
            let p = PathBuf::from(&a.path);
            let size = a.size;
            let c = content.to_owned();
            let ok = tokio::task::spawn_blocking(move || render::verified(&p, size, &c)).await?;
            if ok {
                return Ok((PathBuf::from(&a.path), true));
            }
        }
        let blobs = self.blobs.clone();
        let content = content.to_owned();
        let target = render::cache_path(self.cache, &content, media_type);
        let cached_target = target.clone();
        let cached_content = content.clone();
        if tokio::task::spawn_blocking(move || {
            render::verified(
                &cached_target,
                std::fs::metadata(&cached_target)
                    .map(|value| value.len())
                    .unwrap_or(0),
                &cached_content,
            )
        })
        .await?
        {
            return Ok((target, false));
        }
        let located = self
            .blobs
            .locate_many(conn, std::slice::from_ref(&content))
            .await?
            .pop()
            .flatten();
        tokio::task::spawn_blocking(move || -> R<(PathBuf, bool)> {
            if render::verified(&target, std::fs::metadata(&target).map(|m| m.len()).unwrap_or(0), &content) {
                return Ok((target, false));
            }
            let located = located.ok_or_else(|| Error::bad_request(format!(
                "no verified copy of {content} on disk, and its bytes are not stored (indexed by reference)"
            )))?;
            if let Some(dir) = target.parent() {
                std::fs::create_dir_all(dir)?;
            }
            // Plain media streams to the cache; delta-encoded content is
            // decoded whole first.
            sinex_transport::durable::write_replacing(&target, 0o600, |file| {
                blobs.copy_to(&located, file).map(|_| ()).map_err(std::io::Error::other)
            }).map_err(|(_, error)| error)?;
            Ok((target, false))
        })
        .await?
    }

    /// Where to open an item: the target is fixed now, so a later change to
    /// the item never swaps what was asked for.
    pub(crate) async fn open(
        &self,
        conn: &mut PgConnection,
        item: &str,
        rendition: Option<&str>,
    ) -> R<Value> {
        let it = self.item_or(conn, item).await?;
        let (content, media_type, rendition_id, revision) = match rendition {
            Some(id) => {
                let r = reads::renditions(conn, item)
                    .await?
                    .into_iter()
                    .find(|r| r.rendition == id)
                    .ok_or_else(|| Error::bad_request(format!("{item} has no rendition {id}")))?;
                (r.content, r.media_type, Some(r.rendition), r.revision)
            }
            None => (
                it.content.clone(),
                it.media_type.clone(),
                None,
                it.revision.clone(),
            ),
        };
        let (path, on_disk) = self.local_copy(conn, &content, &media_type).await?;
        Ok(json!({
            "item": item,
            "revision": revision,
            "rendition": rendition_id,
            "content": content,
            "media_type": media_type,
            "path": path,
            "verified_copy_on_disk": on_disk,
            "player": render::player_for(&media_type, None),
        }))
    }

    pub(crate) async fn preview(
        &self,
        conn: &mut PgConnection,
        item: &str,
        actor: &str,
    ) -> R<Value> {
        let it = self.item_or(conn, item).await?;
        if !render::previewable(&it.media_type) {
            return Err(Error::bad_request(format!(
                "{} has no still preview ({})",
                item, it.media_type
            )));
        }
        let renditions = reads::renditions(conn, item).await?;
        let original = renditions
            .iter()
            .find(|r| r.role == RenditionRole::Original && r.revision == it.revision)
            .ok_or_else(|| {
                Error::bad_request(format!(
                    "{item} has no original rendition of {}",
                    it.revision
                ))
            })?;
        let (input, _) = self.local_copy(conn, &it.content, &it.media_type).await?;
        let blobs = self.blobs.clone();
        let out = std::env::temp_dir().join(format!("sinex-preview-{}.webp", items::new_id()));
        let o = out.clone();
        let (stored, w, h) = tokio::task::spawn_blocking(
            move || -> R<(sinex_model::OwnedBlob, Option<u32>, Option<u32>)> {
                render::make_preview(&input, &o).map_err(Error::internal)?;
                let d = library_source::digest(&o)?;
                let (w, h, _) = library_source::dimensions(&d.head, &d.media_type);
                let file = std::fs::File::open(&o)?;
                let size = file.metadata()?.len();
                let blob = blobs.put_seekable(std::io::BufReader::new(file))?;
                let _cleanup = std::fs::remove_file(&o);
                Ok((sinex_model::OwnedBlob { blob, size }, w, h))
            },
        )
        .await??;
        let content = stored.blob.clone();
        let r = Rendition {
            rendition: items::new_id(),
            item: item.to_owned(),
            revision: it.revision.clone(),
            part_index: original.part_index,
            role: RenditionRole::Preview,
            content: content.clone(),
            media_type: "image/webp".into(),
            width: w,
            height: h,
            duration_ms: None,
            made_from: Some(original.rendition.clone()),
            made_with: render::preview_settings(),
            by: String::new(),
            at: Timestamp::now(),
        };
        let id = r.rendition.clone();
        self.write(
            conn,
            vec![LibraryRecord::Rendition(r)],
            actor,
            super::Stored {
                action: "preview",
                via: super::VIA_API,
                at: Timestamp::now(),
                cited: vec![stored],
                planned_read: None,
            },
        )
        .await?;
        Ok(json!({ "item": item, "rendition": id, "content": content, "width": w, "height": h }))
    }
}
