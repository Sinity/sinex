//! Immutable handles for the selected bytes, resolved before blocking decoding.
use super::*;

pub enum ChunkBytes {
    Prepared(Prepared),
    Located(Located),
}
pub(super) enum Part {
    Stored(Extent),
    Prepared(Prepared),
}
/// Only this blob's ordered parts. A prepared part owns a duplicate encoded
/// inode handle; publishing or dropping the writer's preparation cannot change it.
pub struct Located {
    pub(super) hash: Hash,
    pub(super) values: Vec<Part>,
}
impl Part {
    fn try_clone(&self) -> Result<Self> {
        match self {
            Self::Stored(extent) => Ok(Self::Stored(extent.clone())),
            Self::Prepared(value) => Ok(Self::Prepared(value.try_clone()?)),
        }
    }
}
impl Located {
    pub fn name(&self) -> String {
        self.hash.to_string()
    }
    pub fn is_sealed(&self) -> bool {
        self.values.iter().any(|part| match part {
            Part::Stored(extent) => matches!(extent.kind, Kind::Sealed { .. }),
            Part::Prepared(value) => matches!(value.kind(), Kind::Sealed { .. }),
        })
    }
    pub(super) fn decoded_len(&self) -> u64 {
        self.values
            .iter()
            .map(|part| match part {
                Part::Stored(extent) => extent.decoded_len,
                Part::Prepared(value) => value.decoded_len(),
            })
            .sum()
    }
    pub(super) fn parts(&self) -> impl Iterator<Item = hashed_blobs::ReadPart<'_>> {
        self.values.iter().map(|part| match part {
            Part::Stored(extent) => hashed_blobs::ReadPart::Stored(extent),
            Part::Prepared(value) => hashed_blobs::ReadPart::Prepared(value),
        })
    }
    pub(super) fn extents(&self) -> Result<Vec<Extent>> {
        self.values
            .iter()
            .map(|part| match part {
                Part::Stored(extent) => Ok(extent.clone()),
                Part::Prepared(_) => Err(crate::Error::Invalid(
                    "prepared bytes have no published segment descriptor".into(),
                )),
            })
            .collect()
    }
    pub(super) fn present(&self, root: &Path) -> Result<bool> {
        self.present_in(root, &mut BTreeMap::new())
    }
    /// Presence with the segment lengths already read for this check, so a
    /// selection of blobs sharing one segment stats it once.
    fn present_in(
        &self,
        root: &Path,
        lengths: &mut BTreeMap<std::path::PathBuf, Option<u64>>,
    ) -> Result<bool> {
        for part in &self.values {
            match part {
                Part::Stored(extent) => {
                    let path = root.join(&extent.segment);
                    let length = match lengths.get(&path) {
                        Some(length) => *length,
                        None => {
                            let length = match std::fs::metadata(&path) {
                                Ok(value) => Some(value.len()),
                                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                                Err(error) => return Err(error.into()),
                            };
                            lengths.insert(path, length);
                            length
                        }
                    };
                    if length.is_none_or(|length| length < extent.end()) {
                        return Ok(false);
                    }
                }
                Part::Prepared(value) => {
                    // Duplication verifies the encoded inode's exact length.
                    value.try_clone()?;
                }
            }
        }
        Ok(true)
    }
}
impl State {
    fn pending_parts(&self, hashes: &BTreeSet<Hash>) -> Result<BTreeMap<Hash, Part>> {
        let mut found: BTreeMap<_, _> = self
            .pending_stored(hashes)
            .into_iter()
            .map(|(hash, extent)| (hash, Part::Stored(extent)))
            .collect();
        for hash in hashes {
            if !found.contains_key(hash)
                && let Some(value) = self.prepared.get(hash)
            {
                found.insert(*hash, Part::Prepared(value.bytes.try_clone()?));
            }
        }
        for located in self
            .unrecorded_chunk_lists
            .values()
            .flatten()
            .filter_map(|chunk| chunk.held.as_ref())
        {
            for part in &located.values {
                if let Part::Prepared(value) = part
                    && hashes.contains(&value.hash())
                    && !found.contains_key(&value.hash())
                {
                    found.insert(value.hash(), Part::Prepared(value.try_clone()?));
                }
            }
        }
        Ok(found)
    }
}

impl Blobs {
    /// Resolve one blob through pending owned bytes or indexed catalog lookups.
    /// This does not open a writer, append bytes, or retain other catalog rows.
    pub async fn locate(&self, conn: &mut sqlx::PgConnection, name: &str) -> Result<Located> {
        self.find(conn, name).await?.ok_or_else(|| {
            crate::Error::Invalid(format!("blob {name} has no committed or pending extent"))
        })
    }
    /// Reusing bytes for a producer frame transfers its own pending claim.
    /// A concurrent capture may abandon even after this lookup returned.
    pub async fn retain_existing(&self, conn: &mut sqlx::PgConnection, name: &str) -> Result<bool> {
        let Some(located) = self.find(conn, name).await? else {
            return Ok(false);
        };
        if !self.available(&located)? {
            return Ok(false);
        }
        for part in located.values {
            if let Part::Prepared(bytes) = part {
                self.prepare(bytes)?;
            }
        }
        Ok(true)
    }

    pub async fn contains(&self, conn: &mut sqlx::PgConnection, name: &str) -> Result<bool> {
        match self.find(conn, name).await? {
            Some(located) => self.available(&located),
            None => Ok(false),
        }
    }
    /// The first of `names` whose bytes are not held, resolving them together
    /// in a fixed number of catalog queries and reading each segment's length
    /// once.
    pub async fn first_missing(
        &self,
        conn: &mut sqlx::PgConnection,
        names: &[String],
    ) -> Result<Option<String>> {
        let located = self.locate_many(conn, names).await?;
        let mut lengths = BTreeMap::new();
        for (name, located) in names.iter().zip(located) {
            match located {
                Some(located) if located.present_in(self.root(), &mut lengths)? => {}
                _ => return Ok(Some(name.clone())),
            }
        }
        Ok(None)
    }
    /// Resolve a selected group in a fixed number of catalog queries. Results
    /// retain the caller's order, including repeated names and absent blobs.
    pub async fn locate_many(
        &self,
        conn: &mut sqlx::PgConnection,
        names: &[String],
    ) -> Result<Vec<Option<Located>>> {
        // Committed reads never acquire the append mutex. A large admission
        // cannot hold an unrelated point read behind its segment copy.
        let Committed {
            hashes,
            extents,
            mut lists,
        } = Committed::load(conn, names).await?;
        let mut known = checked(extents)?;
        let unresolved: BTreeSet<_> = hashes
            .iter()
            .filter(|hash| {
                !known.contains_key(hash)
                    && lists
                        .get(hash)
                        .is_none_or(|chunks| chunks.iter().any(|chunk| !known.contains_key(chunk)))
            })
            .copied()
            .collect();
        let (pending, pending_parts) = if unresolved.is_empty() {
            (BTreeMap::new(), BTreeMap::new())
        } else {
            let store = self.clone();
            let recorded_parts: BTreeSet<_> = lists.values().flatten().copied().collect();
            let (pending, parts, pending_lists) =
                tokio::task::spawn_blocking(move || -> Result<_> {
                    let state = store.state()?;
                    let mut selected = recorded_parts;
                    selected.extend(unresolved.iter().copied());
                    let mut lists = BTreeMap::new();
                    for hash in &unresolved {
                        if let Some(chunks) = state.unrecorded_chunk_lists.get(hash) {
                            let order: Vec<_> = chunks.iter().map(|chunk| chunk.hash).collect();
                            selected.extend(order.iter().copied());
                            lists.insert(*hash, order);
                        }
                    }
                    // Snapshot unpublished lists with their immutable handles.
                    // Waiting on the append mutex stays off the async workers.
                    let parts = state.pending_parts(&selected)?;
                    let mut pending = BTreeMap::new();
                    for hash in &unresolved {
                        if let Some(part) = parts.get(hash) {
                            pending.insert(*hash, part.try_clone()?);
                        }
                    }
                    Ok((pending, parts, lists))
                })
                .await
                .map_err(|error| crate::Error::Invalid(error.to_string()))??;
            for (hash, chunks) in pending_lists {
                lists.entry(hash).or_insert(chunks);
            }
            (pending, parts)
        };
        let missing: Vec<_> = lists
            .values()
            .flatten()
            .filter(|hash| !pending_parts.contains_key(hash) && !known.contains_key(hash))
            .map(Hash::to_string)
            .collect();
        known.extend(catalog_extents(conn, &missing, false).await?);
        hashes
            .into_iter()
            .map(|hash| {
                let values = if let Some(extent) = known.get(&hash) {
                    Some(vec![Part::Stored(extent.clone())])
                } else if let Some(part) = pending.get(&hash) {
                    Some(vec![part.try_clone()?])
                } else if let Some(chunks) = lists.get(&hash) {
                    let mut values = Vec::with_capacity(chunks.len());
                    for chunk in chunks {
                        if let Some(extent) = known.get(chunk) {
                            values.push(Part::Stored(extent.clone()));
                        } else if let Some(part) = pending_parts.get(chunk) {
                            values.push(part.try_clone()?);
                        } else {
                            return Ok(None);
                        }
                    }
                    Some(values)
                } else {
                    None
                };
                Ok(values.map(|values| Located { hash, values }))
            })
            .collect()
    }
    /// Check physical presence for an already resolved handle, without another lookup.
    pub fn available(&self, located: &Located) -> Result<bool> {
        located.present(self.root())
    }
    async fn find(&self, conn: &mut sqlx::PgConnection, name: &str) -> Result<Option<Located>> {
        Ok(self
            .locate_many(conn, &[name.to_owned()])
            .await?
            .pop()
            .expect("one requested blob"))
    }
}
/// The catalog's view of a selection, excluding uncommitted and deleting
/// bytes. A bad descriptor belongs to its own name. A replay page can
/// still offer other sequences, while an ordinary read reports the error.
struct Committed {
    hashes: Vec<Hash>,
    extents: BTreeMap<Hash, Result<Extent>>,
    lists: BTreeMap<Hash, Vec<Hash>>,
}

impl Committed {
    async fn load(conn: &mut sqlx::PgConnection, names: &[String]) -> Result<Self> {
        let hashes = names
            .iter()
            .map(|name| parse(name))
            .collect::<Result<Vec<_>>>()?;
        let mut extents = catalog_rows(conn, names, false).await?;
        let unresolved: Vec<_> = hashes
            .iter()
            .filter(|hash| !extents.contains_key(hash))
            .map(Hash::to_string)
            .collect();
        let lists = chunk_lists(conn, &unresolved).await?;
        let missing: Vec<_> = lists
            .values()
            .flatten()
            .filter(|hash| !extents.contains_key(hash))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(Hash::to_string)
            .collect();
        extents.extend(catalog_rows(conn, &missing, false).await?);
        Ok(Self {
            hashes,
            extents,
            lists,
        })
    }
}
/// One result per requested name, including repeats. Missing and invalid
/// extents disqualify just the materials that use them. A database failure
/// still fails the lookup.
pub(crate) async fn committed_lengths(
    conn: &mut sqlx::PgConnection,
    names: &[String],
) -> Result<Vec<Option<u64>>> {
    let Committed {
        hashes,
        extents,
        lists,
    } = Committed::load(conn, names).await?;
    let length = |key: &Hash| extents.get(key)?.as_ref().ok().map(|e| e.decoded_len);
    Ok(hashes
        .iter()
        .map(|hash| {
            if extents.contains_key(hash) {
                return length(hash);
            }
            lists
                .get(hash)?
                .iter()
                .try_fold(0_u64, |n, key| n.checked_add(length(key)?))
        })
        .collect())
}

pub(super) async fn chunk_lists(
    conn: &mut sqlx::PgConnection,
    names: &[String],
) -> Result<BTreeMap<Hash, Vec<Hash>>> {
    let mut lists: BTreeMap<Hash, Vec<Hash>> = BTreeMap::new();
    if !names.is_empty() {
        let rows = sqlx::query!(
            "SELECT blob,chunk FROM core.blob_chunks WHERE blob=ANY($1) ORDER BY blob,ordinal",
            names,
        )
        .fetch_all(conn)
        .await?;
        for row in rows {
            lists
                .entry(parse(&row.blob)?)
                .or_default()
                .push(parse(&row.chunk)?);
        }
    }
    Ok(lists)
}

fn checked(rows: BTreeMap<Hash, Result<Extent>>) -> Result<BTreeMap<Hash, Extent>> {
    rows.into_iter()
        .map(|(hash, result)| Ok((hash, result?)))
        .collect()
}

pub(super) async fn catalog_extents(
    conn: &mut sqlx::PgConnection,
    names: &[String],
    include_deleting: bool,
) -> Result<BTreeMap<Hash, Extent>> {
    checked(catalog_rows(conn, names, include_deleting).await?)
}

pub(crate) fn decode_extent(
    hash: Hash,
    descriptor: &[u8],
    segment: &str,
    end: Option<i64>,
) -> Result<Extent> {
    let extent = Extent::decode(descriptor)?;
    let end = end.and_then(|n| u64::try_from(n).ok());
    segments::base(segment)?;
    if extent.hash != hash || extent.segment != segment || end.is_none_or(|end| extent.end() > end)
    {
        return Err(crate::Error::Invalid(format!(
            "extent for {hash} differs from its catalog name or committed segment boundary"
        )));
    }
    Ok(extent)
}

/// The catalog owns committed descriptors. The boundary and hash binding are
/// checked for these selected rows, including after opening a cold reader.
async fn catalog_rows(
    conn: &mut sqlx::PgConnection,
    names: &[String],
    include_deleting: bool,
) -> Result<BTreeMap<Hash, Result<Extent>>> {
    if names.is_empty() {
        return Ok(BTreeMap::new());
    }
    let rows = sqlx::query!(
        "SELECT x.hash,x.descriptor,x.segment,s.committed_end FROM core.blob_extents x LEFT JOIN core.blob_segments s ON s.segment=x.segment WHERE x.hash=ANY($1) AND ($2 OR NOT x.deleting)",
        names, include_deleting,
    ).fetch_all(conn).await?;
    let mut extents = BTreeMap::new();
    for row in rows {
        let hash = parse(&row.hash)?;
        extents.insert(
            hash,
            decode_extent(hash, &row.descriptor, &row.segment, row.committed_end),
        );
    }
    Ok(extents)
}
