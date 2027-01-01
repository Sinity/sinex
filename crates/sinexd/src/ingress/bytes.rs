//! Bytes a producer hands over for a frame, through its frame directory
//! (`sinex_transport::frame_bytes`): stored before the frame is admitted, and
//! removed once the frame is recorded.
use super::*;
use crate::Result;
use sinex_transport::frame_bytes;

impl Ingest {
    /// Add one chunk to the frame directory of the frame it is for.
    pub(super) async fn receive_chunk(&self, producer: &str, chunk: &Ingress) -> Result<(), Check> {
        let Ingress::Chunk {
            for_frame,
            descriptor,
            blob,
            offset,
            total,
            data,
            ..
        } = chunk
        else {
            return Err(Check::Refused("expected a chunk".into()));
        };
        let descriptor = hashed_blobs::EncodedBlob::decode(descriptor)
            .map_err(|error| Check::Bytes(error.to_string()))?;
        if descriptor.hash.to_string() != *blob || descriptor.stored_len != *total {
            return Err(Check::Bytes(
                "encoded chunk differs from its blob hash or stored length".into(),
            ));
        }
        if data.is_empty()
            || offset
                .checked_add(data.len() as u64)
                .is_none_or(|end| end > *total)
        {
            return Err(Check::Bytes(
                "empty chunk or range outside encoded object".into(),
            ));
        }
        let data = data.clone();
        let root = self.blobs.root().to_owned();
        let (producer, for_frame, offset) = (producer.to_owned(), for_frame.clone(), *offset);
        tokio::task::spawn_blocking(move || {
            frame_bytes::receive(&root, &producer, &for_frame, &descriptor, offset, &data)
        })
        .await
        .map_err(|e| Check::Unavailable(e.to_string()))?
        .map(drop)
        .map_err(check_bytes)
    }

    /// The frame a large frame stands for, read from its frame directory.
    pub(super) async fn unwrap_large_frame(
        &self,
        producer: &str,
        frame: Ingress,
    ) -> Result<Ingress, Check> {
        let Ingress::LargeFrame {
            frame: name,
            blob,
            length,
        } = frame
        else {
            return Ok(frame);
        };
        let root = self.blobs.root().to_owned();
        let producer = producer.to_owned();
        let expected_name = name.clone();
        let inner = tokio::task::spawn_blocking(move || {
            let file =
                frame_bytes::reader(&root, &producer, &name, &blob, length).map_err(check_bytes)?;
            serde_json::from_reader::<_, Ingress>(std::io::BufReader::new(file)).map_err(|e| {
                if e.is_io() {
                    Check::Unavailable(e.to_string())
                } else {
                    Check::Malformed(format!("large-frame bytes are not a frame: {e}"))
                }
            })
        })
        .await
        .map_err(|e| Check::Unavailable(e.to_string()))??;
        if inner.frame().is_empty() {
            return Err(Check::Malformed(
                "a large frame's inner frame needs a name".into(),
            ));
        }
        if inner.frame().contains('\0') {
            return Err(Check::Malformed(
                "a large frame's inner name contains NUL".into(),
            ));
        }
        match inner {
            Ingress::Material { .. }
            | Ingress::Events { .. }
            | Ingress::Write { .. }
            | Ingress::Signals { .. }
            | Ingress::RegisterKinds { .. }
            | Ingress::ReplaySequence { .. } => {
                if inner.frame() != expected_name {
                    return Err(Check::Malformed(
                        "large frame name differs from its contents".into(),
                    ));
                }
                Ok(inner)
            }
            _ => Err(Check::Malformed(
                "a large frame stands for a material or events frame".into(),
            )),
        }
    }

    /// Store a material's bytes from the frame directory of `frame`, unless the
    /// content store already holds them. A chunked material's chunks are
    /// stored the same way, each unless already held, and its chunk list is
    /// recorded once the chunks read back as the material's bytes.
    pub(super) async fn store_material(
        &mut self,
        producer: &str,
        frame: &str,
        material: &MaterialFrame,
    ) -> Result<(), Check> {
        self.built_in_declaration(producer, &material.source)
            .await?;
        if self
            .blobs
            .retain_existing(&mut self.conn, &material.blob)
            .await
            .map_err(|e| Check::Unavailable(e.to_string()))?
        {
            return Ok(());
        }
        let root = self.blobs.root().to_owned();
        let blobs = self.blobs.clone();
        let (producer, frame, blob, length) = (
            producer.to_owned(),
            frame.to_owned(),
            material.blob.clone(),
            material.length,
        );
        if !material.chunks.is_empty() {
            let chunks = material.chunks.clone();
            let names: Vec<_> = chunks.iter().map(|chunk| chunk.blob.clone()).collect();
            let located = self
                .blobs
                .locate_many(&mut self.conn, &names)
                .await
                .map_err(|error| Check::Unavailable(error.to_string()))?;
            return tokio::task::spawn_blocking(move || {
                let mut parts = Vec::with_capacity(chunks.len());
                for (chunk, located) in chunks.into_iter().zip(located) {
                    let bytes = match located {
                        Some(located)
                            if blobs
                                .available(&located)
                                .map_err(|error| Check::Unavailable(error.to_string()))? =>
                        {
                            sinex_store::blobs::ChunkBytes::Located(located)
                        }
                        _ => sinex_store::blobs::ChunkBytes::Prepared(
                            frame_bytes::prepared(
                                &root,
                                &producer,
                                &frame,
                                &chunk.blob,
                                chunk.length,
                            )
                            .map_err(check_bytes)?,
                        ),
                    };
                    parts.push((chunk.blob, bytes));
                }
                blobs
                    .put_chunks(&blob, length, parts)
                    .map(drop)
                    .map_err(|error| match error {
                        sinex_store::Error::Invalid(reason) => Check::Bytes(reason),
                        other => Check::Unavailable(other.to_string()),
                    })
            })
            .await
            .map_err(|error| Check::Unavailable(error.to_string()))?;
        }
        tokio::task::spawn_blocking(move || {
            let prepared = frame_bytes::prepared(&root, &producer, &frame, &blob, length)
                .map_err(check_bytes)?;
            let stored = blobs
                .put_prepared(prepared)
                .map_err(|e| Check::Unavailable(e.to_string()))?;
            if stored != blob {
                return Err(Check::Bytes(format!(
                    "the frame bytes are {stored}, not {blob}"
                )));
            }
            Ok(())
        })
        .await
        .map_err(|e| Check::Unavailable(e.to_string()))?
    }

    /// Remove the frame directory of a recorded frame.
    pub(super) fn discard(&self, producer: &str, frame: &str) {
        if let Err(error) = frame_bytes::discard(self.blobs.root(), producer, frame) {
            eprintln!("sinexd: removing the directory of frame {frame} from {producer}: {error}");
        }
    }
}

fn check_bytes(error: frame_bytes::Error) -> Check {
    match error {
        frame_bytes::Error::Invalid(reason) => Check::Malformed(reason),
        frame_bytes::Error::Mismatch(reason) => Check::Bytes(reason),
        frame_bytes::Error::Storage(error) => Check::Unavailable(error.to_string()),
        frame_bytes::Error::Permissions(reason) => Check::Unavailable(reason),
    }
}
