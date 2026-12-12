//! A source-shaped synthetic acquisition whose length and digest identify
//! the supplied bytes. The test owns the segment store when it uses one.
use sinex_model::{
    InputRef, MaterialId, MaterialRef, ObservationFacts, RevisionChange, SourceProgress,
};

pub(crate) fn progress(id: MaterialId, bytes: &[u8]) -> SourceProgress {
    SourceProgress {
        source: None,
        host: None,
        data_keys: vec![],
        binding: "synthetic".into(),
        input: InputRef {
            kind: "file".into(),
            locator: "/synthetic/input".into(),
            host: "synthetic".into(),
        },
        observation: ObservationFacts {
            changed: true,
            ..Default::default()
        },
        revision: RevisionChange::Appended,
        material: Some(MaterialRef {
            id,
            input: None,
            blob: format!("blake3:{}", blake3::hash(bytes).to_hex()),
            length: bytes.len() as u64,
            part_index: 0,
            previous_part: None,
            parser: "synthetic".into(),
            parser_version: 1,
            manifest: Default::default(),
        }),
        cursor: serde_json::Value::Null,
        carry: serde_json::Value::Null,
        memory: None,
    }
}
