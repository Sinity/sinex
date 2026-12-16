//! Ordered JSON reply framing over an authenticated inbox. A reply is complete
//! only at its `End` frame.
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReplyFrame {
    Waiting {
        stream: String,
    },
    Data {
        stream: String,
        sequence: u64,
        offset: u64,
        #[serde(skip)]
        data: Vec<u8>,
    },
    End {
        stream: String,
        sequence: u64,
        total: u64,
        hash: String,
    },
    Abort {
        stream: String,
        code: String,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum FlowAck {
    Waiting { stream: String },
    Accepted { stream: String, sequence: u64 },
    Cancel { stream: String },
}
