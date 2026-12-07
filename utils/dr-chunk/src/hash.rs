//! Which hash a relationship names its chunks with.

use serde::{Deserialize, Serialize};

/// The function whose digest names a chunk.
///
/// Fixed when a relationship is created, since a bucket's keys are its digests.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum HashAlgorithm {
    /// 32-byte names. The default.
    Blake3,
    /// 64-byte names. Specified, but nothing hashes with it yet.
    Blake2b512,
}

impl HashAlgorithm {
    /// Bytes in the digest it names a chunk with.
    pub fn width(self) -> usize {
        match self {
            Self::Blake3 => 32,
            Self::Blake2b512 => 64,
        }
    }
}
