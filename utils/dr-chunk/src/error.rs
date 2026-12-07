//! What goes wrong naming a chunk or reading one back.

use crate::{Checksum, HashAlgorithm};
use snafu::Snafu;

/// A chunk that cannot be named, or an object that is not the chunk it is stored as.
#[allow(missing_docs)]
#[derive(Debug, Snafu, PartialEq, Eq)]
#[snafu(visibility(pub(crate)))]
pub enum ChunkError {
    #[snafu(display("nothing names a chunk with {hash:?} yet"))]
    Unhashable { hash: HashAlgorithm },
    #[snafu(display("an object of {len} bytes is shorter than a chunk header"))]
    Short { len: usize },
    #[snafu(display("an object starting {got:02x?} is not a chunk"))]
    Magic { got: [u8; 4] },
    #[snafu(display("a chunk header of version {version} is not one this reader knows"))]
    Version { version: u8 },
    #[snafu(display("a chunk encoded with codec {codec} is not one this reader knows"))]
    Codec { codec: u8 },
    #[snafu(display("a chunk of {plain_len} bytes decoded to {len}"))]
    Length { plain_len: u64, len: usize },
    #[snafu(display("the chunk stored as {name} holds {got}"))]
    Mismatch { name: Checksum, got: Checksum },
}
