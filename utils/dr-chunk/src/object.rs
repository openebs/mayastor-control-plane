//! What is stored under a chunk's name.
//!
//! ```text
//! ┌──────────────┬─────────┬──────────┬────────────────┬─────────┐
//! │ magic        │ version │ codec    │ plain_len      │ payload │
//! │ 4 bytes      │ u8      │ u8       │ u64, LE        │         │
//! └──────────────┴─────────┴──────────┴────────────────┴─────────┘
//! ```
//!
//! The header is a fixed 14 bytes ahead of the payload. `codec` says how the payload
//! encodes the chunk, and `plain_len` how long the chunk is once decoded, so a reader
//! can size its buffer and tell a truncated object from a short chunk before it hashes
//! anything. `version` is that of this layout. A reader refuses a version or a codec it
//! does not know rather than guess at it.
//!
//! The name is never in the object: it is the key, and decoding checks the contents
//! against it, which is what turns store corruption and a truncated transfer into an
//! error rather than data written to a volume.

use crate::{
    error::{CodecSnafu, LengthSnafu, MagicSnafu, MismatchSnafu, ShortSnafu, VersionSnafu},
    Checksum, ChunkError, HashAlgorithm,
};
use bytes::Bytes;
use snafu::ensure;

/// Where each header field starts.
const VERSION_AT: usize = Header::MAGIC.len();
const CODEC_AT: usize = VERSION_AT + 1;
const PLAIN_LEN_AT: usize = CODEC_AT + 1;

/// How a payload encodes its chunk.
///
/// Each value is a byte in the header, and a value once written is never reused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Codec {
    /// The payload is the chunk itself. The only codec so far; once a compressing one is
    /// adopted, still the one for a chunk it would not shrink.
    None = 0,
}

impl Codec {
    /// The codec a header byte names, if any.
    fn from_id(id: u8) -> Option<Self> {
        match id {
            0 => Some(Self::None),
            _ => None,
        }
    }
}

/// The header of a stored chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    /// How the payload encodes the chunk.
    pub codec: Codec,
    /// Bytes in the plain chunk.
    pub plain_len: u64,
}

impl Header {
    /// What a stored chunk starts with.
    pub const MAGIC: [u8; 4] = *b"DRCK";
    /// The header layout this crate writes, and the only one it reads.
    pub const VERSION: u8 = 1;
    /// Bytes in a header.
    pub const LEN: usize = PLAIN_LEN_AT + size_of::<u64>();

    /// As it is stored, at the current [`Header::VERSION`].
    pub fn to_bytes(self) -> [u8; Self::LEN] {
        let mut header = [0; Self::LEN];
        header[..VERSION_AT].copy_from_slice(&Self::MAGIC);
        header[VERSION_AT] = Self::VERSION;
        header[CODEC_AT] = self.codec as u8;
        header[PLAIN_LEN_AT..].copy_from_slice(&self.plain_len.to_le_bytes());
        header
    }

    /// The header an object starts with, refused unless it is one this reader knows.
    pub fn parse(object: &[u8]) -> Result<Self, ChunkError> {
        let Some(header) = object.first_chunk::<{ Self::LEN }>() else {
            return ShortSnafu { len: object.len() }.fail();
        };
        let [m0, m1, m2, m3, version, codec, plain_len @ ..] = *header;
        let magic = [m0, m1, m2, m3];
        ensure!(magic == Self::MAGIC, MagicSnafu { got: magic });
        ensure!(version == Self::VERSION, VersionSnafu { version });
        let Some(codec) = Codec::from_id(codec) else {
            return CodecSnafu { codec }.fail();
        };
        Ok(Self {
            codec,
            plain_len: u64::from_le_bytes(plain_len),
        })
    }
}

/// A chunk as it is stored, and the name it is stored under.
#[derive(Clone, Debug)]
pub struct Encoded {
    checksum: Checksum,
    header: Bytes,
    payload: Bytes,
}

impl Encoded {
    /// The name to store it under.
    pub fn checksum(&self) -> Checksum {
        self.checksum
    }

    /// Bytes in the stored object.
    pub fn size(&self) -> usize {
        self.header.len() + self.payload.len()
    }

    /// The object as its header and then its payload, which a store can take as one
    /// object without the payload being copied.
    pub fn into_parts(self) -> [Bytes; 2] {
        [self.header, self.payload]
    }

    /// The object in one buffer, which copies the payload.
    pub fn to_bytes(&self) -> Bytes {
        [&self.header[..], &self.payload[..]].concat().into()
    }
}

/// `plain` as it is stored, encoded with `codec`, and the [`Checksum`] that names it.
pub fn encode(plain: Bytes, hash: HashAlgorithm, codec: Codec) -> Result<Encoded, ChunkError> {
    let checksum = Checksum::of(hash, &plain)?;
    let header = Header {
        codec,
        plain_len: plain.len() as u64,
    };
    let payload = match codec {
        Codec::None => plain,
    };
    Ok(Encoded {
        checksum,
        header: Bytes::copy_from_slice(&header.to_bytes()),
        payload,
    })
}

/// The chunk an object stored as `name` holds, refused unless its contents are what
/// `name` says.
///
/// Under [`Codec::None`] the chunk is a slice of `object`, not a copy.
pub fn decode(object: Bytes, name: &Checksum, hash: HashAlgorithm) -> Result<Bytes, ChunkError> {
    let header = Header::parse(&object)?;
    let payload = object.slice(Header::LEN..);
    let plain = match header.codec {
        Codec::None => payload,
    };
    ensure!(
        plain.len() as u64 == header.plain_len,
        LengthSnafu {
            plain_len: header.plain_len,
            len: plain.len(),
        }
    );
    let got = Checksum::of(hash, &plain)?;
    ensure!(got == *name, MismatchSnafu { name: *name, got });
    Ok(plain)
}
