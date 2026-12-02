//! A recovery point as the store holds it.
//!
//! A point is `pits/<seq>/point`: a JSON header, and the chunks its cycle changed. The
//! header is a fixed handful of fields at any scale and is the half anyone reads by hand,
//! so it stays plain JSON. The chunk list is the only part of a point whose size follows
//! the volume, so it is not: each entry is a fixed-width record, the offset as 8 bytes
//! little-endian and then the digest, 40 bytes at 256 bits and 72 at 512, base64'd to sit
//! inside the header as a string. As JSON an entry costs about 119 bytes.
//!
//! [`ListForm::Json`] writes the list as a readable array instead, for debugging. Reading
//! never depends on it: a packed list is a string and a readable one an array, so either
//! reads back without being told which, and a store may hold both at once.
//!
//! The records carry no width of their own, so reading one takes the relationship's
//! [`HashAlgorithm`]. A list is checked before it is written and after it is read - whole
//! records only, digests of that width, offsets ascending, chunk-aligned and inside the
//! volume. A truncated list that decoded as a short one would silently hand back a layout
//! missing most of the volume, and a writer that could write what its reader refuses
//! would find out a cycle too late.
//!
//! The point carries what its cycle changed and nothing else. The `full` half, the chunks
//! carried from the point before, comes with `SyntheticFull`.

use crate::{
    error::{Error, Result},
    Checksum, ChunkRef, DrStore, HashAlgorithm, Layout, PitId, Side, VERSION,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use snafu::Snafu;
use uuid::Uuid;

/// Bytes in a record's offset.
const OFFSET: usize = 8;

/// `sides/<side>/<cluster-uid>/pits/<seq>/point`: a recovery point.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrPit {
    /// The schema version of the agent that wrote this.
    pub version: u32,
    /// The side that wrote it and its sequence there.
    pub id: PitId,
    /// The relationship.
    pub dr: Uuid,
    /// The writer's epoch when it committed this point.
    pub epoch: u64,
    /// The volume's size at this point. Grows on resize; the destination grows to match.
    pub volume_size: u64,
    /// The writer's unit: every offset is a multiple of it.
    pub chunk_size: u64,
    /// Bytes the chunks its cycle changed cover, as against `volume_size`.
    pub allocated: u64,
    /// How many chunks the `full` half holds. Zero until there is one.
    pub carried: u64,
    /// The volume snapshot this point was taken from.
    pub snapshot: Uuid,
    /// The replica snapshot actually read.
    pub replica_snapshot: Uuid,
    /// What the cycle that produced this point changed, ascending by offset.
    ///
    /// Skipped by serde: [`DrPit::encode`] writes it into the header itself, in the
    /// [`ListForm`] it is asked for.
    #[serde(skip)]
    pub changed: Vec<ChunkRef>,
}

/// How a chunk list is written.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ListForm {
    /// Fixed-width records. What a point is written as.
    #[default]
    Packed,
    /// A readable array, at about three times the size. For debugging.
    Json,
}

/// A point or a chunk list that is not what it should be.
#[allow(missing_docs)]
#[derive(Clone, Debug, Snafu, PartialEq, Eq)]
#[snafu(visibility(pub(crate)))]
pub enum PointError {
    #[snafu(display("not a point: {reason}"))]
    Header { reason: String },
    #[snafu(display("the chunk list is not base64: {reason}"))]
    Base64 { reason: String },
    #[snafu(display(
        "the chunk list is {len} bytes, not a whole number of {record}-byte records"
    ))]
    Length { len: usize, record: usize },
    #[snafu(display(
        "the chunk at offset {offset} is named by a {got}-byte digest, not {expected}"
    ))]
    Width {
        offset: u64,
        expected: usize,
        got: usize,
    },
    #[snafu(display("the chunk at offset {offset} follows one at {previous}: not ascending"))]
    Order { offset: u64, previous: u64 },
    #[snafu(display("the chunk at offset {offset} is not on a {chunk_size}-byte boundary"))]
    Alignment { offset: u64, chunk_size: u64 },
    #[snafu(display("the chunk at offset {offset} is past the volume's {volume_size} bytes"))]
    Bounds { offset: u64, volume_size: u64 },
    #[snafu(display("a chunk size of zero"))]
    ChunkSize,
}

impl HashAlgorithm {
    /// Bytes in the digest it names a chunk with.
    pub fn width(self) -> usize {
        match self {
            Self::Blake3 => 32,
            Self::Blake2b512 => 64,
        }
    }

    /// Bytes in one record of a packed chunk list.
    pub fn record(self) -> usize {
        OFFSET + self.width()
    }
}

/// The header as written: the fields, and the list beside them in whichever form.
#[derive(Serialize)]
struct Written<'a> {
    #[serde(flatten)]
    header: &'a DrPit,
    changed: List<'a>,
}

/// A list as it sits in the header.
#[derive(Serialize)]
#[serde(untagged)]
enum List<'a> {
    Packed(String),
    Json(&'a [ChunkRef]),
}

/// The header as read: the fields, and the list left as it came until it is known
/// which form it is in.
#[derive(Deserialize)]
struct Read {
    #[serde(flatten)]
    header: DrPit,
    changed: serde_json::Value,
}

impl DrPit {
    /// A point of this schema version, with nothing carried and nothing changed: what a
    /// writer fills in.
    pub fn new(
        id: PitId,
        dr: Uuid,
        epoch: u64,
        volume_size: u64,
        chunk_size: u64,
        snapshot: Uuid,
        replica_snapshot: Uuid,
    ) -> Self {
        Self {
            version: VERSION,
            id,
            dr,
            epoch,
            volume_size,
            chunk_size,
            allocated: 0,
            carried: 0,
            snapshot,
            replica_snapshot,
            changed: Vec::new(),
        }
    }

    /// The point as the store holds it.
    pub fn encode(&self, hash: HashAlgorithm, form: ListForm) -> Result<Bytes, PointError> {
        self.check(hash)?;
        let changed = match form {
            ListForm::Packed => List::Packed(STANDARD.encode(pack(&self.changed, hash)?)),
            ListForm::Json => List::Json(&self.changed),
        };
        let written = Written {
            header: self,
            changed,
        };
        serde_json::to_vec(&written)
            .map(Bytes::from)
            .map_err(|error| PointError::Header {
                reason: error.to_string(),
            })
    }

    /// A point as the store holds it, its list in either form.
    pub fn decode(data: &[u8], hash: HashAlgorithm) -> Result<Self, PointError> {
        let not_a_point = |error: serde_json::Error| PointError::Header {
            reason: error.to_string(),
        };
        let Read {
            mut header,
            changed,
        } = serde_json::from_slice(data).map_err(not_a_point)?;
        header.changed = match changed {
            serde_json::Value::String(packed) => {
                let packed = STANDARD
                    .decode(packed)
                    .map_err(|error| PointError::Base64 {
                        reason: error.to_string(),
                    })?;
                unpack(&packed, hash)?
            }
            json => serde_json::from_value(json).map_err(not_a_point)?,
        };
        header.check(hash)?;
        Ok(header)
    }

    /// That the list is what a reader accepts: right width, ascending, aligned, inside.
    fn check(&self, hash: HashAlgorithm) -> Result<(), PointError> {
        if self.chunk_size == 0 {
            return ChunkSizeSnafu.fail();
        }
        let mut previous = None;
        for ChunkRef { offset, checksum } in &self.changed {
            let offset = *offset;
            let got = checksum.digest().len();
            if got != hash.width() {
                return WidthSnafu {
                    offset,
                    expected: hash.width(),
                    got,
                }
                .fail();
            }
            if let Some(previous) = previous.filter(|previous| *previous >= offset) {
                return OrderSnafu { offset, previous }.fail();
            }
            if !offset.is_multiple_of(self.chunk_size) {
                return AlignmentSnafu {
                    offset,
                    chunk_size: self.chunk_size,
                }
                .fail();
            }
            if offset >= self.volume_size {
                return BoundsSnafu {
                    offset,
                    volume_size: self.volume_size,
                }
                .fail();
            }
            previous = Some(offset);
        }
        Ok(())
    }
}

/// A chunk list as packed records, each the offset little-endian and then the digest.
///
/// Refuses a digest of another width, which a reader would split at the wrong place.
pub fn pack(entries: &[ChunkRef], hash: HashAlgorithm) -> Result<Vec<u8>, PointError> {
    let mut packed = Vec::with_capacity(entries.len() * hash.record());
    for ChunkRef { offset, checksum } in entries {
        let digest = checksum.digest();
        if digest.len() != hash.width() {
            return WidthSnafu {
                offset: *offset,
                expected: hash.width(),
                got: digest.len(),
            }
            .fail();
        }
        packed.extend_from_slice(&offset.to_le_bytes());
        packed.extend_from_slice(digest);
    }
    Ok(packed)
}

/// Packed records back into a chunk list. Anything but a whole number of them is
/// refused, never read as a shorter list.
pub fn unpack(packed: &[u8], hash: HashAlgorithm) -> Result<Vec<ChunkRef>, PointError> {
    let record = hash.record();
    if !packed.len().is_multiple_of(record) {
        return LengthSnafu {
            len: packed.len(),
            record,
        }
        .fail();
    }
    Ok(packed
        .chunks_exact(record)
        .map(|record| {
            let (offset, digest) = record.split_at(OFFSET);
            let offset = u64::from_le_bytes(offset.try_into().expect("split at the offset"));
            let checksum = match hash {
                HashAlgorithm::Blake3 => {
                    Checksum::from(<[u8; 32]>::try_from(digest).expect("a record's width"))
                }
                HashAlgorithm::Blake2b512 => {
                    Checksum::from(<[u8; 64]>::try_from(digest).expect("a record's width"))
                }
            };
            ChunkRef { offset, checksum }
        })
        .collect())
}

/// Publishing and reading points, over any store.
///
/// Each call names the side and the hash its relationship uses: the side because a
/// point names only the cluster that wrote it, and the hash because the records carry
/// no width of their own.
#[async_trait::async_trait]
pub trait Points: DrStore {
    /// Publish a point under its writer's subtree.
    async fn put_point(
        &self,
        layout: &Layout,
        side: &Side,
        point: &DrPit,
        hash: HashAlgorithm,
        form: ListForm,
    ) -> Result<()> {
        if point.id.writer != side.cluster {
            return Err(Error::Config {
                reason: format!(
                    "a point written by '{}' cannot be published as '{side}'",
                    point.id.writer
                ),
            });
        }
        let key = layout.point(&side.cluster, &side.uid, point.id.seq);
        let data = point.encode(hash, form).map_err(|error| Error::Config {
            reason: format!("could not encode point {}: {error}", point.id.seq),
        })?;
        self.put(&key, data).await.map(|_| ())
    }

    /// A side's point, if it has published one under that sequence. As for the side
    /// documents, one that is there and cannot be read, or that names another writer or
    /// sequence than its key, is an error.
    async fn get_point(
        &self,
        layout: &Layout,
        side: &Side,
        seq: u64,
        hash: HashAlgorithm,
    ) -> Result<Option<DrPit>> {
        let key = layout.point(&side.cluster, &side.uid, seq);
        let Some(data) = self.get_opt(&key).await? else {
            return Ok(None);
        };
        let malformed = |reason: String| Error::Malformed {
            key: key.clone(),
            reason,
        };
        let point = DrPit::decode(&data, hash).map_err(|error| malformed(error.to_string()))?;
        if point.id.writer != side.cluster || point.id.seq != seq {
            return Err(malformed(format!(
                "it is point {} of '{}'",
                point.id.seq, point.id.writer
            )));
        }
        Ok(Some(point))
    }
}

impl<S: DrStore + ?Sized> Points for S {}
