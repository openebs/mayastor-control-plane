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
//! Under `SyntheticFull` a point also has a second object, `pits/<seq>/full`: every chunk
//! of the point before that its cycle did not change, as many as the point's `carried`
//! says. The two are disjoint and their union is the whole layout. `full` is a separate
//! object so that a destination one point behind, which needs only `changed`, never
//! fetches it. It holds the packed records raw, with no header and no base64, or a JSON
//! array in the readable form, told apart by its first byte: `[` for an array, and for
//! packed records the low byte of the first offset, which is zero whenever the chunk size
//! is a multiple of 256. Were it not, a misread `full` is refused, never read wrong.

use crate::{
    error::{Error, MalformedError, RefusedError, Result, UnencodablePointSnafu},
    side::last_segment,
    Checksum, ChunkRef, DrStore, HashAlgorithm, Layout, PitId, Side, VERSION,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, Snafu};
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
    /// How many chunks its `full` holds: zero when it has none, as under `IncrementalOnly`.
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
    #[snafu(display("the point says it carried {carried} chunks and full holds {full}"))]
    Carried { carried: u64, full: usize },
    #[snafu(display("the chunk at offset {offset} is both changed and carried"))]
    Overlap { offset: u64 },
    #[snafu(display("full is not a chunk list: {reason}"))]
    Full { reason: String },
}

/// Bytes in one record of a packed chunk list: the offset, then the digest.
fn record_len(hash: HashAlgorithm) -> usize {
    OFFSET + hash.width()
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

    /// That `changed` is what a reader accepts.
    fn check(&self, hash: HashAlgorithm) -> Result<(), PointError> {
        self.check_list(&self.changed, hash)
    }

    /// Every chunk of the volume at this point: `changed` and `full` merged by offset.
    /// Refused if they name the same offset, which would leave a restore two answers for
    /// one chunk.
    pub fn chunks(&self, full: &DrPitFull) -> Result<Vec<ChunkRef>, PointError> {
        let mut chunks = Vec::with_capacity(self.changed.len() + full.len());
        let (mut changed, mut carried) = (self.changed.iter().peekable(), full.0.iter().peekable());
        loop {
            let next = match (changed.peek(), carried.peek()) {
                (Some(a), Some(b)) if a.offset == b.offset => {
                    return OverlapSnafu { offset: a.offset }.fail()
                }
                (Some(a), Some(b)) if a.offset < b.offset => changed.next(),
                (_, Some(_)) => carried.next(),
                (Some(_), None) => changed.next(),
                (None, None) => break,
            };
            chunks.extend(next.cloned());
        }
        Ok(chunks)
    }

    /// `carried` as this point's `full`: the count it claims, and in shape for it.
    fn check_full(&self, carried: &[ChunkRef], hash: HashAlgorithm) -> Result<(), PointError> {
        if self.carried != carried.len() as u64 {
            return CarriedSnafu {
                carried: self.carried,
                full: carried.len(),
            }
            .fail();
        }
        self.check_list(carried, hash)
    }

    /// One list: a chunk size to align to, and every entry of the right width,
    /// ascending, aligned and inside the volume.
    fn check_list(&self, list: &[ChunkRef], hash: HashAlgorithm) -> Result<(), PointError> {
        if self.chunk_size == 0 {
            return ChunkSizeSnafu.fail();
        }
        let mut previous = None;
        for ChunkRef { offset, checksum } in list {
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

/// `sides/<side>/<cluster-uid>/pits/<seq>/full`: what a `SyntheticFull` point carried
/// from the point before, ascending by offset.
///
/// It has no header of its own: what it is checked against - how many records, the
/// chunk size and the volume's - is its point's, so encoding and decoding it take the
/// point.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DrPitFull(Vec<ChunkRef>);

impl DrPitFull {
    /// What a point carries: every chunk of the point before's layout at an offset its
    /// own cycle did not change. Both ascending by offset.
    pub fn carry(previous: &[ChunkRef], changed: &[ChunkRef]) -> Self {
        let mut changed = changed.iter().map(|entry| entry.offset).peekable();
        Self(
            previous
                .iter()
                .filter(|entry| {
                    while changed.next_if(|offset| *offset < entry.offset).is_some() {}
                    changed.peek() != Some(&entry.offset)
                })
                .cloned()
                .collect(),
        )
    }

    /// The carried chunks.
    pub fn entries(&self) -> &[ChunkRef] {
        &self.0
    }

    /// How many chunks it carries: what its point's `carried` says.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether it carries nothing, in which case it is not written.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// As the store holds it: the packed records raw, or a readable array.
    /// Refused unless it holds as many records as `point` says it carried, and
    /// is in shape for it.
    pub fn encode(
        &self,
        point: &DrPit,
        hash: HashAlgorithm,
        form: ListForm,
    ) -> Result<Bytes, PointError> {
        point.check_full(&self.0, hash)?;
        match form {
            ListForm::Packed => pack(&self.0, hash).map(Bytes::from),
            ListForm::Json => serde_json::to_vec(&self.0)
                .map(Bytes::from)
                .map_err(|error| PointError::Full {
                    reason: error.to_string(),
                }),
        }
    }

    /// `point`'s `full` as the store holds it, in either form.
    pub fn decode(data: &[u8], point: &DrPit, hash: HashAlgorithm) -> Result<Self, PointError> {
        let entries = match data.first() {
            Some(b'[') => serde_json::from_slice(data).map_err(|error| PointError::Full {
                reason: error.to_string(),
            })?,
            _ => unpack(data, hash)?,
        };
        point.check_full(&entries, hash)?;
        Ok(Self(entries))
    }
}

impl From<Vec<ChunkRef>> for DrPitFull {
    fn from(entries: Vec<ChunkRef>) -> Self {
        Self(entries)
    }
}

/// A chunk list as packed records, each the offset little-endian and then the digest.
///
/// Refuses a digest of another width, which a reader would split at the wrong place.
pub fn pack(entries: &[ChunkRef], hash: HashAlgorithm) -> Result<Vec<u8>, PointError> {
    let mut packed = Vec::with_capacity(entries.len() * record_len(hash));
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
    let record = record_len(hash);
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
    /// Publish a point under its writer's subtree: its `full` when it carried anything,
    /// and then the point. In that order, so a point that is there has its `full`.
    async fn put_point(
        &self,
        layout: &Layout,
        side: &Side,
        point: &DrPit,
        full: &DrPitFull,
        hash: HashAlgorithm,
        form: ListForm,
    ) -> Result<()> {
        if point.id.writer != side.cluster {
            return Err(RefusedError::PointOfOtherSide {
                writer: point.id.writer.clone(),
                side: side.clone(),
            }
            .into());
        }
        let seq = point.id.seq;
        // Both encoded before either is written, so a refused point writes nothing.
        let data = point
            .encode(hash, form)
            .context(UnencodablePointSnafu { seq })?;
        let full_data = full
            .encode(point, hash, form)
            .context(UnencodablePointSnafu { seq })?;
        if !full.is_empty() {
            self.put(&layout.full(&side.cluster, &side.uid, seq), full_data)
                .await?;
        }
        self.put(&layout.point(&side.cluster, &side.uid, seq), data)
            .await
            .map(|_| ())
    }

    /// Every sequence a side has a point's subtree under, ascending.
    ///
    /// One delimited listing of the side's `pits/`, so it costs a name per point and
    /// not one per chunk under them. A subtree is not a commit: a cycle in progress
    /// writes under its sequence before it writes the point, so a caller after the
    /// committed points bounds this by the side's `head`. A name under `pits/` that is
    /// not a sequence is refused, since nothing but this layout writes there.
    async fn point_seqs(&self, layout: &Layout, side: &Side) -> Result<Vec<u64>> {
        let pits = layout.pits(&side.cluster, &side.uid);
        let mut seqs = self
            .list_dirs(&pits)
            .await?
            .into_iter()
            .map(|dir| {
                last_segment(&dir)
                    .parse()
                    .map_err(|_| Error::malformed(&dir, MalformedError::NotASeq))
            })
            .collect::<Result<Vec<u64>>>()?;
        // The padding sorts them already, on a store that lists in key order.
        seqs.sort_unstable();
        Ok(seqs)
    }

    /// A side's point, if it has published one under that sequence. As for the side
    /// documents, one that is there and cannot be read, or that names another writer or
    /// sequence than its key, is an error.
    async fn point(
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
        let point = DrPit::decode(&data, hash).map_err(|error| Error::malformed(&key, error))?;
        if point.id.writer != side.cluster || point.id.seq != seq {
            return Err(Error::malformed(
                key,
                MalformedError::OtherPoint {
                    writer: point.id.writer,
                    seq: point.id.seq,
                },
            ));
        }
        Ok(Some(point))
    }

    /// A side's point merged with its `full`: every chunk under `SyntheticFull`,
    /// and only `changed` under `IncrementalOnly`. The `full` is fetched only when the
    /// point says it carried something, and one that is then absent, or holds another
    /// count, is an error rather than an empty list.
    async fn point_chunks(
        &self,
        layout: &Layout,
        side: &Side,
        seq: u64,
        hash: HashAlgorithm,
    ) -> Result<Option<Vec<ChunkRef>>> {
        let Some(point) = self.point(layout, side, seq, hash).await? else {
            return Ok(None);
        };
        let full = match point.carried {
            0 => DrPitFull::default(),
            count => {
                let key = layout.full(&side.cluster, &side.uid, seq);
                let Some(data) = self.get_opt(&key).await? else {
                    // The point is what is wrong: it names a full that is not there.
                    return Err(Error::malformed(
                        layout.point(&side.cluster, &side.uid, seq),
                        MalformedError::NoFull { carried: count },
                    ));
                };
                DrPitFull::decode(&data, &point, hash)
                    .map_err(|error| Error::malformed(&key, error))?
            }
        };
        point
            .chunks(&full)
            .map(Some)
            .map_err(|error| Error::malformed(layout.point(&side.cluster, &side.uid, seq), error))
    }
}

impl<S: DrStore + ?Sized> Points for S {}
