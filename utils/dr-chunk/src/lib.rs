//! How a disaster recovery chunk is named and framed in the store.
//!
//! The source mover, the destination mover and any in-engine copier all have to agree on
//! this byte for byte, so it lives here once rather than in each of them. It is kept to
//! what that agreement needs - no store, no runtime - so that anything which handles a
//! chunk can take it.
//!
//! A chunk is named by a [`Checksum`]: the digest of its *plain* contents, as they are
//! before any encoding, under the relationship's [`HashAlgorithm`]. The name is
//! therefore independent of how the bytes were encoded on the way to the store, and the
//! same data encoded two ways is the same object. That frees the encoding and binds the
//! hash: a codec can be adopted with no migration, while a different hash renames every
//! chunk at once.
//!
//! What is stored under that name is a [`Header`] and then the payload - see [`encode`]
//! and [`decode`]. The header says how the payload was encoded, with [`Codec::None`] a
//! value in its own right rather than the absence of one.

#![deny(missing_docs)]

mod checksum;
mod error;
mod hash;
mod object;

pub use checksum::{Checksum, ChecksumError};
pub use error::ChunkError;
pub use hash::HashAlgorithm;
pub use object::{decode, encode, Codec, Encoded, Header};
