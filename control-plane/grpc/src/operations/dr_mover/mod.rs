/// The client agent-dr reaches a mover with.
pub mod client;
/// The server a mover answers its jobs from.
pub mod server;
/// The operations a mover serves.
pub mod traits;

#[cfg(test)]
mod tests;

/// The largest message either side of a job accepts.
///
/// An upload answers one entry per chunk the snapshot holds and a download is asked for one
/// per chunk to fetch, about forty bytes each, so a reply grows with the volume rather than
/// with the cycle: 64MiB is some 1.6 million chunks, which at the default 4MiB chunk is a
/// volume of over 6TiB read whole.
pub const MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024;
