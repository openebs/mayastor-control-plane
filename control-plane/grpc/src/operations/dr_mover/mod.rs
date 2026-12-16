/// The client agent-dr reaches a mover with.
pub mod client;
/// The client of agent-dr's registry of movers.
pub mod registry;
/// The servers a mover answers about its jobs from, and agent-dr keeps the movers'
/// registrations from.
pub mod server;
/// The operations a mover serves, and agent-dr's registry of movers.
pub mod traits;

#[cfg(test)]
mod tests;
