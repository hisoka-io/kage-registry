//! In-memory mirror of the on-chain KageRegistry solver set.

mod abi;
mod indexer;
mod sync;
mod types;

pub use indexer::RegistryIndexer;
pub use types::{Config, Error, Solver, SolverStatus, SolverUpdate, SyncState};
