use std::time::Duration;

use alloy::primitives::{Address, B256, U256};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid rpc url: {0}")]
    InvalidUrl(String),
    #[error("rpc transport error: {0}")]
    Rpc(#[from] alloy::transports::TransportError),
    #[error("contract call error: {0}")]
    Contract(#[from] alloy::contract::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SolverStatus {
    Registered,
    InCooldown,
    Deregistered,
}

impl SolverStatus {
    /// Contract enum: None=0, Registered=1, InCooldown=2, Deregistered=3.
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Registered),
            2 => Some(Self::InCooldown),
            3 => Some(Self::Deregistered),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Solver {
    pub address: Address,
    pub noise_key: B256,
    pub staked_amount: U256,
    pub unlock_time: u64,
    pub status: SolverStatus,
    pub frozen: bool,
}

impl Solver {
    /// Mirrors the contract's `isActiveSolver`.
    pub fn is_active(&self) -> bool {
        self.status == SolverStatus::Registered && !self.frozen
    }
}

/// Indexer health. `Error` is not terminal — backfill/polling keep retrying.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncState {
    /// Initial backfill in progress; queries return an incomplete set.
    Syncing,
    /// Backfilled and polling; the mirror is live.
    Active,
    /// Last chain operation failed; retries continue.
    Error(String),
}

/// Fresh state (re-read from chain, not event payloads) for a touched solver.
#[derive(Debug, Clone)]
pub struct SolverUpdate {
    pub solver: Solver,
    pub block: u64,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub rpc_url: String,
    pub registry_address: Address,
    pub deploy_block: u64,
    pub poll_interval: Duration,
    /// Blocks behind head to index; reorg safety lag.
    pub confirmations: u64,
}

impl Config {
    pub fn new(rpc_url: impl Into<String>, registry_address: Address, deploy_block: u64) -> Self {
        Self {
            rpc_url: rpc_url.into(),
            registry_address,
            deploy_block,
            poll_interval: Duration::from_secs(12),
            confirmations: 5,
        }
    }
}
