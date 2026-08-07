//! Backfill + poll loop. Logs only signal *which* address changed; state is
//! always re-read via `solvers(addr)`, so lossy event payloads and shallow
//! reorgs self-heal.

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use alloy::primitives::Address;
use alloy::providers::Provider;
use alloy::rpc::types::{Filter, Log};
use alloy::sol_types::SolEvent;
use tracing::{debug, info, warn};

use crate::abi::KageRegistry::SolverRegistered;
use crate::{Error, RegistryIndexer, Solver, SolverStatus, SyncState};

// ponytail: fixed chunk size, no adaptive shrinking on provider limits.
const CHUNK_SIZE: u64 = 10_000;
const HYDRATE_BATCH: usize = 10;
const RETRIES: usize = 3;

fn chunks(from: u64, to: u64, size: u64) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    let mut start = from;
    while start <= to {
        let end = (start + size - 1).min(to);
        out.push((start, end));
        start = end + 1;
    }
    out
}

/// Every KageRegistry event indexes the solver address as topic1.
fn touched_address(log: &Log) -> Option<Address> {
    log.topics().get(1).map(|t| Address::from_word(*t))
}

async fn get_logs_retry(indexer: &RegistryIndexer, filter: &Filter) -> Result<Vec<Log>, Error> {
    let mut delay = std::time::Duration::from_secs(1);
    for attempt in 1..=RETRIES {
        match indexer.provider.get_logs(filter).await {
            Ok(logs) => return Ok(logs),
            Err(e) if attempt < RETRIES => {
                warn!(attempt, error = %e, "get_logs failed, retrying");
                tokio::time::sleep(delay).await;
                delay *= 2;
            }
            Err(e) => return Err(e.into()),
        }
    }
    unreachable!()
}

/// `Ok(None)` = status None on-chain (never registered).
async fn fetch_solver(indexer: &RegistryIndexer, addr: Address) -> Result<Option<Solver>, Error> {
    let p = indexer.registry().solvers(addr).call().await?;
    Ok(SolverStatus::from_u8(p.status).map(|status| Solver {
        address: addr,
        noise_key: p.noiseKey,
        staked_amount: p.stakedAmount,
        unlock_time: p.unlockTime.saturating_to(),
        status,
        frozen: p.frozen,
    }))
}

pub(crate) async fn backfill(indexer: &Arc<RegistryIndexer>) -> Result<u64, Error> {
    let cfg = &indexer.config;
    let head = indexer.provider.get_block_number().await?;
    let target = head.saturating_sub(cfg.confirmations);

    let mut candidates = BTreeSet::new();
    for (from, to) in chunks(cfg.deploy_block, target, CHUNK_SIZE) {
        let filter = Filter::new()
            .address(cfg.registry_address)
            .event_signature(SolverRegistered::SIGNATURE_HASH)
            .from_block(from)
            .to_block(to);
        for log in get_logs_retry(indexer, &filter).await? {
            candidates.extend(touched_address(&log));
        }
        debug!(from, to, candidates = candidates.len(), "backfill chunk");
    }

    let candidates: Vec<Address> = candidates.into_iter().collect();
    for batch in candidates.chunks(HYDRATE_BATCH) {
        let profiles =
            futures::future::try_join_all(batch.iter().map(|a| fetch_solver(indexer, *a))).await?;
        let mut state = indexer.state.write().unwrap();
        state.extend(profiles.into_iter().flatten().map(|s| (s.address, s)));
    }

    let mirrored = indexer.state.read().unwrap().len();
    let registered = indexer
        .state
        .read()
        .unwrap()
        .values()
        .filter(|s| s.status == SolverStatus::Registered)
        .count();
    let on_chain_count: u64 = indexer
        .registry()
        .solverCount()
        .call()
        .await?
        .saturating_to();
    if registered as u64 != on_chain_count {
        warn!(
            mirrored_registered = registered,
            on_chain_count, "solverCount mismatch after backfill (race with new blocks is benign)"
        );
    }
    info!(mirrored, synced_to = target, "backfill complete");
    Ok(target)
}

/// Backfill (retrying until it succeeds), then poll. Never returns an error:
/// failures land in `SyncState::Error` and are retried.
pub(crate) async fn run(indexer: Weak<RegistryIndexer>) {
    loop {
        // Weak: the task must not keep the indexer alive after callers drop it.
        let Some(strong) = indexer.upgrade() else {
            return;
        };
        let retry_after = strong.config.poll_interval;
        match backfill(&strong).await {
            Ok(synced_to) => {
                strong.last_block.store(synced_to, Ordering::SeqCst);
                strong.set_state(SyncState::Active);
                break;
            }
            Err(e) => {
                warn!(error = %e, "backfill failed; retrying");
                strong.set_state(SyncState::Error(e.to_string()));
            }
        }
        drop(strong);
        tokio::time::sleep(retry_after).await;
    }
    poll_loop(indexer).await;
}

async fn poll_loop(indexer: Weak<RegistryIndexer>) {
    let Some(strong) = indexer.upgrade() else {
        return;
    };
    let mut interval = tokio::time::interval(strong.config.poll_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    drop(strong);

    loop {
        interval.tick().await;
        let Some(indexer) = indexer.upgrade() else {
            return;
        };
        match tick(&indexer).await {
            Ok(()) => indexer.set_state(SyncState::Active),
            Err(e) => {
                warn!(error = %e, "poll tick failed; retrying next tick");
                indexer.set_state(SyncState::Error(e.to_string()));
            }
        }
    }
}

// Cursor advances only after a fully successful tick, so errors self-heal.
async fn tick(indexer: &Arc<RegistryIndexer>) -> Result<(), Error> {
    let head = indexer.provider.get_block_number().await?;
    let target = head.saturating_sub(indexer.config.confirmations);
    let last = indexer.last_block.load(Ordering::SeqCst);
    if target <= last {
        return Ok(());
    }

    let mut touched = BTreeSet::new();
    for (from, to) in chunks(last + 1, target, CHUNK_SIZE) {
        let filter = Filter::new()
            .address(indexer.config.registry_address)
            .from_block(from)
            .to_block(to);
        for log in get_logs_retry(indexer, &filter).await? {
            touched.extend(touched_address(&log));
        }
    }

    for addr in touched {
        if let Some(solver) = fetch_solver(indexer, addr).await? {
            debug!(%addr, status = ?solver.status, "solver updated");
            indexer.upsert(solver, target);
        }
    }
    indexer.last_block.store(target, Ordering::SeqCst);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::primitives::{b256, B256};

    #[test]
    fn chunk_math() {
        assert_eq!(chunks(0, 25, 10), vec![(0, 9), (10, 19), (20, 25)]);
        assert_eq!(chunks(5, 5, 10), vec![(5, 5)]);
        assert_eq!(chunks(10, 9, 10), vec![]);
        assert_eq!(chunks(0, 9, 10), vec![(0, 9)]);
    }

    #[test]
    fn status_mapping() {
        assert_eq!(SolverStatus::from_u8(0), None);
        assert_eq!(SolverStatus::from_u8(1), Some(SolverStatus::Registered));
        assert_eq!(SolverStatus::from_u8(2), Some(SolverStatus::InCooldown));
        assert_eq!(SolverStatus::from_u8(3), Some(SolverStatus::Deregistered));
        assert_eq!(SolverStatus::from_u8(4), None);
    }

    #[test]
    fn touched_address_extraction() {
        let solver = b256!("000000000000000000000000aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        let mut log = Log::default();
        log.inner.data = alloy::primitives::LogData::new_unchecked(
            vec![SolverRegistered::SIGNATURE_HASH, solver],
            Default::default(),
        );
        assert_eq!(touched_address(&log), Some(Address::from_word(solver)));

        let mut bare = Log::default();
        bare.inner.data =
            alloy::primitives::LogData::new_unchecked(vec![B256::ZERO], Default::default());
        assert_eq!(touched_address(&bare), None);
    }
}
