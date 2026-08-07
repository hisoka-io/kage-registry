use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use alloy::primitives::Address;
use alloy::providers::{DynProvider, Provider, ProviderBuilder};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use crate::abi::KageRegistry;
use crate::{sync, Config, Error, Solver, SolverUpdate, SyncState};

pub struct RegistryIndexer {
    pub(crate) config: Config,
    pub(crate) provider: DynProvider,
    pub(crate) state: RwLock<HashMap<Address, Solver>>,
    pub(crate) sync_state: RwLock<SyncState>,
    pub(crate) last_block: AtomicU64,
    pub(crate) updates: broadcast::Sender<SolverUpdate>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl RegistryIndexer {
    /// Returns immediately; backfill + polling run in the background.
    /// Watch [`Self::state`] for `Syncing -> Active` (or `Error` while retrying).
    /// Only a bad URL fails here.
    pub async fn init(config: Config) -> Result<Arc<Self>, Error> {
        let url = config
            .rpc_url
            .parse()
            .map_err(|_| Error::InvalidUrl(config.rpc_url.clone()))?;
        // Explicit timeout: a stalled connection must error into the retry
        // path, not hang the poll loop forever (alloy's default has none).
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("reqwest client");
        let transport = alloy::transports::http::Http::with_client(client, url);
        let rpc = alloy::rpc::client::RpcClient::new(transport, false);
        let provider = ProviderBuilder::new().connect_client(rpc).erased();

        let (updates, _) = broadcast::channel(256);
        let indexer = Arc::new(Self {
            config,
            provider,
            state: RwLock::new(HashMap::new()),
            sync_state: RwLock::new(SyncState::Syncing),
            last_block: AtomicU64::new(0),
            updates,
            task: Mutex::new(None),
        });

        let task = tokio::spawn(sync::run(Arc::downgrade(&indexer)));
        *indexer.task.lock().unwrap() = Some(task);
        Ok(indexer)
    }

    /// Indexer health: `Syncing`, `Active`, or `Error` (still retrying).
    pub fn state(&self) -> SyncState {
        self.sync_state.read().unwrap().clone()
    }

    pub fn get_solver(&self, address: Address) -> Option<Solver> {
        self.state.read().unwrap().get(&address).cloned()
    }

    /// `Registered` and not frozen — the routable set.
    pub fn active_solvers(&self) -> Vec<Solver> {
        self.state
            .read()
            .unwrap()
            .values()
            .filter(|s| s.is_active())
            .cloned()
            .collect()
    }

    pub fn all_solvers(&self) -> Vec<Solver> {
        self.state.read().unwrap().values().cloned().collect()
    }

    pub fn last_synced_block(&self) -> u64 {
        self.last_block.load(Ordering::SeqCst)
    }

    /// One `SolverUpdate` per touched solver per poll tick.
    pub fn subscribe(&self) -> broadcast::Receiver<SolverUpdate> {
        self.updates.subscribe()
    }

    /// Stops syncing; queries keep serving the frozen snapshot.
    pub fn shutdown(&self) {
        if let Some(task) = self.task.lock().unwrap().take() {
            task.abort();
        }
    }

    pub(crate) fn set_state(&self, s: SyncState) {
        *self.sync_state.write().unwrap() = s;
    }

    pub(crate) fn registry(&self) -> KageRegistry::KageRegistryInstance<DynProvider> {
        KageRegistry::new(self.config.registry_address, self.provider.clone())
    }

    pub(crate) fn upsert(&self, solver: Solver, block: u64) {
        self.state
            .write()
            .unwrap()
            .insert(solver.address, solver.clone());
        let _ = self.updates.send(SolverUpdate { solver, block });
    }
}

impl Drop for RegistryIndexer {
    fn drop(&mut self) {
        self.shutdown();
    }
}
