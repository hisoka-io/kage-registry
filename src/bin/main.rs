use std::time::Duration;

use kage_registry::{Config, RegistryIndexer, Solver, SyncState};
use tokio::sync::broadcast::error::RecvError;

fn fmt_solver(s: &Solver) -> String {
    format!(
        "{} status={:?} frozen={} stake={} unlock={}",
        s.address, s.status, s.frozen, s.staked_amount, s.unlock_time
    )
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,kage_registry=debug".into()),
        )
        .init();

    let config = Config::new(
        std::env::var("RPC_URL")?,
        std::env::var("REGISTRY_ADDRESS")?.parse()?,
        std::env::var("DEPLOY_BLOCK")?.parse()?,
    );
    let indexer = RegistryIndexer::init(config).await?;

    while indexer.state() == SyncState::Syncing {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    println!(
        "== state={:?} @ block {} — {} solver(s), {} active ==",
        indexer.state(),
        indexer.last_synced_block(),
        indexer.all_solvers().len(),
        indexer.active_solvers().len()
    );
    for s in indexer.all_solvers() {
        println!("  {} noise_key={}", fmt_solver(&s), s.noise_key);
    }

    println!("== tailing live updates (ctrl-c to quit) ==");
    let mut rx = indexer.subscribe();
    loop {
        match rx.recv().await {
            Ok(u) => println!("[block {}] {}", u.block, fmt_solver(&u.solver)),
            Err(RecvError::Lagged(n)) => eprintln!("lagged, missed {n} updates"),
            Err(RecvError::Closed) => return Ok(()),
        }
    }
}
