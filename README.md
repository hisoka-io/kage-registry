# kage-registry

In-memory mirror of the on-chain `KageRegistry` solver set. Point it at an RPC
and it backfills every solver from logs, then polls for changes.

## Usage (library)

```rust
use kage_registry::{Config, RegistryIndexer, SyncState};

let indexer = RegistryIndexer::init(Config::new(
    "https://ethereum-sepolia-rpc.publicnode.com",
    registry_address,
    deploy_block,
)).await?;

indexer.state();           // Syncing | Active | Error(msg) — never stops on RPC errors
indexer.active_solvers();  // Registered && !frozen
indexer.get_solver(addr);
indexer.subscribe();       // broadcast channel: fresh state per touched solver
```

`init` returns immediately; sync runs in the background. Queries always work —
`state()` tells you whether the mirror is complete (`Active`), warming up
(`Syncing`), or stale while retrying (`Error`).

## Demo binary

```sh
cp .env.example .env
cargo run --bin main
```

## Test

```sh
cargo test
```

> **Archived.** This is an earlier version of Kage. Kage, Hisoka's private solver network, is being rebuilt alongside Howl; this repository is kept for reference. See [hisoka-io](https://github.com/hisoka-io).
