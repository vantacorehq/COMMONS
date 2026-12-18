# COMMONS

**A modular systems engineering workspace built around explicit contracts and reusable infrastructure.**

COMMONS is a Rust monorepo for infrastructure components that can be composed, tested and operated independently. Its first working slice combines a validated event model, a checksummed file journal and an embedded key-value engine.

<p align="center">
  <img src="docs/assets/commons-architecture.svg" alt="COMMONS architecture" width="100%">
</p>

## Implemented components

| Component | Capability | Operational boundary |
|---|---|---|
| `commons-core` | Validated topics, event model, ordered in-memory journal | Process-local journal is not persistent |
| `DurableJournal` | Length-prefixed JSON frames, FNV-1a checksums, synchronous append and recovery | Single writer; local filesystem; no replication |
| `commons-kv` | Ordered key-value index, put/get/delete and prefix scan | JSON values; no transactions or compaction |
| `commons-runtime` | Bounded worker pool, backpressure and panic isolation | Fixed worker count; synchronous task submission |
| `commons` CLI | Journal, key-value and worker-runtime commands | Uses the same library APIs |
| CI workflow | Formatting, Clippy and workspace tests | Workflow is configured; latest code still needs a successful run |

## Quick start

Requirements: Rust stable and Cargo.

```bash
git clone https://github.com/vantacorehq/COMMONS.git
cd COMMONS
cargo test --workspace
cargo run -p commons-cli -- inspect
cargo run -p commons-cli -- runtime-demo
```

### Durable event journal

```bash
cargo run -p commons-cli -- journal-append ./events.wal evt-001 orders.created '{"order_id":42}'
cargo run -p commons-cli -- journal-list ./events.wal
```

Each record is framed as a 32-bit little-endian payload length, a JSON event, and a 32-bit FNV-1a checksum. A successful append calls `sync_data` before updating the in-memory journal. Recovery replays complete records, truncates an incomplete trailing frame, and fails on a complete corrupt frame.

### Embedded key-value database

```bash
cargo run -p commons-cli -- kv-put ./data.wal users/42 '{"name":"Ada"}'
cargo run -p commons-cli -- kv-get ./data.wal users/42
cargo run -p commons-cli -- kv-scan ./data.wal users/
cargo run -p commons-cli -- kv-delete ./data.wal users/42
```

The key-value engine rebuilds its sorted index by replaying the journal. Mutations are synchronized before the index is changed. Prefix scans are lexicographically ordered.

### Bounded worker runtime

The `commons-runtime` crate provides a fixed-size worker pool with a bounded submission queue. Queue saturation is returned as an explicit error, task panics are isolated, and each task returns a joinable result.

```bash
cargo run -p commons-cli -- runtime-demo
```

The pool is intended for synchronous CPU-bound or blocking work. It is not an async executor and does not provide task persistence or distributed scheduling.

## Workspace layout

```text
.
├── crates/
│   ├── commons-core/       # Event contracts and durable journal
│   ├── commons-kv/         # Embedded key-value engine
│   ├── commons-runtime/    # Bounded worker pool
│   └── commons-cli/        # Operator CLI
├── docs/
│   ├── assets/             # Architecture diagram
│   └── architecture.md
└── .github/workflows/      # CI
```

## Guarantees and limitations

- Event IDs are unique within a journal and duplicate appends are rejected.
- Journal records are capped at 16 MiB.
- Incomplete trailing frames are removed during recovery; complete checksum failures are surfaced as corruption.
- The file journal is single-writer and does not implement cross-process locking.
- FNV-1a detects accidental corruption; it is not a cryptographic authenticity mechanism.
- No replication, consensus, SQL layer, multi-record transactions, encryption at rest or log compaction is claimed.

## Development checks

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```

## Engineering standard

New subsystems must ship executable behavior, tests, documentation, and explicit operational guarantees. Empty modules and placeholder implementations do not count as completed work.

## License

MIT.