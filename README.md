# COMMONS

[![CI](https://github.com/vantacorehq/COMMONS/actions/workflows/ci.yml/badge.svg)](https://github.com/vantacorehq/COMMONS/actions/workflows/ci.yml) ![Rust](https://img.shields.io/badge/Rust-2021-DEA584?logo=rust&logoColor=white) ![Storage: WAL + KV](https://img.shields.io/badge/Storage-WAL%20%2B%20KV-003B57) ![License: MIT](https://img.shields.io/badge/License-MIT-8A7BDA)

<p align="center">
  <img src="docs/architecture.svg" alt="Local data platform" width="100%">
</p>

**A modular systems engineering workspace built around explicit contracts and reusable infrastructure.**

COMMONS is a Rust monorepo for infrastructure components that can be composed, tested and operated independently. Its first working slice combines a validated event model, a checksummed file journal, an embedded key-value engine, a bounded worker runtime and a loopback TCP interface.

<p align="center">
  <img src="docs/assets/commons-architecture.svg" alt="COMMONS architecture" width="100%">
</p>

## Implemented components

| Component | Capability | Operational boundary |
|---|---|---|
| `commons-core` | Validated topics, event model, ordered in-memory journal | Process-local journal is not persistent |
| `DurableJournal` | Length-prefixed JSON frames, FNV-1a checksums, synchronous append and recovery | Single writer; local filesystem; no replication |
| `commons-kv` | Ordered key-value index, put/get/delete, prefix scan and atomic multi-key transactions | JSON values; no compaction |
| `commons-runtime` | Bounded worker pool, backpressure and panic isolation | Fixed worker count; synchronous task submission |
| `commons-transport` | Framed TCP protocol and remote KV client/server | Loopback only; no TLS or authentication |
| `commons` CLI | Local and remote journal/KV operations plus runtime demo | Uses the same library APIs |
| CI workflow | Formatting, Clippy and workspace tests | Runs on pushes, pull requests and manual dispatch |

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

The key-value engine rebuilds its sorted index by replaying the journal. Mutations are synchronized before the index is changed. Prefix scans are lexicographically ordered. Multi-key transactions validate every operation first and commit the complete operation list in one checksummed journal record, so recovery never observes a partially applied transaction. The Rust API exposes this through `KvStore::transaction` and `KvOperation::put` / `KvOperation::delete`.

### Bounded worker runtime

The `commons-runtime` crate provides a fixed-size worker pool with a bounded submission queue. Queue saturation is returned as an explicit error, task panics are isolated, and each task returns a joinable result.

```bash
cargo run -p commons-cli -- runtime-demo
```

The pool is intended for synchronous CPU-bound or blocking work. It is not an async executor and does not provide task persistence or distributed scheduling.

### TCP access from another local process

The transport crate exposes framed JSON requests over TCP. The server dispatches connections through the bounded worker pool and limits each frame to 1 MiB. Each client operation uses one connection.

Start the server in one terminal:

```bash
cargo run -p commons-cli -- kv-serve 127.0.0.1:7000 ./data.wal
```

Use it from another terminal:

```bash
cargo run -p commons-cli -- kv-remote-put 127.0.0.1:7000 users/42 '{"name":"Ada"}'
cargo run -p commons-cli -- kv-remote-get 127.0.0.1:7000 users/42
cargo run -p commons-cli -- kv-remote-scan 127.0.0.1:7000 users/
cargo run -p commons-cli -- kv-remote-delete 127.0.0.1:7000 users/42
```

The Rust `KvClient::transaction` API sends a non-empty batch of put/delete operations in one request. The server validates and commits the batch as one WAL record, returning its single journal sequence. Invalid batches do not partially apply. The complete request remains subject to the 1 MiB frame limit; see [the protocol specification](docs/protocol.md).

**Network boundary:** the server refuses non-loopback bind addresses. The current protocol has no TLS, authentication, authorization or multi-host security model. It is intended for local process integration and protocol development, not public network exposure.

## Workspace layout

```text
.
├── crates/
│   ├── commons-core/       # Event contracts and durable journal
│   ├── commons-kv/         # Embedded key-value engine
│   ├── commons-runtime/    # Bounded worker pool
│   ├── commons-transport/  # Loopback TCP protocol and client
│   └── commons-cli/        # Operator CLI
├── docs/
│   ├── assets/             # Architecture diagram
│   ├── architecture.md
│   └── protocol.md
└── .github/workflows/      # CI
```

## Guarantees and limitations

- Event IDs are unique within a journal and duplicate appends are rejected.
- Journal records are capped at 16 MiB.
- Incomplete trailing frames are removed during recovery; complete checksum failures are surfaced as corruption.
- The file journal is single-writer and does not implement cross-process locking.
- FNV-1a detects accidental corruption; it is not a cryptographic authenticity mechanism.
- The TCP server is loopback-only and unauthenticated; it must not be exposed to untrusted networks.
- No replication, consensus, SQL layer, encryption at rest or log compaction is claimed. KV transactions are atomic within one local journal record; they are not distributed transactions.

## Development checks

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
cargo bench -p commons-kv --bench kv
```

## Engineering standard

New subsystems must ship executable behavior, tests, documentation, and explicit operational guarantees. Empty modules and placeholder implementations do not count as completed work.

The KV benchmark measures one-record atomic batches, WAL replay into the ordered index, and preallocated-key lookups over 21 rounds. It reports p50/p99 latency and p50 throughput; CI archives the release output. These in-memory/filesystem-local measurements do not claim network or distributed-storage performance.

## License

MIT.