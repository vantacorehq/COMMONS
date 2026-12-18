# COMMONS

**A modular systems platform for building, operating, and understanding complex software infrastructure.**

COMMONS is an open-source Rust workspace for reusable infrastructure primitives. Its first vertical slice is a durable event journal: validated event contracts, ordered append, idempotency checks, crash-tail recovery, a CLI, and automated tests.

<p align="center">
  <img src="docs/assets/commons-architecture.svg" alt="COMMONS architecture" width="100%">
</p>

## Implemented

| Component | Capability | Guarantee |
|---|---|---|
| `commons-core` | Validated topics and event model | Explicit input validation |
| In-memory journal | Ordered append, lookup, topic filtering | Process-local only |
| File journal | JSONL append, durable flush, reopen and recovery | Single writer process; local filesystem |
| Recovery | Drops an unterminated final record | Complete malformed records fail closed |
| `commons` CLI | Inspect, demo, initialize, append and read journals | Uses the same core APIs |
| CI | Formatting, Clippy and workspace tests | Runs on pushes and pull requests |

The file journal calls `sync_data` after each record. It is designed for one writer process per file. It does not provide multi-process locking, replication, distributed consensus, encryption at rest, or cross-record transactions. A malformed complete record is reported as corruption rather than silently skipped.

## Quick start

Requirements: Rust stable and Cargo.

```bash
git clone https://github.com/vantacorehq/COMMONS.git
cd COMMONS
cargo test --workspace
cargo run -p commons-cli -- inspect
cargo run -p commons-cli -- journal-demo
cargo run -p commons-cli -- journal-append ./events.wal evt-001 orders.created '{"order_id":42}'
cargo run -p commons-cli -- journal-list ./events.wal
cargo run -p commons-cli -- kv-put ./data.wal users/42 '{"name":"Ada"}'
cargo run -p commons-cli -- kv-get ./data.wal users/42
cargo run -p commons-cli -- kv-scan ./data.wal users/
cargo run -p commons-cli -- kv-delete ./data.wal users/42
```

## Durable journal

Create or inspect a journal:

```bash
cargo run -p commons-cli -- journal-init ./events.jsonl
```

Append an event (quote JSON so the shell passes it as one argument):

```bash
cargo run -p commons-cli -- journal-append ./events.jsonl evt-001 orders.created '{"order_id":"A-1042","total":42.50}'
```

Read the journal:

```bash
cargo run -p commons-cli -- journal-read ./events.jsonl
```

Appending the same event ID twice is rejected. Reopening the file reconstructs the in-memory index from committed records. An incomplete final line left by an interrupted write is discarded; malformed complete records cause an error.

## Workspace

```text
.
├── crates/
│   ├── commons-core/
│   │   └── src/
│   │       ├── lib.rs
│   │       └── file_journal.rs
│   └── commons-cli/
├── docs/
│   ├── assets/
│   └── architecture.md
└── .github/workflows/
```

## Engineering standards

- No placeholder implementations presented as working features.
- Public behavior is covered by unit and recovery tests.
- Persistence and failure guarantees are stated precisely.
- Complete malformed records are never silently ignored.
- Performance claims require reproducible benchmarks and stated conditions.
- New subsystems must integrate through documented contracts.

## Development

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```

## Roadmap

The next engineering milestones are multi-process-safe storage, bounded-memory streaming reads, indexing and filtering, transport adapters, schema evolution, and observability integrations. These are roadmap items, not implemented features.

## License

MIT. See [LICENSE](LICENSE).
