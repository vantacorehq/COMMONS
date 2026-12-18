# COMMONS architecture

## Workspace model

COMMONS is a modular Rust workspace. Components are separate crates with explicit public interfaces. Shared contracts live in `commons-core`; higher-level systems compose those contracts without reaching into another crate's private state.

## Current implementation

```text
commons CLI
  |-- journal-append / journal-list
  |         |
  |         v
  |    DurableJournal -----> checksummed append-only file
  |         |                         |
  |         |                         +-- recovery / validation
  |         |
  |         +---- EventJournal (ordered in-memory index)
  |
  +-- runtime-demo -------> commons-runtime -----> bounded worker pool
  |
  +-- kv-put / kv-get / kv-delete / kv-scan
            |
            v
         commons-kv
            |
            +---- BTreeMap key index
            +---- DurableJournal write-ahead log
```

## Event contracts

An event contains a journal-assigned sequence, producer idempotency key, producer timestamp, validated topic and JSON payload. Topics use lowercase ASCII segments separated by dots. Event IDs contain 1–128 visible ASCII characters.

## Durable journal format

Each record is encoded as:

```text
+----------------------+----------------------+----------------------+
| payload length (u32) | JSON event payload   | checksum (u32)       |
| little-endian        | UTF-8                | FNV-1a                |
+----------------------+----------------------+----------------------+
```

Appending validates the event, serializes a bounded record, writes the complete frame and calls `sync_data`. Only after the sync succeeds is the event added to the in-memory journal.

On open, recovery replays complete frames in sequence order. An incomplete final frame is truncated to the last valid offset. A complete frame with an invalid checksum, JSON payload, topic, ID or sequence is reported as corruption. The record limit is 16 MiB.

FNV-1a is an accidental-corruption check, not a cryptographic integrity or authenticity mechanism. The implementation assumes one writer process per file; it does not currently lock concurrent processes, replicate records or implement consensus.

## Embedded key-value engine

`commons-kv` maintains a `BTreeMap<String, serde_json::Value>` rebuilt from `kv.put` and `kv.delete` events.

- `put` appends and synchronizes a value record before changing the index.
- `delete` writes a tombstone before removing an existing key.
- Missing-key deletion returns `false` without writing a record.
- `get` reads from the in-memory index.
- `scan_prefix` returns matching keys in lexicographic order.
- Keys are 1–1,024 bytes and reject ASCII control characters.
- The engine does not claim SQL, multi-record transactions, multi-process access or compaction.

## Bounded worker runtime

`commons-runtime` provides a fixed-size synchronous worker pool.

- Worker count and queue capacity are configured at construction.
- Submission is non-blocking; a saturated queue returns `QueueFull`.
- Each task has a result handle.
- Panics are caught at the task boundary and returned as `TaskError::Panicked`; the worker continues processing later jobs.
- Dropping the pool closes submission, drains queued work and joins worker threads.
- The pool does not persist tasks, schedule across machines or implement async I/O.

## CLI

- `inspect`: print the implemented workspace capabilities.
- `journal-demo`: run the in-memory journal example.
- `journal-append <file> <id> <topic> <json>`: append and sync one event.
- `journal-list <file>`: recover and display persisted events.
- `kv-put <file> <key> <json>`: insert or replace a value.
- `kv-get <file> <key>`: print a value or `null`.
- `kv-delete <file> <key>`: append a tombstone for an existing key.
- `kv-scan <file> <prefix>`: print matching entries in key order.
- `runtime-demo`: execute CPU work through a bounded worker pool.

## Integration boundaries

- Storage adapters own persistence formats, indexing and recovery guarantees.
- Transport adapters own network delivery and retry semantics.
- Distributed coordination owns membership, leases and consensus.
- Observability consumes structured events without becoming a dependency of core execution.
- SDKs expose supported public APIs, not internal implementation details.

A subsystem is complete only when it has executable behavior, tests, documentation and an explicit statement of its operational guarantees.
