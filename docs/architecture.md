# COMMONS architecture

## Design

COMMONS is a modular Rust workspace. Each subsystem owns its implementation and tests; shared contracts live in small foundational crates. Cross-domain integration happens through explicit APIs and versioned data contracts rather than shared internal state.

## Current executable slice

```text
commons CLI
    |
    +-- inspect / journal-demo
    |
    +-- journal-init / journal-append / journal-read
             |
             v
       commons-core
         |        |
      Topic     Event
         |        |
         +-- EventJournal
         |
      FileEventJournal
         |
   append-only JSONL file
         |
  recovery + in-memory index
```

## Event model

An event has a journal-assigned sequence, producer idempotency key, producer timestamp, validated topic, and JSON payload.

Topic segments are lowercase ASCII identifiers separated by dots. Event IDs are unique within one journal instance and restricted to visible ASCII characters.

## In-memory journal

- Append assigns monotonically increasing sequence numbers starting at one.
- A duplicate event ID is rejected; the existing event is not overwritten.
- Reads by sequence are one-based.
- Topic filtering preserves append order.
- The journal is process-local and in-memory.

## File journal

`FileEventJournal` persists one JSON event per line.

- Each append writes the complete serialized event followed by a newline.
- The writer calls `sync_data` before reporting a successful append.
- Reopening reconstructs the ordered in-memory index and checks sequence continuity and duplicate IDs.
- An unterminated final line is treated as an interrupted append and truncated.
- A malformed complete line or invalid recovered event is reported as corruption.
- One writer process per file is supported. There is no inter-process lock or concurrent-writer protocol.

The file journal provides local persistence, not replication, consensus, encryption at rest, multi-record transactions, or network delivery. Filesystem and hardware guarantees still apply; a successful sync is not a substitute for a replicated durability design.

## CLI

- `inspect`: print implemented workspace capabilities.
- `journal-demo`: run an in-memory example.
- `journal-init <path>`: create or inspect a file journal.
- `journal-append <path> <event-id> <topic> <json-payload>`: append and sync one event.
- `journal-read <path>`: print all recovered events.

## Embedded key-value engine

The `commons-kv` crate builds an ordered in-memory index on top of the durable journal.

- `put` appends a value record and waits for journal synchronization before updating the index.
- `delete` appends a tombstone before removing the key from the index.
- Opening the database replays the journal to rebuild the current keyspace.
- Prefix scans return entries in lexicographic key order.
- Keys are limited to 1,024 bytes and reject ASCII control characters.
- Values are JSON values; the engine does not claim SQL, transactions, multi-process access, or compaction.

CLI examples:

```bash
cargo run -p commons-cli -- kv-put ./data.wal users/42 '{"name":"Ada"}'
cargo run -p commons-cli -- kv-get ./data.wal users/42
cargo run -p commons-cli -- kv-scan ./data.wal users/
cargo run -p commons-cli -- kv-delete ./data.wal users/42
```

## Planned integration boundaries

Future subsystems should integrate through stable contracts:

- Storage adapters own persistence formats, indexing and recovery guarantees.
- Transport adapters own network delivery and retry semantics.
- Distributed coordination owns membership, leases and consensus.
- Observability consumes structured events without becoming a dependency of core execution.
- SDKs expose supported public APIs, not internal implementation details.

A subsystem is considered implemented only when it has executable behavior, tests, documentation, and an explicit statement of its operational guarantees.
