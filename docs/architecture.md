# COMMONS architecture

## Design

COMMONS is a modular monorepo. Each subsystem owns its implementation and tests; shared contracts live in small foundational crates. Cross-domain integration happens through explicit APIs and versioned data contracts rather than shared internal state.

## Current executable slice

```text
commons CLI
  |-- inspect
  |-- journal-demo
  |-- journal-append -----> DurableJournal -----> framed WAL file
  |-- journal-list  <----- recovery + validation
  |
  +----------------------> EventJournal (in-memory)
```

## Event model

An event has a journal-assigned sequence, producer idempotency key, producer timestamp, validated topic, and JSON payload.

Topic segments are lowercase ASCII identifiers separated by dots. Event IDs are unique within one journal instance and restricted to visible ASCII characters.

## In-memory journal

- Append assigns monotonically increasing sequence numbers starting at one.
- A duplicate event ID is rejected without mutating the journal.
- Reads by sequence are one-based.
- Topic filtering preserves append order.
- Contents are lost when the process exits.

## File-backed journal

The durable journal stores each event as a frame:

```text
+----------------------+----------------------+----------------------+
| payload length (u32) | JSON event payload   | checksum (u32)       |
| little-endian        | UTF-8                | FNV-1a                |
+----------------------+----------------------+----------------------+
```

- A successful append writes the complete frame and calls `sync_data` before updating in-memory state.
- Opening a journal replays complete frames and validates event sequence, topic, IDs, JSON and checksum.
- An incomplete trailing frame is treated as an interrupted append and truncated to the last valid frame.
- A complete frame with a checksum mismatch or invalid event is reported as corruption; it is not silently skipped.
- Records are limited to 16 MiB.
- The implementation is intended for a single writer. It does not currently coordinate concurrent processes or provide replication, transactions across services, or consensus.
- FNV-1a detects accidental corruption; it is not a cryptographic authenticity mechanism.

## Planned integration boundaries

- Storage adapters own persistence and recovery guarantees.
- Transport adapters own network delivery and retry semantics.
- Distributed coordination owns membership, leases and consensus.
- Observability consumes structured events without becoming a dependency of core execution.
- SDKs expose supported public APIs, not internal implementation details.

A subsystem is considered implemented only when it has executable behavior, tests, documentation, and an explicit statement of its operational guarantees.
