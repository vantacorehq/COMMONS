# COMMONS architecture

## Design

COMMONS is a modular monorepo. Each subsystem owns its implementation and tests; shared contracts live in small foundational crates. Cross-domain integration happens through explicit APIs and versioned data contracts rather than shared internal state.

## Current executable slice

```text
commons CLI
    |
    +-- inspect
    |
    +-- journal-demo
             |
             v
       commons-core
         |       |
      Topic    Event
         |       |
         +--- EventJournal
                  |
            ordered in-memory
              event stream
```

### Event model

An event has a journal-assigned sequence, producer idempotency key, producer timestamp, validated topic, and JSON payload.

Topic segments are lowercase ASCII identifiers separated by dots. Event IDs are unique within one journal instance and restricted to visible ASCII characters.

### Journal semantics

- Append assigns monotonically increasing sequence numbers starting at one.
- A duplicate event ID is rejected; the existing event is not overwritten.
- Reads by sequence are one-based.
- Topic filtering preserves append order.
- The journal is process-local and in-memory. Process termination loses its contents.
- The journal does not currently provide persistence, replication, transactions across services, or consensus.

## Planned integration boundaries

Future subsystems should integrate through stable contracts:

- Storage adapters own persistence and recovery guarantees.
- Transport adapters own network delivery and retry semantics.
- Distributed coordination owns membership, leases and consensus.
- Observability consumes structured events without becoming a dependency of core execution.
- SDKs expose supported public APIs, not internal implementation details.

A subsystem is considered implemented only when it has executable behavior, tests, documentation, and an explicit statement of its operational guarantees.
