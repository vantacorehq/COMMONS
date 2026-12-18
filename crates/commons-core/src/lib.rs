//! Shared event primitives for COMMONS.
 //!
 //! The in-memory journal provides ordered, idempotent append semantics. It
 //! makes no durability or distributed-consensus guarantee.

use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use thiserror::Error;

/// A validated event topic.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Topic(String);

impl Topic {
    /// Construct a topic using lowercase ASCII segments separated by dots.
    pub fn new(value: impl Into<String>) -> Result<Self, JournalError> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= 128
            && value.split('.').all(|segment| {
                !segment.is_empty()
                    && segment.bytes().all(|byte| {
                        byte.is_ascii_lowercase()
                            || byte.is_ascii_digit()
                            || byte == b'-'
                            || byte == b'_'
                    })
            });

        if !valid {
            return Err(JournalError::InvalidTopic(value));
        }

        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// An immutable event accepted by a journal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    /// Monotonic sequence assigned by the journal.
    pub sequence: u64,
    /// Caller-supplied idempotency key.
    pub event_id: String,
    /// Unix timestamp in milliseconds supplied by the producer.
    pub occurred_at_ms: u64,
    pub topic: Topic,
    pub payload: serde_json::Value,
}

/// Input to an append operation.
#[derive(Debug, Clone)]
pub struct NewEvent {
    pub event_id: String,
    pub occurred_at_ms: u64,
    pub topic: Topic,
    pub payload: serde_json::Value,
}

impl NewEvent {
    pub fn new(
        event_id: impl Into<String>,
        occurred_at_ms: u64,
        topic: Topic,
        payload: serde_json::Value,
    ) -> Self {
        Self {
            event_id: event_id.into(),
            occurred_at_ms,
            topic,
            payload,
        }
    }
}

/// Errors returned by event validation and journal operations.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum JournalError {
    #[error("invalid topic: {0}")]
    InvalidTopic(String),
    #[error("event id must contain 1 to 128 visible ASCII characters")]
    InvalidEventId,
    #[error("event id already exists: {0}")]
    DuplicateEventId(String),
    #[error("journal sequence exhausted")]
    SequenceExhausted,
}

/// Ordered, append-only in-memory event journal.
#[derive(Debug, Default)]
pub struct EventJournal {
    events: Vec<Event>,
    event_ids: HashSet<String>,
}

impl EventJournal {
    pub fn new() -> Self {
        Self::default()
    }

    /// Append an event and return its assigned sequence.
    ///
    /// Duplicate event IDs are rejected, making retries detectable without
    /// silently duplicating an accepted event.
    fn validate_event(&self, event: &NewEvent) -> Result<u64, JournalError> {
        if event.event_id.is_empty()
            || event.event_id.len() > 128
            || !event.event_id.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(JournalError::InvalidEventId);
        }

        if self.event_ids.contains(&event.event_id) {
            return Err(JournalError::DuplicateEventId(event.event_id.clone()));
        }

        u64::try_from(self.events.len())
            .ok()
            .and_then(|length| length.checked_add(1))
            .ok_or(JournalError::SequenceExhausted)
    }

    pub fn append(&mut self, event: NewEvent) -> Result<&Event, JournalError> {
        let sequence = self.validate_event(&event)?;
        let id = event.event_id.clone();
        self.events.push(Event {
            sequence,
            event_id: event.event_id,
            occurred_at_ms: event.occurred_at_ms,
            topic: event.topic,
            payload: event.payload,
        });
        self.event_ids.insert(id);

        Ok(self.events.last().expect("event was just appended"))
    }

    pub fn len(&self) -> usize {
        self.events.len()
    }

    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    pub fn get(&self, sequence: u64) -> Option<&Event> {
        sequence
            .checked_sub(1)
            .and_then(|index| usize::try_from(index).ok())
            .and_then(|index| self.events.get(index))
            .filter(|event| event.sequence == sequence)
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = &Event> {
        self.events.iter()
    }

    pub fn topic(&self, topic: &Topic) -> impl Iterator<Item = &Event> {
        self.events.iter().filter(move |event| &event.topic == topic)
    }
}

pub mod durable;
pub use durable::{DurableJournal, DurableJournalError};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event(id: &str, topic: &str, payload: serde_json::Value) -> NewEvent {
        NewEvent::new(
            id,
            1_735_689_600_000,
            Topic::new(topic).unwrap(),
            payload,
        )
    }

    #[test]
    fn assigns_monotonic_sequences() {
        let mut journal = EventJournal::new();
        assert_eq!(
            journal
                .append(event("evt-1", "orders.created", json!({"n": 1})))
                .unwrap()
                .sequence,
            1
        );
        assert_eq!(
            journal
                .append(event("evt-2", "orders.created", json!({"n": 2})))
                .unwrap()
                .sequence,
            2
        );
        assert_eq!(journal.get(2).unwrap().event_id, "evt-2");
    }

    #[test]
    fn rejects_duplicate_ids_without_mutating_journal() {
        let mut journal = EventJournal::new();
        journal
            .append(event("evt-1", "orders.created", json!({})))
            .unwrap();
        let error = journal
            .append(event("evt-1", "orders.cancelled", json!({})))
            .unwrap_err();
        assert_eq!(error, JournalError::DuplicateEventId("evt-1".into()));
        assert_eq!(journal.len(), 1);
    }

    #[test]
    fn validates_topic_segments() {
        assert!(Topic::new("orders.created_v2").is_ok());
        assert!(Topic::new("Orders.Created").is_err());
        assert!(Topic::new("orders..created").is_err());
        assert!(Topic::new("orders/created").is_err());
    }

    #[test]
    fn filters_events_by_topic() {
        let mut journal = EventJournal::new();
        journal
            .append(event("evt-1", "orders.created", json!({})))
            .unwrap();
        journal
            .append(event("evt-2", "users.created", json!({})))
            .unwrap();
        journal
            .append(event("evt-3", "orders.created", json!({})))
            .unwrap();

        let topic = Topic::new("orders.created").unwrap();
        let ids: Vec<_> = journal
            .topic(&topic)
            .map(|item| item.event_id.as_str())
            .collect();
        assert_eq!(ids, vec!["evt-1", "evt-3"]);
    }

    #[test]
    fn serializes_events_as_json() {
        let mut journal = EventJournal::new();
        let appended = journal
            .append(event(
                "evt-1",
                "system.started",
                json!({"node": "local"}),
            ))
            .unwrap();
        let encoded = serde_json::to_string(appended).unwrap();
        assert!(encoded.contains("\"system.started\""));
    }

    #[test]
    fn rejects_invalid_event_ids() {
        let mut journal = EventJournal::new();
        let invalid = event("bad id", "orders.created", json!({}));
        assert_eq!(
            journal.append(invalid).unwrap_err(),
            JournalError::InvalidEventId
        );
        assert!(journal.is_empty());
    }
}
