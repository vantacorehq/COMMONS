//! File-backed append-only event journal.
//!
//! Records are framed as little-endian length, JSON payload, and FNV-1a
//! checksum. A truncated final frame is treated as an interrupted append and
//! removed during recovery. A checksum or decoding failure in a complete
//! frame is reported as corruption rather than silently discarded.

use crate::{Event, EventJournal, JournalError, NewEvent, Topic};
use serde_json::Error as JsonError;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use thiserror::Error;

const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

/// Persistent journal errors.
#[derive(Debug, Error)]
pub enum DurableJournalError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("event encoding or decoding failed: {0}")]
    Json(#[from] JsonError),
    #[error("journal record exceeds the configured size limit")]
    RecordTooLarge,
    #[error("journal is poisoned after an unsuccessful append rollback; reopen it to recover")]
    Poisoned,
    #[error("journal checksum mismatch at byte offset {offset}")]
    ChecksumMismatch { offset: u64 },
    #[error("invalid event sequence: expected {expected}, found {actual}")]
    InvalidSequence { expected: u64, actual: u64 },
    #[error("invalid topic in persisted event: {0}")]
    InvalidTopic(String),
    #[error("invalid event in persisted journal: {0}")]
    InvalidEvent(#[from] JournalError),
}

/// File-backed journal with synchronous append and recovery on open.
pub struct DurableJournal {
    file: File,
    journal: EventJournal,
    poisoned: bool,
}

impl DurableJournal {
    /// Open or create a journal, recovering all complete records.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DurableJournalError> {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        // Recover one bounded frame at a time. Reading the whole journal here
        // made startup memory proportional to the lifetime size of the log.
        let file_length = file.metadata()?.len();
        let mut journal = EventJournal::new();
        let mut offset = 0u64;

        while offset < file_length {
            let remaining = file_length - offset;
            if remaining < 4 {
                break;
            }

            let mut length_bytes = [0u8; 4];
            file.read_exact(&mut length_bytes)?;
            let length = u32::from_le_bytes(length_bytes) as usize;
            if length > MAX_RECORD_BYTES {
                return Err(DurableJournalError::RecordTooLarge);
            }

            let frame_length = 4u64
                .checked_add(length as u64)
                .and_then(|value| value.checked_add(4))
                .ok_or(DurableJournalError::RecordTooLarge)?;
            if remaining < frame_length {
                break;
            }

            let mut payload = vec![0u8; length];
            file.read_exact(&mut payload)?;
            let mut checksum_bytes = [0u8; 4];
            file.read_exact(&mut checksum_bytes)?;
            let checksum = u32::from_le_bytes(checksum_bytes);

            if checksum != checksum32(&payload) {
                return Err(DurableJournalError::ChecksumMismatch { offset });
            }

            let event: Event = serde_json::from_slice(&payload)?;
            let expected = journal.len() as u64 + 1;
            if event.sequence != expected {
                return Err(DurableJournalError::InvalidSequence {
                    expected,
                    actual: event.sequence,
                });
            }

            let topic = Topic::new(event.topic.as_str())
                .map_err(|_| DurableJournalError::InvalidTopic(event.topic.as_str().to_owned()))?;
            journal.append(NewEvent::new(
                event.event_id,
                event.occurred_at_ms,
                topic,
                event.payload,
            ))?;
            offset += frame_length;
        }

        if offset != file_length {
            file.set_len(offset)?;
            file.sync_data()?;
        }
        file.seek(SeekFrom::End(0))?;

        Ok(Self {
            file,
            journal,
            poisoned: false,
        })
    }

    /// Append and sync one event before making it visible in memory.
    pub fn append(&mut self, event: NewEvent) -> Result<&Event, DurableJournalError> {
        if self.poisoned {
            return Err(DurableJournalError::Poisoned);
        }
        let sequence = self.journal.validate_event(&event)?;
        let persisted = Event {
            sequence,
            event_id: event.event_id.clone(),
            occurred_at_ms: event.occurred_at_ms,
            topic: event.topic.clone(),
            payload: event.payload.clone(),
        };
        let record = serde_json::to_vec(&persisted)?;
        if record.len() > MAX_RECORD_BYTES {
            return Err(DurableJournalError::RecordTooLarge);
        }

        let mut frame = Vec::with_capacity(record.len() + 8);
        frame.extend_from_slice(&(record.len() as u32).to_le_bytes());
        frame.extend_from_slice(&record);
        frame.extend_from_slice(&checksum32(&record).to_le_bytes());

        let original_length = self.file.seek(SeekFrom::End(0))?;
        if let Err(error) = self
            .file
            .write_all(&frame)
            .and_then(|()| self.file.sync_data())
        {
            let rollback = self
                .file
                .set_len(original_length)
                .and_then(|()| self.file.sync_data())
                .and_then(|()| self.file.seek(SeekFrom::End(0)).map(|_| ()));
            if rollback.is_err() {
                self.poisoned = true;
            }
            return Err(DurableJournalError::Io(error));
        }

        self.journal.append(event)?;
        Ok(self.journal.iter().last().expect("event was appended"))
    }

    pub fn len(&self) -> usize {
        self.journal.len()
    }

    pub fn is_empty(&self) -> bool {
        self.journal.is_empty()
    }

    pub fn get(&self, sequence: u64) -> Option<&Event> {
        self.journal.get(sequence)
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = &Event> {
        self.journal.iter()
    }
}

fn checksum32(bytes: &[u8]) -> u32 {
    let mut hash = 0x811c9dc5u32;
    for byte in bytes {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(0x01000193);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_ID: AtomicU64 = AtomicU64::new(0);

    fn path() -> std::path::PathBuf {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("commons-journal-{}-{id}.wal", std::process::id()))
    }

    fn new_event(id: &str) -> NewEvent {
        NewEvent::new(
            id,
            1_735_689_600_000,
            Topic::new("test.persisted").unwrap(),
            json!({"id": id}),
        )
    }

    #[test]
    fn poisoned_journal_rejects_follow_up_appends() {
        let path = path();
        let mut journal = DurableJournal::open(&path).unwrap();
        journal.poisoned = true;

        assert!(matches!(
            journal.append(new_event("blocked")),
            Err(DurableJournalError::Poisoned)
        ));
        assert!(journal.is_empty());
        drop(journal);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn recovers_appended_records_after_reopen() {
        let path = path();
        {
            let mut journal = DurableJournal::open(&path).unwrap();
            journal.append(new_event("first")).unwrap();
            journal.append(new_event("second")).unwrap();
        }
        let journal = DurableJournal::open(&path).unwrap();
        assert_eq!(journal.len(), 2);
        assert_eq!(journal.get(2).unwrap().event_id, "second");
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_duplicate_ids_without_appending() {
        let path = path();
        let mut journal = DurableJournal::open(&path).unwrap();
        journal.append(new_event("same")).unwrap();
        assert!(matches!(
            journal.append(new_event("same")),
            Err(DurableJournalError::InvalidEvent(
                JournalError::DuplicateEventId(_)
            ))
        ));
        assert_eq!(journal.len(), 1);
        drop(journal);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn truncates_incomplete_tail_during_recovery() {
        let path = path();
        {
            let mut journal = DurableJournal::open(&path).unwrap();
            journal.append(new_event("complete")).unwrap();
        }
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(&[12, 0]).unwrap();
        drop(file);

        let journal = DurableJournal::open(&path).unwrap();
        assert_eq!(journal.len(), 1);
        drop(journal);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn reports_checksum_corruption() {
        let path = path();
        {
            let mut journal = DurableJournal::open(&path).unwrap();
            journal.append(new_event("corrupt-me")).unwrap();
        }
        let mut bytes = fs::read(&path).unwrap();
        bytes[5] ^= 0x40;
        fs::write(&path, bytes).unwrap();

        assert!(matches!(
            DurableJournal::open(&path),
            Err(DurableJournalError::ChecksumMismatch { .. })
        ));
        fs::remove_file(path).unwrap();
    }
}
