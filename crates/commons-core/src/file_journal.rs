//! Durable, single-process append-only event journal backed by a JSON Lines file.
//!
//! Each successful append is flushed with `sync_data`. On open, an incomplete
//! final line is discarded; malformed complete records are reported as corruption.
//! This is not a multi-writer journal and does not claim replication or consensus.

use crate::{Event, EventJournal, JournalError, NewEvent, Topic};
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum FileJournalError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error("corrupt journal at byte offset {offset}: {reason}")]
    Corrupt { offset: usize, reason: String },
    #[error("journal sequence exhausted")]
    SequenceExhausted,
}

/// Durable local journal. Use one writer process per file.
#[derive(Debug)]
pub struct FileEventJournal {
    path: PathBuf,
    file: File,
    journal: EventJournal,
}

impl FileEventJournal {
    /// Open an existing journal or create a new one, recovering its valid prefix.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, FileJournalError> {
        let path = path.as_ref().to_path_buf();
        let mut file = OpenOptions::new().create(true).read(true).write(true).open(&path)?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;

        // A crash during the final write can leave a partial line. Only that
        // unterminated suffix is discarded; malformed complete lines are errors.
        if let Some(last_newline) = bytes.iter().rposition(|byte| *byte == b'\n') {
            let valid_len = last_newline + 1;
            if valid_len != bytes.len() {
                file.set_len(valid_len as u64)?;
                bytes.truncate(valid_len);
            }
        } else if !bytes.is_empty() {
            file.set_len(0)?;
            bytes.clear();
        }

        let mut journal = EventJournal::new();
        let mut seen = HashSet::new();
        let mut offset = 0usize;
        for line in bytes.split_inclusive(|byte| *byte == b'\n') {
            let record = &line[..line.len() - 1];
            let event: Event = serde_json::from_slice(record).map_err(|error| {
                FileJournalError::Corrupt { offset, reason: error.to_string() }
            })?;
            if event.sequence != (journal.len() as u64).saturating_add(1) {
                return Err(FileJournalError::Corrupt {
                    offset,
                    reason: format!("expected sequence {}, found {}", journal.len() + 1, event.sequence),
                });
            }
            if !seen.insert(event.event_id.clone()) {
                return Err(FileJournalError::Corrupt {
                    offset,
                    reason: format!("duplicate event id {}", event.event_id),
                });
            }
            let topic = Topic::new(event.topic.as_str()).map_err(|error| {
                FileJournalError::Corrupt { offset, reason: error.to_string() }
            })?;
            let restored = journal.append(NewEvent::new(
                event.event_id,
                event.occurred_at_ms,
                topic,
                event.payload,
            ))?;
            if restored.sequence != event.sequence {
                return Err(FileJournalError::Corrupt {
                    offset,
                    reason: "sequence reconstruction mismatch".to_owned(),
                });
            }
            offset += line.len();
        }

        file.seek(SeekFrom::End(0))?;
        Ok(Self { path, file, journal })
    }

    /// Append one event and durably flush it before updating the in-memory index.
    pub fn append(&mut self, event: NewEvent) -> Result<u64, FileJournalError> {
        if self.journal.iter().any(|existing| existing.event_id == event.event_id) {
            return Err(JournalError::DuplicateEventId(event.event_id).into());
        }
        let sequence = u64::try_from(self.journal.len())
            .ok()
            .and_then(|length| length.checked_add(1))
            .ok_or(FileJournalError::SequenceExhausted)?;

        // Reuse the core journal's validation rules without mutating live state.
        let mut validator = EventJournal::new();
        let validated = validator.append(event.clone())?.clone();
        let record = serde_json::to_vec(&Event { sequence, ..validated })
            .map_err(|error| FileJournalError::Corrupt { offset: 0, reason: error.to_string() })?;

        self.file.write_all(&record)?;
        self.file.write_all(b"\n")?;
        self.file.sync_data()?;
        self.journal.append(event)?;
        Ok(sequence)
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

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_path(label: &str) -> PathBuf {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        std::env::temp_dir().join(format!("commons-{label}-{}-{nonce}.jsonl", std::process::id()))
    }

    fn new_event(id: &str) -> NewEvent {
        NewEvent::new(
            id,
            1_735_689_600_000,
            Topic::new("tests.persisted").unwrap(),
            json!({"id": id}),
        )
    }

    #[test]
    fn append_survives_reopen() {
        let path = temp_path("reopen");
        {
            let mut journal = FileEventJournal::open(&path).unwrap();
            assert_eq!(journal.append(new_event("one")).unwrap(), 1);
            assert_eq!(journal.append(new_event("two")).unwrap(), 2);
        }
        let journal = FileEventJournal::open(&path).unwrap();
        assert_eq!(journal.len(), 2);
        assert_eq!(journal.get(2).unwrap().event_id, "two");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_duplicate_id_without_adding_a_record() {
        let path = temp_path("duplicate");
        let mut journal = FileEventJournal::open(&path).unwrap();
        journal.append(new_event("same")).unwrap();
        assert!(matches!(journal.append(new_event("same")), Err(FileJournalError::Journal(JournalError::DuplicateEventId(_)))));
        assert_eq!(journal.len(), 1);
        drop(journal);
        assert_eq!(FileEventJournal::open(&path).unwrap().len(), 1);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn discards_an_incomplete_tail_after_interrupted_write() {
        let path = temp_path("torn-tail");
        {
            let mut journal = FileEventJournal::open(&path).unwrap();
            journal.append(new_event("complete")).unwrap();
        }
        OpenOptions::new().append(true).open(&path).unwrap().write_all(b"{\"partial\":").unwrap();
        let mut journal = FileEventJournal::open(&path).unwrap();
        assert_eq!(journal.len(), 1);
        journal.append(new_event("next")).unwrap();
        drop(journal);
        assert_eq!(FileEventJournal::open(&path).unwrap().len(), 2);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn reports_corrupt_complete_records() {
        let path = temp_path("corrupt");
        std::fs::write(&path, b"not-json\n").unwrap();
        assert!(matches!(FileEventJournal::open(&path), Err(FileJournalError::Corrupt { .. })));
        std::fs::remove_file(path).unwrap();
    }
}
