use commons_core::{DurableJournal, EventJournal, NewEvent, Topic};
use serde_json::json;
use std::process::ExitCode;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_else(|| "help".to_owned());

    let result = match command.as_str() {
        "inspect" => {
            println!("COMMONS workspace");
            println!("  core: validated events + in-memory and file-backed journals");
            println!("  cli:  inspect, journal-demo, journal-append, journal-list");
            println!("  domains: systems, distributed, data, databases, networking, security,");
            println!("           automation, observability, finance, industrial, scientific, geospatial");
            println!("  file journal: framed records, checksums, synchronous append, tail recovery");
            Ok(())
        }
        "journal-demo" => run_journal_demo(),
        "journal-init" => {
            let path = args.next().ok_or_else(|| "usage: commons journal-init <path>".to_owned());
            path.and_then(|path| FileEventJournal::open(path).map(|journal| {
                println!("opened {} ({} events)", journal.path().display(), journal.len());
            }).map_err(|error| error.to_string()))
        }
        "journal-append" => {
            let path = args.next().ok_or_else(|| "usage: commons journal-append <path> <event-id> <topic> <json-payload>".to_owned());
            path.and_then(|path| {
                let id = args.next().ok_or_else(|| "missing event-id".to_owned())?;
                let topic = args.next().ok_or_else(|| "missing topic".to_owned())?;
                let payload = args.next().ok_or_else(|| "missing json-payload".to_owned())?;
                let topic = Topic::new(topic).map_err(|error| error.to_string())?;
                let payload = serde_json::from_str(&payload).map_err(|error| format!("invalid JSON payload: {error}"))?;
                let mut journal = FileEventJournal::open(&path).map_err(|error| error.to_string())?;
                let sequence = journal.append(NewEvent::new(id, 0, topic, payload)).map_err(|error| error.to_string())?;
                println!("committed event at sequence {sequence}");
                Ok(())
            })
        }
        "journal-read" => {
            let path = args.next().ok_or_else(|| "usage: commons journal-read <path>".to_owned());
            path.and_then(|path| FileEventJournal::open(path).map(|journal| {
                for event in journal.iter() {
                    println!("{} {} {} {}", event.sequence, event.event_id, event.topic.as_str(), event.payload);
                }
            }).map_err(|error| error.to_string()))
        }
        "journal-append" => (|| {
            let path = required_arg(&mut args, "journal path")?;
            let event_id = required_arg(&mut args, "event id")?;
            let topic = required_arg(&mut args, "topic")?;
            let payload = required_arg(&mut args, "JSON payload")?;
            append_file_event(&path, &event_id, &topic, &payload)
        })(),
        "journal-list" => (|| {
            let path = required_arg(&mut args, "journal path")?;
            list_file_events(&path)
        })(),
        "help" | "--help" | "-h" => {
            print_help();
            Ok(())
        }
        "version" | "--version" | "-V" => {
            println!("commons {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        other => Err(format!("unknown command: {other}")),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("commons: {error}");
            ExitCode::from(2)
        }
    }
}

fn required_arg(
    args: &mut impl Iterator<Item = String>,
    name: &str,
) -> Result<String, String> {
    args.next().ok_or_else(|| format!("missing {name}"))
}

fn append_file_event(
    path: &str,
    event_id: &str,
    topic_name: &str,
    payload_json: &str,
) -> Result<(), String> {
    let topic = Topic::new(topic_name).map_err(|error| error.to_string())?;
    let payload = serde_json::from_str(payload_json)
        .map_err(|error| format!("invalid JSON payload: {error}"))?;
    let mut journal = DurableJournal::open(path).map_err(|error| error.to_string())?;
    let event = journal
        .append(NewEvent::new(event_id, 0, topic, payload))
        .map_err(|error| error.to_string())?;

    println!(
        "persisted event #{} {} on {}",
        event.sequence,
        event.event_id,
        event.topic.as_str()
    );
    Ok(())
}

fn list_file_events(path: &str) -> Result<(), String> {
    let journal = DurableJournal::open(path).map_err(|error| error.to_string())?;
    println!("{} persisted events", journal.len());
    for event in journal.iter() {
        println!(
            "#{:06} {} {} {}",
            event.sequence,
            event.event_id,
            event.topic.as_str(),
            event.payload
        );
    }
    Ok(())
}

fn run_journal_demo() -> Result<(), String> {
    let mut journal = EventJournal::new();
    let topic =
        Topic::new("commons.demo.recorded").map_err(|error| error.to_string())?;

    for (id, payload) in [
        (
            "demo-001",
            json!({"component": "scheduler", "state": "ready"}),
        ),
        (
            "demo-002",
            json!({"component": "storage", "state": "ready"}),
        ),
        (
            "demo-003",
            json!({"component": "gateway", "state": "ready"}),
        ),
    ] {
        journal
            .append(NewEvent::new(
                id,
                1_735_689_600_000,
                topic.clone(),
                payload,
            ))
            .map_err(|error| error.to_string())?;
    }

    println!("accepted {} events", journal.len());
    for event in journal.iter() {
        println!(
            "#{:04} {} {} {}",
            event.sequence,
            event.event_id,
            event.topic.as_str(),
            event.payload
        );
    }
    Ok(())
}

fn print_help() {
    println!("COMMONS systems workspace");
    println!();
    println!("Usage: commons <command>");
    println!();
    println!("Commands:");
    println!("  inspect       Print implemented workspace capabilities");
    println!("  journal-demo  Run an in-memory journal example");
    println!("  journal-append <file> <id> <topic> <json>");
    println!("                Validate and synchronously persist one event");
    println!("  journal-list <file>");
    println!("                Recover and display persisted events");
    println!("  version       Print CLI version");
    println!("  help          Print this message");
}
