use commons_core::{EventJournal, NewEvent, Topic};
use serde_json::json;
use std::process::ExitCode;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_else(|| "help".to_owned());

    let result = match command.as_str() {
        "inspect" => {
            println!("COMMONS workspace");
            println!("  core: event model + in-memory append-only journal");
            println!("  cli:  inspect, journal-demo");
            println!("  domains: systems, distributed, data, databases, networking, security,");
            println!("           automation, observability, finance, industrial, scientific, geospatial");
            println!("  journal durability: in-memory only");
            Ok(())
        }
        "journal-demo" => run_journal_demo(),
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

fn run_journal_demo() -> Result<(), String> {
    let mut journal = EventJournal::new();
    let topic = Topic::new("commons.demo.recorded")
        .map_err(|error| error.to_string())?;

    for (id, payload) in [
        ("demo-001", json!({"component": "scheduler", "state": "ready"})),
        ("demo-002", json!({"component": "storage", "state": "ready"})),
        ("demo-003", json!({"component": "gateway", "state": "ready"})),
    ] {
        journal
            .append(NewEvent::new(id, 1_735_689_600_000, topic.clone(), payload))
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
    println!("  journal-demo  Append and read a local in-memory event journal");
    println!("  version       Print CLI version");
    println!("  help          Print this message");
}
