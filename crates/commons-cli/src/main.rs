use commons_core::{DurableJournal, EventJournal, NewEvent, Topic};
use commons_kv::KvStore;
use commons_runtime::WorkerPool;
use commons_transport::{KvClient, KvServer};
use serde_json::json;
use std::net::{SocketAddr, TcpListener};
use std::process::ExitCode;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_else(|| "help".to_owned());

    let result = match command.as_str() {
        "inspect" => {
            println!("COMMONS workspace");
            println!("  core: validated events + in-memory and file-backed journals");
            println!("  storage: journal-backed embedded key-value engine");
            println!("  runtime: bounded worker pool with backpressure");
            println!("  transport: versioned loopback TCP protocol for remote KV operations");
            println!("  cli: local KV, remote loopback TCP KV, journal and runtime operations");
            println!("  transport: framed JSON TCP, bounded connections, loopback-only server");
            println!("  file journal: checksummed frames, synchronous append, tail recovery");
            Ok(())
        }
        "journal-demo" => run_journal_demo(),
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
        "kv-put" => (|| {
            let path = required_arg(&mut args, "database path")?;
            let key = required_arg(&mut args, "key")?;
            let value = required_arg(&mut args, "JSON value")?;
            kv_put(&path, &key, &value)
        })(),
        "kv-get" => (|| {
            let path = required_arg(&mut args, "database path")?;
            let key = required_arg(&mut args, "key")?;
            kv_get(&path, &key)
        })(),
        "kv-delete" => (|| {
            let path = required_arg(&mut args, "database path")?;
            let key = required_arg(&mut args, "key")?;
            kv_delete(&path, &key)
        })(),
        "kv-scan" => (|| {
            let path = required_arg(&mut args, "database path")?;
            let prefix = required_arg(&mut args, "key prefix")?;
            kv_scan(&path, &prefix)
        })(),
        "runtime-demo" => run_runtime_demo(),
        "kv-serve" => (|| {
            let address = required_arg(&mut args, "loopback bind address")?;
            let path = required_arg(&mut args, "database path")?;
            kv_serve(&address, &path)
        })(),
        "kv-remote-put" => (|| {
            let address = required_arg(&mut args, "server address")?;
            let key = required_arg(&mut args, "key")?;
            let value = required_arg(&mut args, "JSON value")?;
            kv_remote_put(&address, &key, &value)
        })(),
        "kv-remote-get" => (|| {
            let address = required_arg(&mut args, "server address")?;
            let key = required_arg(&mut args, "key")?;
            kv_remote_get(&address, &key)
        })(),
        "kv-remote-delete" => (|| {
            let address = required_arg(&mut args, "server address")?;
            let key = required_arg(&mut args, "key")?;
            kv_remote_delete(&address, &key)
        })(),
        "kv-remote-scan" => (|| {
            let address = required_arg(&mut args, "server address")?;
            let prefix = required_arg(&mut args, "key prefix")?;
            kv_remote_scan(&address, &prefix)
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

fn kv_put(path: &str, key: &str, value_json: &str) -> Result<(), String> {
    let value = serde_json::from_str(value_json)
        .map_err(|error| format!("invalid JSON value: {error}"))?;
    let mut store = KvStore::open(path).map_err(|error| error.to_string())?;
    let sequence = store
        .put(key, value)
        .map_err(|error| error.to_string())?;
    println!("stored {key} at journal sequence {sequence}");
    Ok(())
}

fn kv_get(path: &str, key: &str) -> Result<(), String> {
    let store = KvStore::open(path).map_err(|error| error.to_string())?;
    match store.get(key) {
        Some(value) => println!("{value}"),
        None => println!("null"),
    }
    Ok(())
}

fn kv_delete(path: &str, key: &str) -> Result<(), String> {
    let mut store = KvStore::open(path).map_err(|error| error.to_string())?;
    let removed = store.delete(key).map_err(|error| error.to_string())?;
    println!("{}", if removed { "deleted" } else { "not found" });
    Ok(())
}

fn kv_scan(path: &str, prefix: &str) -> Result<(), String> {
    let store = KvStore::open(path).map_err(|error| error.to_string())?;
    for (key, value) in store.scan_prefix(prefix) {
        println!("{key}\t{value}");
    }
    Ok(())
}

fn parse_socket_address(value: &str) -> Result<SocketAddr, String> {
    value.parse().map_err(|error| format!("invalid socket address: {error}"))
}

fn kv_serve(address: &str, path: &str) -> Result<(), String> {
    let address = parse_socket_address(address)?;
    let listener = TcpListener::bind(address).map_err(|error| error.to_string())?;
    let actual = listener.local_addr().map_err(|error| error.to_string())?;
    println!("COMMONS KV listening on {actual} (loopback only)");
    println!("Press Ctrl+C to stop.");
    KvServer::serve_until(
        listener,
        path,
        4,
        128,
        Arc::new(AtomicBool::new(false)),
    )
    .map_err(|error| error.to_string())
}

fn remote_client(address: &str) -> Result<KvClient, String> {
    Ok(KvClient::new(parse_socket_address(address)?))
}

fn kv_remote_put(address: &str, key: &str, value_json: &str) -> Result<(), String> {
    let value = serde_json::from_str(value_json)
        .map_err(|error| format!("invalid JSON value: {error}"))?;
    let sequence = remote_client(address)?
        .put(key, value)
        .map_err(|error| error.to_string())?;
    println!("stored {key} at remote journal sequence {sequence}");
    Ok(())
}

fn kv_remote_get(address: &str, key: &str) -> Result<(), String> {
    match remote_client(address)?.get(key).map_err(|error| error.to_string())? {
        Some(value) => println!("{value}"),
        None => println!("null"),
    }
    Ok(())
}

fn kv_remote_delete(address: &str, key: &str) -> Result<(), String> {
    let removed = remote_client(address)?
        .delete(key)
        .map_err(|error| error.to_string())?;
    println!("{}", if removed { "deleted" } else { "not found" });
    Ok(())
}

fn kv_remote_scan(address: &str, prefix: &str) -> Result<(), String> {
    for (key, value) in remote_client(address)?
        .scan_prefix(prefix)
        .map_err(|error| error.to_string())?
    {
        println!("{key}\t{value}");
    }
    Ok(())
}

fn run_runtime_demo() -> Result<(), String> {
    let pool = WorkerPool::new(2, 8).map_err(|error| error.to_string())?;
    let sum = pool
        .submit(|| (1_u64..=100_000).sum::<u64>())
        .map_err(|error| error.to_string())?;
    let product = pool
        .submit(|| 42_u64 * 42)
        .map_err(|error| error.to_string())?;

    println!("worker threads: {}", pool.worker_count());
    println!("sum(1..=100000): {}", sum.join().map_err(|error| error.to_string())?);
    println!("42 * 42: {}", product.join().map_err(|error| error.to_string())?);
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
    println!("  journal-list <file>");
    println!("  kv-put <file> <key> <json>");
    println!("  kv-get <file> <key>");
    println!("  kv-delete <file> <key>");
    println!("  kv-scan <file> <prefix>");
    println!("  runtime-demo  Run bounded parallel tasks");
    println!("  kv-serve <127.0.0.1:7000> <file>");
    println!("  kv-remote-put <address> <key> <json>");
    println!("  kv-remote-get <address> <key>");
    println!("  kv-remote-delete <address> <key>");
    println!("  kv-remote-scan <address> <prefix>");
    println!("  version       Print CLI version");
    println!("  help          Print this message");
}
