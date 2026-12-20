//! Bounded TCP transport for remote access to the COMMONS key-value engine.
//!
//! The initial protocol intentionally binds to loopback only. It has no TLS or
//! authentication and must not be exposed to untrusted networks.

use commons_kv::{KvOperation, KvStore};
use commons_runtime::{PoolError, WorkerPool};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use thiserror::Error;

const PROTOCOL_VERSION: u16 = 1;
const MAX_FRAME_BYTES: usize = 1024 * 1024;
const POLL_INTERVAL: Duration = Duration::from_millis(5);

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("network I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON protocol error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("frame length must be between 1 and {MAX_FRAME_BYTES} bytes")]
    InvalidFrameLength,
    #[error("server must bind to a loopback address; unauthenticated TCP is not exposed")]
    NonLoopbackBind,
    #[error("remote operation failed: {0}")]
    Remote(String),
    #[error("key-value store error: {0}")]
    Store(String),
    #[error("worker pool error: {0}")]
    Pool(#[from] commons_runtime::PoolBuildError),
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Request {
    Put { key: String, value: Value },
    Get { key: String },
    Delete { key: String },
    ScanPrefix { prefix: String },
    Transaction { operations: Vec<WireOperation> },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum WireOperation {
    Put { key: String, value: Value },
    Delete { key: String },
}

#[derive(Debug, Serialize, Deserialize)]
struct RequestEnvelope {
    version: u16,
    request: Request,
}

#[derive(Debug, Serialize, Deserialize)]
struct Response {
    version: u16,
    ok: bool,
    result: Option<Value>,
    error: Option<String>,
}

impl Response {
    fn success(result: Value) -> Self {
        Self {
            version: PROTOCOL_VERSION,
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    fn failure(error: impl Into<String>) -> Self {
        Self {
            version: PROTOCOL_VERSION,
            ok: false,
            result: None,
            error: Some(error.into()),
        }
    }
}

/// Loopback-only TCP server for the embedded key-value database.
pub struct KvServer;

impl KvServer {
    /// Serve requests until the supplied shutdown flag becomes true.
    ///
    /// Connections are dispatched through a bounded worker pool. When its
    /// queue is full, the newly accepted connection is closed instead of
    /// growing memory without bound.
    pub fn serve_until(
        listener: TcpListener,
        store_path: impl AsRef<Path>,
        worker_count: usize,
        queue_capacity: usize,
        shutdown: Arc<AtomicBool>,
    ) -> Result<(), TransportError> {
        if !listener.local_addr()?.ip().is_loopback() {
            return Err(TransportError::NonLoopbackBind);
        }
        listener.set_nonblocking(true)?;

        let store = Arc::new(Mutex::new(
            KvStore::open(store_path).map_err(|error| TransportError::Store(error.to_string()))?,
        ));
        let pool = WorkerPool::new(worker_count, queue_capacity)?;

        while !shutdown.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((stream, _peer)) => {
                    let shared_store = Arc::clone(&store);
                    let submitted = pool.submit(move || {
                        let _ = handle_connection(stream, shared_store);
                    });
                    match submitted {
                        Ok(task) => drop(task),
                        Err(PoolError::QueueFull | PoolError::ShuttingDown) => {
                            // Dropping the stream closes the overloaded connection.
                        }
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(POLL_INTERVAL);
                }
                Err(error) => return Err(TransportError::Io(error)),
            }
        }

        drop(pool);
        Ok(())
    }
}

fn handle_connection(
    mut stream: TcpStream,
    store: Arc<Mutex<KvStore>>,
) -> Result<(), TransportError> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let request_bytes = read_frame(&mut stream)?;
    let response = match serde_json::from_slice::<RequestEnvelope>(&request_bytes) {
        Ok(envelope) if envelope.version != PROTOCOL_VERSION => Response::failure(format!(
            "unsupported protocol version: {}",
            envelope.version
        )),
        Ok(envelope) => match store.lock() {
            Ok(mut guard) => match execute(envelope.request, &mut guard) {
                Ok(value) => Response::success(value),
                Err(error) => Response::failure(error),
            },
            Err(_) => Response::failure("database lock is poisoned"),
        },
        Err(error) => Response::failure(format!("invalid request: {error}")),
    };
    write_frame(&mut stream, &serde_json::to_vec(&response)?)
}

fn execute(request: Request, store: &mut KvStore) -> Result<Value, String> {
    match request {
        Request::Put { key, value } => store
            .put(key, value)
            .map(Value::from)
            .map_err(|error| error.to_string()),
        Request::Get { key } => match store.get(&key) {
            Some(value) => Ok(serde_json::json!({"found": true, "value": value})),
            None => Ok(serde_json::json!({"found": false})),
        },
        Request::Delete { key } => store
            .delete(&key)
            .map(Value::from)
            .map_err(|error| error.to_string()),
        Request::ScanPrefix { prefix } => {
            serde_json::to_value(store.scan_prefix(&prefix)).map_err(|error| error.to_string())
        }
        Request::Transaction { operations } => {
            let operations = operations
                .into_iter()
                .map(|operation| match operation {
                    WireOperation::Put { key, value } => KvOperation::put(key, value),
                    WireOperation::Delete { key } => KvOperation::delete(key),
                })
                .collect::<Vec<_>>();
            store
                .transaction(operations)
                .map(Value::from)
                .map_err(|error| error.to_string())
        }
    }
}

/// TCP client. Each operation uses one request/response connection.
pub struct KvClient {
    address: SocketAddr,
    timeout: Duration,
}

impl KvClient {
    pub fn new(address: SocketAddr) -> Self {
        Self {
            address,
            timeout: Duration::from_secs(5),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn put(&self, key: impl Into<String>, value: Value) -> Result<u64, TransportError> {
        let result = self.request(Request::Put {
            key: key.into(),
            value,
        })?;
        result.as_u64().ok_or_else(|| {
            TransportError::Remote("server returned an invalid sequence number".to_owned())
        })
    }

    pub fn get(&self, key: impl Into<String>) -> Result<Option<Value>, TransportError> {
        let result = self.request(Request::Get { key: key.into() })?;
        match result.get("found").and_then(Value::as_bool) {
            Some(true) => result.get("value").cloned().map(Some).ok_or_else(|| {
                TransportError::Remote("server omitted the stored value".to_owned())
            }),
            Some(false) => Ok(None),
            None => Err(TransportError::Remote(
                "server returned an invalid get result".to_owned(),
            )),
        }
    }

    pub fn delete(&self, key: impl Into<String>) -> Result<bool, TransportError> {
        let result = self.request(Request::Delete { key: key.into() })?;
        result.as_bool().ok_or_else(|| {
            TransportError::Remote("server returned an invalid delete result".to_owned())
        })
    }

    /// Atomically apply a batch of mutations in one server-side WAL record.
    pub fn transaction<I>(&self, operations: I) -> Result<u64, TransportError>
    where
        I: IntoIterator<Item = KvOperation>,
    {
        let operations = operations
            .into_iter()
            .map(|operation| match operation {
                KvOperation::Put { key, value } => WireOperation::Put { key, value },
                KvOperation::Delete { key } => WireOperation::Delete { key },
            })
            .collect();
        let result = self.request(Request::Transaction { operations })?;
        result.as_u64().ok_or_else(|| {
            TransportError::Remote("server returned an invalid transaction sequence".to_owned())
        })
    }

    pub fn scan_prefix(
        &self,
        prefix: impl Into<String>,
    ) -> Result<Vec<(String, Value)>, TransportError> {
        let result = self.request(Request::ScanPrefix {
            prefix: prefix.into(),
        })?;
        serde_json::from_value(result).map_err(TransportError::Json)
    }

    fn request(&self, request: Request) -> Result<Value, TransportError> {
        let mut stream = TcpStream::connect_timeout(&self.address, self.timeout)?;
        stream.set_read_timeout(Some(self.timeout))?;
        stream.set_write_timeout(Some(self.timeout))?;
        let envelope = RequestEnvelope {
            version: PROTOCOL_VERSION,
            request,
        };
        let payload = serde_json::to_vec(&envelope)?;
        write_frame(&mut stream, &payload)?;
        let response: Response = serde_json::from_slice(&read_frame(&mut stream)?)?;

        if response.version != PROTOCOL_VERSION {
            return Err(TransportError::Remote(format!(
                "unsupported response protocol version: {}",
                response.version
            )));
        }
        if !response.ok {
            return Err(TransportError::Remote(
                response
                    .error
                    .unwrap_or_else(|| "unspecified server error".to_owned()),
            ));
        }
        response
            .result
            .ok_or_else(|| TransportError::Remote("response omitted result".to_owned()))
    }
}

fn read_frame(stream: &mut TcpStream) -> Result<Vec<u8>, TransportError> {
    let mut length_bytes = [0_u8; 4];
    stream.read_exact(&mut length_bytes)?;
    let length = u32::from_le_bytes(length_bytes) as usize;
    if length == 0 || length > MAX_FRAME_BYTES {
        return Err(TransportError::InvalidFrameLength);
    }

    let mut payload = vec![0_u8; length];
    stream.read_exact(&mut payload)?;
    Ok(payload)
}

fn write_frame(stream: &mut TcpStream, payload: &[u8]) -> Result<(), TransportError> {
    if payload.is_empty() || payload.len() > MAX_FRAME_BYTES {
        return Err(TransportError::InvalidFrameLength);
    }
    let length = u32::try_from(payload.len()).map_err(|_| TransportError::InvalidFrameLength)?;
    stream.write_all(&length.to_le_bytes())?;
    stream.write_all(payload)?;
    stream.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    static NEXT_ID: AtomicU64 = AtomicU64::new(0);

    fn temp_path() -> std::path::PathBuf {
        let id = NEXT_ID.fetch_add(1, AtomicOrdering::Relaxed);
        std::env::temp_dir().join(format!("commons-transport-{}-{id}.wal", std::process::id()))
    }

    fn start_server(path: &Path) -> (SocketAddr, Arc<AtomicBool>, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let server_shutdown = Arc::clone(&shutdown);
        let path = path.to_owned();
        let handle = thread::spawn(move || {
            KvServer::serve_until(listener, path, 2, 16, server_shutdown).unwrap();
        });
        (address, shutdown, handle)
    }

    #[test]
    fn remote_crud_and_prefix_scan_work() {
        let path = temp_path();
        let (address, shutdown, server) = start_server(&path);
        let client = KvClient::new(address);

        assert_eq!(client.put("users/2", json!({"name": "Lin"})).unwrap(), 1);
        assert_eq!(client.put("users/1", json!({"name": "Ada"})).unwrap(), 2);
        assert_eq!(client.get("users/1").unwrap(), Some(json!({"name": "Ada"})));
        assert_eq!(
            client.scan_prefix("users/").unwrap(),
            vec![
                ("users/1".to_owned(), json!({"name": "Ada"})),
                ("users/2".to_owned(), json!({"name": "Lin"})),
            ]
        );
        assert!(client.delete("users/1").unwrap());
        assert_eq!(client.get("users/1").unwrap(), None);
        client.put("nullable", Value::Null).unwrap();
        assert_eq!(client.get("nullable").unwrap(), Some(Value::Null));
        assert!(matches!(
            client.put("", json!(0)),
            Err(TransportError::Remote(_))
        ));

        let transaction_sequence = client
            .transaction([
                KvOperation::put("users/3", json!({"name": "Grace"})),
                KvOperation::put("users/4", json!({"name": "Edsger"})),
                KvOperation::delete("users/2"),
            ])
            .unwrap();
        assert_eq!(transaction_sequence, 5);
        assert_eq!(
            client.get("users/3").unwrap(),
            Some(json!({"name": "Grace"}))
        );
        assert_eq!(
            client.get("users/4").unwrap(),
            Some(json!({"name": "Edsger"}))
        );
        assert_eq!(client.get("users/2").unwrap(), None);
        assert!(matches!(
            client.transaction([KvOperation::put("", json!(1))]),
            Err(TransportError::Remote(_))
        ));
        assert!(matches!(
            client.transaction([]),
            Err(TransportError::Remote(_))
        ));

        shutdown.store(true, Ordering::Release);
        server.join().unwrap();
        let recovered = KvStore::open(&path).unwrap();
        assert_eq!(recovered.get("users/2"), Some(&json!({"name": "Lin"})));
        assert!(recovered.get("users/1").is_none());
        assert_eq!(recovered.get("users/3"), Some(&json!({"name": "Grace"})));
        assert_eq!(recovered.get("users/4"), Some(&json!({"name": "Edsger"})));
        assert!(recovered.get("users/2").is_none());
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_non_loopback_listener() {
        let listener = TcpListener::bind("0.0.0.0:0").unwrap();
        let path = temp_path();
        let result = KvServer::serve_until(listener, &path, 1, 1, Arc::new(AtomicBool::new(true)));
        assert!(matches!(result, Err(TransportError::NonLoopbackBind)));
    }

    #[test]
    fn rejects_unsupported_protocol_versions() {
        let path = temp_path();
        let (address, shutdown, server) = start_server(&path);
        let mut stream = TcpStream::connect(address).unwrap();
        let envelope = RequestEnvelope {
            version: PROTOCOL_VERSION + 1,
            request: Request::Get {
                key: "missing".to_owned(),
            },
        };
        let payload = serde_json::to_vec(&envelope).unwrap();
        write_frame(&mut stream, &payload).unwrap();

        let response: Response = serde_json::from_slice(&read_frame(&mut stream).unwrap()).unwrap();
        assert!(!response.ok);
        assert!(response
            .error
            .as_deref()
            .unwrap()
            .contains("unsupported protocol version"));

        shutdown.store(true, Ordering::Release);
        server.join().unwrap();
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_oversized_frames() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let sender = thread::spawn(move || {
            let mut stream = TcpStream::connect(address).unwrap();
            stream
                .write_all(&((MAX_FRAME_BYTES as u32) + 1).to_le_bytes())
                .unwrap();
        });
        let (mut stream, _) = listener.accept().unwrap();
        assert!(matches!(
            read_frame(&mut stream),
            Err(TransportError::InvalidFrameLength)
        ));
        sender.join().unwrap();
    }
}
