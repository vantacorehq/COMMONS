//! Bounded synchronous worker pool for CPU and blocking workloads.
//!
//! The pool uses a bounded submission queue. Saturation is explicit: submit
//! returns PoolError::QueueFull instead of allowing unbounded memory growth.
//! Panics are isolated to the submitted task and do not terminate the worker.

use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use thiserror::Error;

type Job = Box<dyn FnOnce() + Send + 'static>;

enum Message {
    Run(Job),
}

/// Errors that prevent a worker pool from being constructed.
#[derive(Debug, Error)]
pub enum PoolBuildError {
    #[error("worker count must be greater than zero")]
    ZeroWorkers,
    #[error("queue capacity must be greater than zero")]
    ZeroQueueCapacity,
    #[error("failed to spawn worker thread: {0}")]
    ThreadSpawn(#[from] io::Error),
}

/// Errors returned when submitting work.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PoolError {
    #[error("work queue is full")]
    QueueFull,
    #[error("worker pool is shutting down")]
    ShuttingDown,
}

/// Errors returned by a completed task.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum TaskError {
    #[error("task panicked")]
    Panicked,
    #[error("worker stopped before returning a result")]
    WorkerStopped,
}

/// A handle for retrieving a task's result.
pub struct TaskHandle<T> {
    receiver: Receiver<Result<T, TaskError>>,
}

impl<T> TaskHandle<T> {
    /// Wait for the task to finish and return its value or failure.
    pub fn join(self) -> Result<T, TaskError> {
        self.receiver
            .recv()
            .map_err(|_| TaskError::WorkerStopped)?
    }
}

/// Fixed-size worker pool with bounded backpressure.
pub struct WorkerPool {
    sender: Option<SyncSender<Message>>,
    workers: Vec<JoinHandle<()>>,
    queue_capacity: usize,
}

impl WorkerPool {
    /// Start worker_count threads and allow at most queue_capacity queued jobs.
    pub fn new(
        worker_count: usize,
        queue_capacity: usize,
    ) -> Result<Self, PoolBuildError> {
        if worker_count == 0 {
            return Err(PoolBuildError::ZeroWorkers);
        }
        if queue_capacity == 0 {
            return Err(PoolBuildError::ZeroQueueCapacity);
        }

        let (sender, receiver) = mpsc::sync_channel::<Message>(queue_capacity);
        let receiver = Arc::new(Mutex::new(receiver));
        let mut workers = Vec::with_capacity(worker_count);

        for index in 0..worker_count {
            let worker_receiver = Arc::clone(&receiver);
            let worker = thread::Builder::new()
                .name(format!("commons-worker-{index}"))
                .spawn(move || worker_loop(worker_receiver))?;
            workers.push(worker);
        }

        Ok(Self {
            sender: Some(sender),
            workers,
            queue_capacity,
        })
    }

    /// Submit a task without blocking. A full queue returns QueueFull.
    pub fn submit<F, T>(&self, task: F) -> Result<TaskHandle<T>, PoolError>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let sender = self.sender.as_ref().ok_or(PoolError::ShuttingDown)?;
        let (result_sender, result_receiver) = mpsc::sync_channel(1);
        let job = Box::new(move || {
            let result =
                catch_unwind(AssertUnwindSafe(task)).map_err(|_| TaskError::Panicked);
            let _ = result_sender.send(result);
        });

        match sender.try_send(Message::Run(job)) {
            Ok(()) => Ok(TaskHandle {
                receiver: result_receiver,
            }),
            Err(TrySendError::Full(_)) => Err(PoolError::QueueFull),
            Err(TrySendError::Disconnected(_)) => Err(PoolError::ShuttingDown),
        }
    }

    pub fn worker_count(&self) -> usize {
        self.workers.len()
    }

    pub fn queue_capacity(&self) -> usize {
        self.queue_capacity
    }
}

impl Drop for WorkerPool {
    fn drop(&mut self) {
        drop(self.sender.take());
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

fn worker_loop(receiver: Arc<Mutex<Receiver<Message>>>) {
    loop {
        let message = match receiver.lock() {
            Ok(guard) => guard.recv(),
            Err(poisoned) => poisoned.into_inner().recv(),
        };

        match message {
            Ok(Message::Run(job)) => job(),
            Err(_) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn executes_tasks_and_returns_results() {
        let pool = WorkerPool::new(2, 8).unwrap();
        let first = pool.submit(|| 6 * 7).unwrap();
        let second = pool.submit(|| "commons").unwrap();

        assert_eq!(first.join().unwrap(), 42);
        assert_eq!(second.join().unwrap(), "commons");
    }

    #[test]
    fn isolates_panics_and_keeps_worker_available() {
        let pool = WorkerPool::new(1, 4).unwrap();
        let failed = pool.submit(|| panic!("task failure")).unwrap();
        let successful = pool.submit(|| 42).unwrap();

        assert_eq!(failed.join(), Err(TaskError::Panicked));
        assert_eq!(successful.join().unwrap(), 42);
    }

    #[test]
    fn applies_backpressure_when_queue_is_full() {
        let pool = WorkerPool::new(1, 1).unwrap();
        let (started_sender, started_receiver) = mpsc::channel();
        let (release_sender, release_receiver) = mpsc::channel();

        let running = pool
            .submit(move || {
                started_sender.send(()).unwrap();
                release_receiver.recv().unwrap();
                1
            })
            .unwrap();
        started_receiver
            .recv_timeout(Duration::from_secs(2))
            .unwrap();

        let queued = pool.submit(|| 2).unwrap();
        assert!(matches!(
            pool.submit(|| 3),
            Err(PoolError::QueueFull)
        ));

        release_sender.send(()).unwrap();
        assert_eq!(running.join().unwrap(), 1);
        assert_eq!(queued.join().unwrap(), 2);
    }

    #[test]
    fn rejects_invalid_pool_configuration() {
        assert!(matches!(
            WorkerPool::new(0, 1),
            Err(PoolBuildError::ZeroWorkers)
        ));
        assert!(matches!(
            WorkerPool::new(1, 0),
            Err(PoolBuildError::ZeroQueueCapacity)
        ));
    }

    #[test]
    fn reports_pool_configuration() {
        let pool = WorkerPool::new(3, 12).unwrap();
        assert_eq!(pool.worker_count(), 3);
        assert_eq!(pool.queue_capacity(), 12);
    }
}
