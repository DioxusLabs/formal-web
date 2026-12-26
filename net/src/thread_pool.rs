//! Worker pool shared by subsystems that dispatch blocking work off their manager thread.

use std::thread::{self, JoinHandle};

use crossbeam_channel::{Sender, unbounded};

/// One job executed on a [`ThreadPool`] worker thread.
pub(crate) trait ThreadPoolJob: Send + 'static {
    /// The completion sent back to the manager thread.
    type Completion: Send + 'static;

    /// Runs the job and returns its completion; catches panics so one job cannot
    /// take down a worker thread.
    fn execute(self) -> Self::Completion;
}

/// A fixed-size pool of worker threads executing blocking jobs.
///
/// Dropping the pool closes the job channel, which ends every worker's receive
/// loop, then joins every worker.
pub(crate) struct ThreadPool<Job: ThreadPoolJob> {
    /// Human-readable subsystem name used in log messages.
    label: String,

    /// Channel to the worker threads, or `None` if no worker spawned; taking it
    /// on drop closes the channel and ends the worker loops.
    sender: Option<Sender<Job>>,

    /// Worker threads, joined on drop.
    workers: Vec<JoinHandle<()>>,
}

impl<Job: ThreadPoolJob> ThreadPool<Job> {
    pub(crate) fn new(
        label: &str,
        worker_prefix: &str,
        completion_sender: Sender<Job::Completion>,
    ) -> Self {
        let (sender, receiver) = unbounded::<Job>();
        let worker_count = thread::available_parallelism()
            .map(|count| count.get())
            .unwrap_or(2)
            .clamp(2, 8);
        let mut workers = Vec::with_capacity(worker_count);
        for index in 0..worker_count {
            let receiver = receiver.clone();
            let completion_sender = completion_sender.clone();
            let worker_label = label.to_owned();
            let worker = thread::Builder::new()
                .name(format!("{worker_prefix}-{index}"))
                .spawn(move || {
                    // Every worker's loop exits when the channel closes: ThreadPool::drop
                    // takes the sender, so receiver.recv() returns Err and the join completes.
                    while let Ok(job) = receiver.recv() {
                        let completion = job.execute();
                        if let Err(error) = completion_sender.send(completion) {
                            log::error!("failed to send {worker_label} job completion: {error}");
                            break;
                        }
                    }
                });
            match worker {
                Ok(handle) => workers.push(handle),
                Err(error) => {
                    log::error!("failed to spawn {label} worker thread: {error}");
                }
            }
        }
        Self {
            label: label.to_owned(),
            sender: Some(sender),
            workers,
        }
    }

    pub(crate) fn submit(&self, job: Job) {
        let Some(sender) = &self.sender else {
            return;
        };
        if let Err(error) = sender.send(job) {
            log::error!("failed to submit {} job: {error}", self.label);
        }
    }
}

impl<Job: ThreadPoolJob> Drop for ThreadPool<Job> {
    fn drop(&mut self) {
        // Taking the sender drops the last job-channel sender, so every worker's
        // receive loop exits before the joins below.
        self.sender.take();
        for worker in self.workers.drain(..) {
            if let Err(error) = worker.join() {
                log::error!("{} worker thread panicked: {error:?}", self.label);
            }
        }
    }
}
