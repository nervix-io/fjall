// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

/// What poisoned a database
///
/// A database is poisoned by the first failure after which its durable state is uncertain. From
/// then on it refuses every write, batch commit and persist with
/// [`Error::Poisoned`](crate::Error::Poisoned), and so does every write that is held back,
/// waiting for background work, when the database is poisoned.
#[derive(Debug)]
#[non_exhaustive]
pub enum PoisonCause<'a> {
    /// Writing to the journal, persisting it or applying a write to a memtable failed
    Write(&'a (dyn std::error::Error + 'static)),

    /// A background worker failed while rotating a memtable, flushing, compacting or
    /// maintaining the journals
    Worker(&'a crate::Error),

    /// A background worker panicked
    WorkerPanic,
}

impl std::fmt::Display for PoisonCause<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Write(error) => write!(f, "a write failed: {error}"),
            Self::Worker(error) => write!(f, "a background worker failed: {error}"),
            Self::WorkerPanic => write!(f, "a background worker panicked"),
        }
    }
}

/// Learns that a database has been poisoned, see [`DatabaseBuilder::with_poison_listener`](crate::DatabaseBuilder::with_poison_listener)
///
/// It is called once, right after the database is poisoned, by the thread that poisoned it: a
/// background worker, or the thread whose write failed, which may still hold the journal lock.
/// It must return promptly, must not panic and must not use the database.
pub type PoisonListener = Arc<dyn Fn(&PoisonCause<'_>) + Send + Sync>;

#[derive(Clone, Default)]
pub struct PoisonSignal(Arc<PoisonState>);

#[derive(Default)]
struct PoisonState {
    poisoned: AtomicBool,
    listener: Option<PoisonListener>,
}

impl std::fmt::Debug for PoisonSignal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("PoisonSignal")
            .field(&self.is_poisoned())
            .finish()
    }
}

impl PoisonSignal {
    pub fn new(listener: Option<PoisonListener>) -> Self {
        Self(Arc::new(PoisonState {
            poisoned: AtomicBool::new(false),
            listener,
        }))
    }

    pub fn is_poisoned(&self) -> bool {
        self.0.poisoned.load(Ordering::Acquire)
    }

    /// Poisons the database; only the first call tells the listener
    pub fn poison(&self, cause: &PoisonCause<'_>) {
        if self.0.poisoned.swap(true, Ordering::AcqRel) {
            return;
        }

        if let Some(listener) = &self.0.listener {
            listener(cause);
        }
    }
}

/// RAII guard to catch panics in background workers and poison a database
#[derive(Clone)]
pub struct PoisonDart(PoisonSignal);

impl PoisonDart {
    pub fn new(signal: PoisonSignal) -> Self {
        Self(signal)
    }

    pub fn poison(&self, cause: &PoisonCause<'_>) {
        self.0.poison(cause);
    }
}

impl Drop for PoisonDart {
    fn drop(&mut self) {
        if std::thread::panicking() {
            log::error!("Poisoning database because of panic in background worker");
            self.poison(&PoisonCause::WorkerPanic);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use test_log::test;

    /// A signal whose listener reports each cause it hears to the returned receiver
    fn listened_signal() -> (PoisonSignal, mpsc::Receiver<String>) {
        let (sender, receiver) = mpsc::channel();
        let signal = PoisonSignal::new(Some(Arc::new(move |cause: &PoisonCause<'_>| {
            sender.send(cause.to_string()).ok();
        })));

        (signal, receiver)
    }

    #[test]
    fn poison_tells_the_listener_once() {
        let (signal, heard) = listened_signal();

        assert!(!signal.is_poisoned());

        signal.poison(&PoisonCause::WorkerPanic);
        signal.poison(&PoisonCause::WorkerPanic);

        assert!(signal.is_poisoned());
        assert_eq!(
            heard.try_iter().collect::<Vec<_>>(),
            ["a background worker panicked"],
        );
    }

    #[test]
    fn panicking_worker_tells_the_listener() {
        let (signal, heard) = listened_signal();

        let dart = PoisonDart::new(signal.clone());
        let worker = std::thread::spawn(move || {
            let _dart = dart;
            panic!("worker fails");
        });

        assert!(worker.join().is_err());
        assert!(signal.is_poisoned());
        assert_eq!(
            heard.try_iter().collect::<Vec<_>>(),
            ["a background worker panicked"],
        );
    }
}
