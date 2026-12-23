use fjall::{Database, KeyspaceCreateOptions, PoisonCause};
use std::{
    sync::{mpsc, Arc, Mutex},
    time::Duration,
};
use test_log::test;

/// What the listener heard: whether a background worker poisoned the database, and the cause
type Heard = (bool, String);

fn listening_database(
    folder: &std::path::Path,
) -> fjall::Result<(Database, mpsc::Receiver<Heard>)> {
    let (sender, receiver) = mpsc::channel();
    let sender = Mutex::new(sender);

    let db = Database::builder(folder)
        .worker_threads(1)
        .with_poison_listener(Arc::new(move |cause: &PoisonCause<'_>| {
            let heard = (matches!(cause, PoisonCause::Worker(_)), cause.to_string());

            #[expect(clippy::unwrap_used)]
            sender.lock().unwrap().send(heard).ok();
        }))
        .open()?;

    Ok((db, receiver))
}

#[test]
fn poison_listener_learns_of_a_failed_flush() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let (db, heard) = listening_database(folder.path())?;
    let items = db.keyspace("items", KeyspaceCreateOptions::default)?;

    items.insert("a", "a")?;

    // Without its tables folder, the flush of the keyspace cannot write its table
    std::fs::remove_dir_all(items.path().join("tables"))?;
    assert!(items.rotate_memtable()?);

    #[expect(clippy::expect_used)]
    let (by_worker, cause) = heard
        .recv_timeout(Duration::from_secs(30))
        .expect("the listener must learn of the failed flush without another write");

    assert!(by_worker, "{cause}");
    assert!(cause.starts_with("a background worker failed: "), "{cause}");

    assert!(matches!(
        items.insert("b", "b"),
        Err(fjall::Error::Poisoned)
    ));

    // The listener is told once
    assert!(matches!(
        heard.recv_timeout(Duration::from_millis(100)),
        Err(mpsc::RecvTimeoutError::Timeout),
    ));

    Ok(())
}

#[test]
fn poison_listener_is_not_called_while_the_database_is_healthy() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let (db, heard) = listening_database(folder.path())?;
    let items = db.keyspace("items", KeyspaceCreateOptions::default)?;

    items.insert("a", "a")?;
    items.rotate_memtable_and_wait()?;
    items.insert("b", "b")?;
    db.persist(fjall::PersistMode::SyncAll)?;
    drop(items);
    drop(db);

    // A worker thread may still be letting go of the listener, so the channel may not be closed yet
    assert!(heard.try_recv().is_err());

    Ok(())
}
