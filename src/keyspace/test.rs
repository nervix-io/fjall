use crate::{
    poison::PoisonCause, AbstractTree, Database, KeyspaceCreateOptions, UserKey, UserValue,
};
use std::{sync::mpsc, time::Duration};

#[test_log::test]
#[ignore = "flimsy because of the compaction check, probably race condition... run the compaction synchronously"]
fn keyspace_ingest() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;

    let db = Database::builder(&folder).worker_threads(0).open()?;
    let items = db.keyspace("items", KeyspaceCreateOptions::default)?;

    {
        let mut ingest = items.start_ingestion()?;

        for (k, v) in [0u8, 1, 2, 3, 4, 5]
            .into_iter()
            .map(|i| (UserKey::new(&i.to_be_bytes()), UserValue::empty()))
        {
            ingest.write(k, v)?;
        }

        ingest.finish()?;
    };
    assert_eq!(6, items.len()?);
    assert_eq!(1, items.table_count());

    {
        let mut ingest = items.start_ingestion()?;

        for (k, v) in [1u8, 6, 7, 8, 9]
            .into_iter()
            .map(|i| (UserKey::new(&i.to_be_bytes()), UserValue::empty()))
        {
            ingest.write(k, v)?;
        }

        ingest.finish()?;
    }
    assert_eq!(10, items.len()?);
    assert_eq!(2, items.table_count());

    {
        let mut ingest = items.start_ingestion()?;

        for (k, v) in [10u8, 11, 12]
            .into_iter()
            .map(|i| (UserKey::new(&i.to_be_bytes()), UserValue::empty()))
        {
            ingest.write(k, v)?;
        }

        ingest.finish()?;
    }
    assert_eq!(13, items.len()?);
    assert_eq!(3, items.table_count());

    {
        let mut ingest = items.start_ingestion()?;

        for (k, v) in [13u8, 14]
            .into_iter()
            .map(|i| (UserKey::new(&i.to_be_bytes()), UserValue::empty()))
        {
            ingest.write(k, v)?;
        }

        ingest.finish()?;
    }
    assert_eq!(15, items.len()?);
    assert_eq!(4, items.table_count());

    while !db.worker_pool.sender.is_empty() {}
    assert_eq!(1, items.table_count());

    Ok(())
}

/// Starts `write` on its own thread, checks that the keyspace holds it back, poisons the database
/// and returns what the write then returned.
///
/// A held back write only ends when background work catches up, and a poisoned database runs no
/// more background work, so before the write noticed poisoning it waited forever.
fn poison_while_held_back(
    db: &Database,
    write: impl FnOnce() -> crate::Result<()> + Send + 'static,
) -> crate::Result<()> {
    let (sender, receiver) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        sender.send(write()).ok();
    });

    assert!(
        matches!(
            receiver.recv_timeout(Duration::from_millis(500)),
            Err(mpsc::RecvTimeoutError::Timeout),
        ),
        "the write must be held back before the database is poisoned",
    );

    db.is_poisoned.poison(&PoisonCause::WorkerPanic);

    #[expect(clippy::expect_used)]
    let result = receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("a held back write must end once the database is poisoned");

    #[expect(clippy::expect_used)]
    writer.join().expect("the writer should not panic");

    result
}

/// Leaves `count` sealed memtables in the keyspace of a database that runs no workers, so
/// none of them is flushed.
fn seal_memtables(keyspace: &crate::Keyspace, count: usize) -> crate::Result<()> {
    for i in 0..count {
        keyspace.insert(i.to_be_bytes(), "sealed")?;
        assert!(keyspace.rotate_memtable()?);
    }

    assert_eq!(count, keyspace.sealed_memtable_count());

    Ok(())
}

#[test_log::test]
fn write_held_back_by_sealed_memtables_ends_when_poisoned() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder)
        .worker_threads_unchecked(0)
        .open()?;
    let items = db.keyspace("items", KeyspaceCreateOptions::default)?;

    seal_memtables(&items, 4)?;

    let held_back = items.clone();
    let result = poison_while_held_back(&db, move || held_back.insert("held", "back"));

    assert!(matches!(result, Err(crate::Error::Poisoned)), "{result:?}");
    assert!(matches!(
        items.insert("after", "poison"),
        Err(crate::Error::Poisoned)
    ));

    Ok(())
}

#[test_log::test]
fn removal_held_back_by_sealed_memtables_ends_when_poisoned() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder)
        .worker_threads_unchecked(0)
        .open()?;
    let items = db.keyspace("items", KeyspaceCreateOptions::default)?;

    seal_memtables(&items, 4)?;

    let result = poison_while_held_back(&db, move || items.remove("held"));

    assert!(matches!(result, Err(crate::Error::Poisoned)), "{result:?}");

    Ok(())
}

#[test_log::test]
fn batch_held_back_by_sealed_memtables_ends_when_poisoned() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder)
        .worker_threads_unchecked(0)
        .open()?;
    let items = db.keyspace("items", KeyspaceCreateOptions::default)?;

    seal_memtables(&items, 4)?;

    let mut batch = db.batch();
    batch.insert(&items, "held", "back");
    let result = poison_while_held_back(&db, move || batch.commit());

    assert!(matches!(result, Err(crate::Error::Poisoned)), "{result:?}");

    Ok(())
}

#[test_log::test]
fn write_halted_by_l0_runs_ends_when_poisoned() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder)
        .worker_threads_unchecked(0)
        .open()?;
    let items = db.keyspace("items", KeyspaceCreateOptions::default)?;

    // Without workers nothing compacts, and tables whose key ranges overlap cannot share a run,
    // so every flushed memtable stays its own run in L0
    for _ in 0..30 {
        items.insert("a", "run")?;
        items.insert("z", "run")?;
        items.tree.flush_active_memtable(0)?;
    }

    assert_eq!(0, items.sealed_memtable_count());
    assert_eq!(30, items.tree.l0_run_count());

    let result = poison_while_held_back(&db, move || items.insert("held", "back"));

    assert!(matches!(result, Err(crate::Error::Poisoned)), "{result:?}");

    Ok(())
}
