use std::{
    sync::{
        Barrier,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use super::*;

const WAIT: Duration = Duration::from_secs(15);

#[test]
fn concurrent_readers_pin_the_same_disk_view() {
    fn assert_send_sync<T: Send + Sync>() {}

    assert_send_sync::<MiniDB>();
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(MiniDB::open(directory.path()).unwrap());
    db.put(b"disk", &[5; 8192]).unwrap();
    db.flush().unwrap();
    db.put(b"memory", b"live").unwrap();
    db.delete(b"removed").unwrap();

    let (pinned, snapshots) = mpsc::channel();
    let readers: Vec<_> = (0..6)
        .map(|_| {
            let db = Arc::clone(&db);
            let pinned = pinned.clone();
            let (resume, pause) = mpsc::channel();
            let reader = thread::spawn(move || {
                assert_eq!(db.get(b"memory").unwrap(), Some(b"live".to_vec()));
                assert_eq!(db.get(b"removed").unwrap(), None);
                let disk = db
                    .get_with(b"disk", || {
                        pinned.send(()).unwrap();
                        pause.recv_timeout(WAIT).unwrap();
                    })
                    .unwrap();
                assert_eq!(disk, Some(vec![5; 8192]));
            });
            (resume, reader)
        })
        .collect();
    for _ in &readers {
        snapshots.recv_timeout(WAIT).unwrap();
    }
    db.put(b"disk", b"updated").unwrap();
    assert_eq!(db.get(b"disk").unwrap(), Some(b"updated".to_vec()));
    for (resume, _) in &readers {
        resume.send(()).unwrap();
    }
    for (_, reader) in readers {
        reader.join().unwrap();
    }
    Arc::into_inner(db).unwrap().close().unwrap();
}

#[test]
fn readers_see_only_wal_synced_publications_and_same_key_writers_serialize() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(MiniDB::open(directory.path()).unwrap());
    db.put(b"key", b"original").unwrap();
    db.flush().unwrap();

    let (at_first_sync, first_sync) = mpsc::channel();
    let (resume_first, pause_first) = mpsc::channel();
    let first = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            db.mutate_with(b"key", Some(b"replacement"), move |stage| {
                if stage == WalStage::AfterSync {
                    at_first_sync.send(()).unwrap();
                    pause_first.recv_timeout(WAIT).unwrap();
                }
                Ok(())
            })
            .unwrap();
        })
    };

    first_sync.recv_timeout(WAIT).unwrap();
    assert_eq!(db.get(b"key").unwrap(), Some(b"original".to_vec()));

    let (at_second_sync, second_sync) = mpsc::channel();
    let (resume_second, pause_second) = mpsc::channel();
    let second = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            db.mutate_with(b"key", None, move |stage| {
                if stage == WalStage::BeforeSync {
                    at_second_sync.send(()).unwrap();
                    pause_second.recv_timeout(WAIT).unwrap();
                }
                Ok(())
            })
            .unwrap();
        })
    };
    db.wait_for_pending_writes(1);
    resume_first.send(()).unwrap();
    first.join().unwrap();
    second_sync.recv_timeout(WAIT).unwrap();
    assert_eq!(db.get(b"key").unwrap(), Some(b"replacement".to_vec()));
    resume_second.send(()).unwrap();
    second.join().unwrap();
    assert_eq!(db.get(b"key").unwrap(), None);
    Arc::into_inner(db).unwrap().close().unwrap();
    assert_eq!(
        MiniDB::open(directory.path()).unwrap().get(b"key").unwrap(),
        None
    );
}

impl MiniDB {
    pub(super) fn wait_for_pending_writes(&self, count: usize) {
        let deadline = Instant::now() + WAIT;
        while self.writers.pending_len() < count {
            assert!(
                Instant::now() < deadline,
                "expected {count} pending requests"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }
}

pub(super) fn pause_wal_writer(db: &Arc<MiniDB>) -> (mpsc::Sender<()>, JoinHandle<()>) {
    let (reached, checkpoint) = mpsc::channel();
    let (resume, pause) = mpsc::channel();
    let db = Arc::clone(db);
    let writer = thread::spawn(move || {
        db.mutate_with(b"blocker", Some(b"ready"), move |stage| {
            if stage == WalStage::BeforeSync {
                reached.send(()).unwrap();
                pause.recv_timeout(WAIT).unwrap();
            }
            Ok(())
        })
        .unwrap();
    });
    checkpoint.recv_timeout(WAIT).unwrap();
    (resume, writer)
}

#[test]
fn queued_mutations_share_a_sync_and_flush_delimits_groups() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(MiniDB::open(directory.path()).unwrap());
    db.put(b"key", b"original").unwrap();
    let (resume, blocker) = pause_wal_writer(&db);
    let (events, stages) = mpsc::channel();
    let (resume_group, pause_group) = mpsc::channel();
    let replacement = {
        let db = Arc::clone(&db);
        let events = events.clone();
        thread::spawn(move || {
            db.mutate_with(b"key", Some(b"updated"), move |stage| {
                events.send(("replace", stage)).unwrap();
                if stage != WalStage::HeaderWritten {
                    pause_group.recv_timeout(WAIT).unwrap();
                }
                Ok(())
            })
            .unwrap();
        })
    };
    db.wait_for_pending_writes(1);
    let deletion = {
        let db = Arc::clone(&db);
        let events = events.clone();
        thread::spawn(move || {
            db.mutate_with(b"key", None, move |stage| {
                events.send(("delete", stage)).unwrap();
                Ok(())
            })
            .unwrap();
        })
    };
    db.wait_for_pending_writes(2);
    let barrier = {
        let db = Arc::clone(&db);
        thread::spawn(move || db.flush().unwrap())
    };
    db.wait_for_pending_writes(3);
    let (resume_suffix, pause_suffix) = mpsc::channel();
    let suffix = {
        let db = Arc::clone(&db);
        thread::spawn(move || {
            db.mutate_with(b"key", Some(b"after flush"), move |stage| {
                events.send(("suffix", stage)).unwrap();
                if stage == WalStage::BeforeSync {
                    pause_suffix.recv_timeout(WAIT).unwrap();
                }
                Ok(())
            })
            .unwrap();
        })
    };
    db.wait_for_pending_writes(4);
    resume.send(()).unwrap();
    blocker.join().unwrap();

    for expected in [
        ("replace", WalStage::HeaderWritten),
        ("delete", WalStage::HeaderWritten),
        ("replace", WalStage::BeforeSync),
    ] {
        assert_eq!(stages.recv_timeout(WAIT).unwrap(), expected);
    }
    assert_eq!(db.get(b"key").unwrap(), Some(b"original".to_vec()));
    assert!(!replacement.is_finished());
    assert!(!deletion.is_finished());
    assert!(!barrier.is_finished());
    resume_group.send(()).unwrap();
    for expected in [
        ("delete", WalStage::BeforeSync),
        ("replace", WalStage::AfterSync),
    ] {
        assert_eq!(stages.recv_timeout(WAIT).unwrap(), expected);
    }
    assert_eq!(db.get(b"key").unwrap(), Some(b"original".to_vec()));
    resume_group.send(()).unwrap();
    for expected in [
        ("delete", WalStage::AfterSync),
        ("suffix", WalStage::HeaderWritten),
        ("suffix", WalStage::BeforeSync),
    ] {
        assert_eq!(stages.recv_timeout(WAIT).unwrap(), expected);
    }
    replacement.join().unwrap();
    deletion.join().unwrap();
    barrier.join().unwrap();
    assert!(db.shared.read_view().memtable.is_empty());
    assert_eq!(
        Manifest::load(directory.path())
            .unwrap()
            .unwrap()
            .generation,
        1
    );
    assert_eq!(db.get(b"key").unwrap(), None);
    resume_suffix.send(()).unwrap();
    suffix.join().unwrap();
    assert_eq!(db.get(b"key").unwrap(), Some(b"after flush".to_vec()));
}

#[test]
fn a_failed_group_publishes_nothing_and_requires_reopen() {
    for (failure_stage, operation) in [
        (WalStage::HeaderWritten, "append WAL record"),
        (WalStage::BeforeSync, "synchronize WAL record"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let db = Arc::new(MiniDB::open(directory.path()).unwrap());
        db.put(b"key", b"original").unwrap();
        let (resume, blocker) = pause_wal_writer(&db);
        let first = {
            let db = Arc::clone(&db);
            thread::spawn(move || db.put(b"key", b"unacknowledged"))
        };
        db.wait_for_pending_writes(1);
        let second = {
            let db = Arc::clone(&db);
            thread::spawn(move || {
                db.mutate_with(b"second", Some(b"also unacknowledged"), move |stage| {
                    if stage == failure_stage {
                        return Err(io::Error::other("injected WAL failure"));
                    }
                    Ok(())
                })
            })
        };
        db.wait_for_pending_writes(2);
        resume.send(()).unwrap();
        blocker.join().unwrap();
        let expected = Err(Error::io(
            operation,
            io::Error::other("injected WAL failure"),
        ));
        assert_eq!(first.join().unwrap(), expected);
        assert_eq!(second.join().unwrap(), expected);
        assert_eq!(db.get(b"key").unwrap(), Some(b"original".to_vec()));
        assert_eq!(db.get(b"second").unwrap(), None);
        assert_eq!(
            db.put(b"blocked", b"not stored"),
            Err(Error::WalWriteFailed)
        );
        assert_eq!(db.flush(), Err(Error::WalWriteFailed));
        Arc::into_inner(db).unwrap().close().unwrap();

        let reopened = MiniDB::open(directory.path()).unwrap();
        assert_eq!(reopened.get(b"blocker").unwrap(), Some(b"ready".to_vec()));
        assert_eq!(reopened.get(b"blocked").unwrap(), None);
        reopened.put(b"allowed", b"again").unwrap();
    }
}

#[test]
fn automatic_flush_failure_belongs_to_the_exact_crossing_mutation() {
    let directory = tempfile::tempdir().unwrap();
    let fail_once = AtomicBool::new(true);
    let db = Arc::new(
        MiniDB::open_with_hooks(
            directory.path(),
            Options::default(),
            MemTable::entry_storage_bytes(b"key".len(), 100)
                + MemTable::entry_storage_bytes(b"blocker".len(), b"ready".len())
                + 1,
            move |stage| {
                if stage == FlushStage::ConstructingTable
                    && fail_once.swap(false, Ordering::Relaxed)
                {
                    return Err(Error::io(
                        "construct table",
                        io::Error::other("injected flush failure"),
                    ));
                }
                Ok(())
            },
            |_| Ok(()),
        )
        .unwrap(),
    );
    db.put(b"key", &[1; 100]).unwrap();
    let (resume, blocker) = pause_wal_writer(&db);
    let deletion = {
        let db = Arc::clone(&db);
        thread::spawn(move || db.delete(b"key"))
    };
    db.wait_for_pending_writes(1);
    let crossing = {
        let db = Arc::clone(&db);
        thread::spawn(move || db.put(b"crossing", &[2; 130]))
    };
    db.wait_for_pending_writes(2);
    let suffix = {
        let db = Arc::clone(&db);
        thread::spawn(move || db.put(b"suffix", b"written after retry"))
    };
    db.wait_for_pending_writes(3);
    resume.send(()).unwrap();
    blocker.join().unwrap();
    assert_eq!(deletion.join().unwrap(), Ok(()));
    assert_eq!(
        crossing.join().unwrap(),
        Err(Error::AutoFlushFailed {
            cause: Box::new(Error::io(
                "construct table",
                io::Error::other("injected flush failure")
            )),
        })
    );
    assert_eq!(suffix.join().unwrap(), Ok(()));
    assert_eq!(db.get(b"key").unwrap(), None);
    assert_eq!(db.get(b"crossing").unwrap(), Some(vec![2; 130]));
    assert_eq!(
        db.get(b"suffix").unwrap(),
        Some(b"written after retry".to_vec())
    );
    let view = db.shared.read_view();
    assert!(view.memtable.get(b"suffix").is_some());
    assert!(view.memtable.get(b"crossing").is_none());
    assert_eq!(view.tables.len(), 1);
}

#[test]
fn readers_continue_during_manifest_publication_by_the_flush_worker() {
    let directory = tempfile::tempdir().unwrap();
    let (reached, checkpoints) = mpsc::channel();
    let (resume, pause) = mpsc::channel();
    let db = Arc::new(
        MiniDB::open_with_hooks(
            directory.path(),
            Options::default(),
            DEFAULT_FLUSH_THRESHOLD_BYTES,
            move |stage| {
                if matches!(
                    stage,
                    FlushStage::ConstructingTable | FlushStage::AfterManifestRename
                ) {
                    reached
                        .send((stage, thread::current().name().unwrap().to_owned()))
                        .unwrap();
                    pause.recv_timeout(WAIT).unwrap();
                }
                Ok(())
            },
            |_| Ok(()),
        )
        .unwrap(),
    );
    db.put(b"visible", b"committed").unwrap();
    db.delete(b"removed").unwrap();
    let flushing = {
        let db = Arc::clone(&db);
        thread::spawn(move || db.flush().unwrap())
    };
    for expected in [
        FlushStage::ConstructingTable,
        FlushStage::AfterManifestRename,
    ] {
        assert_eq!(
            checkpoints.recv_timeout(WAIT).unwrap(),
            (expected, "minidb-flush".into())
        );
        assert_eq!(db.get(b"visible").unwrap(), Some(b"committed".to_vec()));
        assert_eq!(db.get(b"removed").unwrap(), None);
        assert_eq!(db.get(b"miss").unwrap(), None);
        resume.send(()).unwrap();
    }
    flushing.join().unwrap();
    assert!(db.shared.read_view().memtable.is_empty());
    assert_eq!(db.get(b"visible").unwrap(), Some(b"committed".to_vec()));
    Arc::into_inner(db).unwrap().close().unwrap();
}

#[test]
fn flush_worker_panic_unblocks_the_caller_and_shutdown() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path();
    let db = MiniDB::open_with_hooks(
        path,
        Options::default(),
        0,
        |stage| {
            assert_ne!(stage, FlushStage::ConstructingTable, "injected flush panic");
            Ok(())
        },
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(
        db.put(b"acknowledged", b"durable"),
        Err(Error::AutoFlushFailed {
            cause: Box::new(Error::FlushWorkerPanicked),
        })
    );
    assert_eq!(db.get(b"acknowledged").unwrap(), Some(b"durable".to_vec()));
    assert_eq!(
        db.put(b"later", b"blocked"),
        Err(Error::FlushWorkerPanicked)
    );
    assert_eq!(db.close(), Err(Error::FlushWorkerPanicked));
    let db = MiniDB::open(path).unwrap();
    assert_eq!(db.get(b"acknowledged").unwrap(), Some(b"durable".to_vec()));
    assert_eq!(db.get(b"later").unwrap(), None);
    db.close().unwrap();
}

#[test]
fn readers_and_writers_make_progress_under_sustained_flush_load() {
    const WRITERS: u8 = 4;
    const READERS: u8 = 4;
    const SLOTS: u8 = 12;
    const ROUNDS: u8 = 8;
    let directory = tempfile::tempdir().unwrap();
    let db = MiniDB::open_with_flush_threshold(directory.path(), Options::default(), 4096).unwrap();
    let start = Barrier::new((WRITERS + READERS).into());
    thread::scope(|scope| {
        let (progress, stages): (Vec<_>, Vec<_>) = (0..READERS).map(|_| mpsc::channel()).unzip();
        for shard in 0..WRITERS {
            let db = &db;
            let start = &start;
            let progress = if shard == 0 {
                progress.clone()
            } else {
                Vec::new()
            };
            scope.spawn(move || {
                start.wait();
                for round in 1..=ROUNDS {
                    for slot in 0..SLOTS {
                        let key = [shard, slot, 255];
                        if (round + slot).is_multiple_of(3) {
                            db.delete(&key).unwrap();
                        } else {
                            db.put(&key, &vec![round; 512]).unwrap();
                        }
                    }
                    db.flush().unwrap();
                    for reader in &progress {
                        let _ = reader.send(());
                    }
                }
            });
        }
        drop(progress);
        for (reader, stages) in (0..READERS).zip(stages) {
            let db = &db;
            let start = &start;
            scope.spawn(move || {
                start.wait();
                let mut observed = [[0; SLOTS as usize]; WRITERS as usize];
                for _ in 1..=ROUNDS {
                    stages.recv_timeout(WAIT).unwrap();
                    for sample in 0..96 {
                        let shard = (reader + sample) % WRITERS;
                        let slot = sample % SLOTS;
                        if let Some(value) = db.get(&[shard, slot, 255]).unwrap() {
                            assert_eq!(value.len(), 512);
                            let version = value[0];
                            assert!(version > 0 && version <= ROUNDS);
                            assert!(value.iter().all(|&byte| byte == version));
                            let previous = &mut observed[shard as usize][slot as usize];
                            assert!(version >= *previous);
                            *previous = version;
                        }
                    }
                }
            });
        }
    });
    db.close().unwrap();

    let db = MiniDB::open(directory.path()).unwrap();
    for shard in 0..WRITERS {
        for slot in 0..SLOTS {
            let expected = (!(ROUNDS + slot).is_multiple_of(3)).then(|| vec![ROUNDS; 512]);
            assert_eq!(db.get(&[shard, slot, 255]).unwrap(), expected);
        }
    }
    db.close().unwrap();
}
