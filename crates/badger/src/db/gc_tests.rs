//! Ports of Go's value log GC tests (`value_test.go`), drop tests
//! (`managed_db_test.go`, `db2_test.go`) and banned namespaces
//! (`db_test.go`).

use std::time::Duration;

use super::*;
use crate::compaction::CompactionPriority;
use crate::structs::ValuePointer;
use crate::util::keys::key_with_ts;

fn gc_options(dir: &std::path::Path) -> Options {
    // Go's getTestOptions, with value log GC test sizes.
    Options::new(dir)
        .with_mem_table_size(1 << 15)
        .with_base_table_size(1 << 15)
        .with_base_level_size(4 << 15)
        .with_value_log_file_size(1 << 20)
        .with_value_threshold(1 << 10)
        .with_compression(crate::options::CompressionType::None)
}

/// A deterministic 32 KiB value, partly random as in Go.
fn big_value(i: u64) -> Vec<u8> {
    let mut v = vec![0u8; 32 << 10];
    let mut x = i.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let n = (x % v.len() as u64) as usize;
    for b in &mut v[..n] {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *b = x as u8;
    }
    v
}

fn key(i: u64) -> Vec<u8> {
    format!("key{i}").into_bytes()
}

/// Writes key0..key99 with 32 KiB values, in transactions of up to 20.
fn write_100(db: &DB) {
    let mut txn = db.new_transaction(true);
    for i in 0..100 {
        txn.set(key(i), big_value(i)).unwrap();
        if i % 20 == 0 {
            txn.commit().unwrap();
            txn = db.new_transaction(true);
        }
    }
    txn.commit().unwrap();
}

fn delete(db: &DB, k: Vec<u8>) {
    db.update(|txn| txn.delete(k)).unwrap();
}

fn rewrite_first_file(db: &DB) {
    let fid = db.inner.vlog.sorted_fids()[0];
    crate::vlog::rewrite_for_test(&db.inner, fid).unwrap();
}

fn get(db: &DB, k: &[u8]) -> Result<Vec<u8>> {
    db.view(|txn| txn.get(k)?.value_copy())
}

#[test]
fn value_gc() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(gc_options(dir.path())).unwrap();
    write_100(&db);
    for i in 0..45 {
        delete(&db, key(i));
    }
    rewrite_first_file(&db);
    for i in 45..100 {
        assert_eq!(get(&db, &key(i)).unwrap(), big_value(i));
    }
    db.close().unwrap();
}

#[test]
fn value_gc2() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(gc_options(dir.path())).unwrap();
    write_100(&db);
    for i in 0..5 {
        delete(&db, key(i));
    }
    for i in 5..10 {
        db.update(|txn| txn.set(key(i), format!("value{i}")))
            .unwrap();
    }
    rewrite_first_file(&db);
    for i in 0..5 {
        assert!(matches!(get(&db, &key(i)), Err(Error::KeyNotFound)));
    }
    for i in 5..10 {
        assert_eq!(get(&db, &key(i)).unwrap(), format!("value{i}").into_bytes());
    }
    // Moved entries.
    for i in 10..100 {
        assert_eq!(get(&db, &key(i)).unwrap(), big_value(i));
    }
    // The file is gone, and the moved values point elsewhere.
    let first = 1;
    assert!(!db.inner.vlog.sorted_fids().contains(&first));
    let vp = db
        .view(|txn| {
            let item = txn.get(&key(50))?;
            Ok(ValuePointer::decode(&item.vptr).unwrap())
        })
        .unwrap();
    assert_ne!(vp.fid, first);
    db.close().unwrap();

    // Everything survives a reopen.
    let db = DB::open(gc_options(dir.path())).unwrap();
    for i in 10..100 {
        assert_eq!(get(&db, &key(i)).unwrap(), big_value(i));
    }
    db.close().unwrap();
}

/// An open iterator keeps the rewritten file until it is dropped (Go's
/// TestValueGC3).
#[test]
fn value_gc_open_iterator_defers_delete() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(gc_options(dir.path())).unwrap();
    write_100(&db);
    for i in 0..45 {
        delete(&db, key(i));
    }
    let txn = db.new_transaction(false);
    let mut it = txn.iter(IteratorOptions::default());
    it.rewind();
    assert_eq!(it.item().key(), b"key45");
    let fid = db.inner.vlog.sorted_fids()[0];
    let path = crate::vlog::vlog_file_path(dir.path(), fid);
    rewrite_first_file(&db);
    assert!(path.exists(), "deleted under an open iterator");
    // The iterator still reads the old values.
    let mut n = 0;
    while it.valid() {
        let k = it.item().key().to_vec();
        let i: u64 = std::str::from_utf8(&k[3..]).unwrap().parse().unwrap();
        assert_eq!(it.item().value_copy().unwrap(), big_value(i));
        n += 1;
        it.next();
    }
    assert_eq!(n, 55);
    drop(it);
    drop(txn);
    assert!(!path.exists(), "deleted once the iterator is gone");
    db.close().unwrap();
}

/// Compaction fills the discard stats, and `run_value_log_gc` uses them.
#[test]
fn run_value_log_gc_after_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let opt = gc_options(dir.path());
    let db = DB::open(opt.clone()).unwrap();
    assert!(matches!(db.run_value_log_gc(0.5), Err(Error::NoRewrite)));
    assert!(matches!(
        db.run_value_log_gc(1.0),
        Err(Error::InvalidRequest)
    ));
    write_100(&db);
    for i in 0..100 {
        if i % 10 != 0 {
            delete(&db, key(i));
        }
    }
    db.close().unwrap();
    // Compact L0 down: the dropped values are counted.
    let db = DB::open(opt.clone()).unwrap();
    while db.tables().iter().any(|t| t.level == 0) {
        db.inner
            .lc
            .do_compact(&db.inner, 0, CompactionPriority::new(0, 1.0))
            .unwrap();
    }
    let mut layout = db.tables();
    layout.sort_by_key(|t| t.level);
    let fids = db.inner.vlog.sorted_fids();
    assert!(fids.len() >= 3, "{fids:?}");
    assert!(
        fids.iter().any(|&f| db.inner.vlog.discard_of(f) > 0),
        "no discard stats after compaction: {layout:?}"
    );
    let mut rewritten = 0;
    while db.run_value_log_gc(0.5).is_ok() {
        rewritten += 1;
    }
    assert!(rewritten > 0);
    assert!(db.inner.vlog.sorted_fids().len() < fids.len());
    for i in 0..100 {
        let got = get(&db, &key(i));
        if i % 10 == 0 {
            assert_eq!(got.unwrap(), big_value(i));
        } else {
            assert!(matches!(got, Err(Error::KeyNotFound)));
        }
    }
    db.close().unwrap();

    let db = DB::open(opt).unwrap();
    for i in (0..100).step_by(10) {
        assert_eq!(get(&db, &key(i)).unwrap(), big_value(i));
    }
    db.close().unwrap();
}

#[test]
fn gc_rejected_in_memory_and_read_only() {
    let db = DB::open(Options::new("").with_in_memory(true)).unwrap();
    assert!(matches!(
        db.run_value_log_gc(0.5),
        Err(Error::GcInMemoryMode)
    ));
    db.close().unwrap();
    let dir = tempfile::tempdir().unwrap();
    DB::open(gc_options(dir.path())).unwrap().close().unwrap();
    let db = DB::open(gc_options(dir.path()).with_read_only(true)).unwrap();
    assert!(matches!(
        db.run_value_log_gc(0.5),
        Err(Error::GcInReadOnlyMode)
    ));
    db.close().unwrap();
}

/// The discard stats survive a reopen (Go's TestReloadDiscardStats).
#[test]
fn reload_discard_stats() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(gc_options(dir.path())).unwrap();
    let mut stats = std::collections::HashMap::new();
    stats.insert(1, 1);
    stats.insert(2, 1);
    db.inner.vlog.update_discard_stats(&stats);
    stats.clear();
    stats.insert(1, -1);
    db.inner.vlog.update_discard_stats(&stats);
    db.close().unwrap();
    let db = DB::open(gc_options(dir.path())).unwrap();
    assert_eq!(db.inner.vlog.discard_of(1), 0);
    assert_eq!(db.inner.vlog.discard_of(2), 1);
    db.close().unwrap();
}

fn num_keys(db: &DB) -> usize {
    db.view(|txn| {
        let mut it = txn.iter(IteratorOptions::default());
        let mut n = 0;
        it.rewind();
        while it.valid() {
            n += 1;
            it.next();
        }
        Ok(n)
    })
    .unwrap()
}

fn drop_options(dir: &std::path::Path) -> Options {
    gc_options(dir)
        .with_value_threshold(32)
        .with_value_log_file_size(5 << 20)
}

fn populate(db: &DB, n: u64) {
    let mut txn = db.new_transaction(true);
    for i in 0..n {
        // Go's key(): four digits, so "key000" matches ten keys.
        let k = format!("key{i:04}");
        let v = format!("value-{i:0>40}");
        if let Err(Error::TxnTooBig) = txn.set(k.clone(), v.clone()) {
            txn.commit().unwrap();
            txn = db.new_transaction(true);
            txn.set(k, v).unwrap();
        }
    }
    txn.commit().unwrap();
}

#[test]
fn drop_all() {
    let dir = tempfile::tempdir().unwrap();
    let opt = drop_options(dir.path());
    let db = DB::open(opt.clone()).unwrap();
    populate(&db, 10_000);
    assert_eq!(num_keys(&db), 10_000);
    db.drop_all().unwrap();
    assert_eq!(num_keys(&db), 0);
    // Writes work afterwards, twice over.
    populate(&db, 10_000);
    assert_eq!(num_keys(&db), 10_000);
    db.drop_all().unwrap();
    db.drop_all().unwrap();
    assert_eq!(num_keys(&db), 0);
    populate(&db, 100);
    db.close().unwrap();
    // Nothing comes back on replay.
    let db = DB::open(opt).unwrap();
    assert_eq!(num_keys(&db), 100);
    db.close().unwrap();
}

#[test]
fn drop_all_managed() {
    let dir = tempfile::tempdir().unwrap();
    let opt = drop_options(dir.path());
    let db = DB::open_managed(opt.clone()).unwrap();
    let write = |db: &DB, ts: u64| {
        for chunk in 0..50 {
            let mut txn = db.new_transaction_at(ts, true);
            for i in chunk * 20..(chunk + 1) * 20 {
                txn.set(format!("key{i:05}"), b"v".to_vec()).unwrap();
            }
            txn.commit_at(ts).unwrap();
        }
    };
    write(&db, 10);
    assert_eq!(num_keys(&db), 1000);
    db.drop_all().unwrap();
    assert_eq!(num_keys(&db), 0);
    // Lower timestamps work after a drop.
    write(&db, 5);
    assert_eq!(num_keys(&db), 1000);
    db.close().unwrap();
    let db = DB::open_managed(opt).unwrap();
    assert_eq!(num_keys(&db), 1000);
    db.close().unwrap();
}

#[test]
#[should_panic(expected = "read-only")]
fn drop_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let opt = drop_options(dir.path());
    let db = DB::open(opt.clone()).unwrap();
    populate(&db, 100);
    db.close().unwrap();
    let db = DB::open(opt.with_read_only(true)).unwrap();
    let _ = db.drop_all();
}

/// Writes racing with drops are applied or rejected, never lost silently
/// (Go's TestDropAllRace / TestDropPrepareDrainDoesNotDropWrites).
#[test]
fn drop_all_with_concurrent_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(drop_options(dir.path())).unwrap();
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        let writer = s.spawn(|| {
            let mut ok = 0u64;
            let mut i = 0u64;
            while !stop.load(Ordering::SeqCst) {
                match db.update(|txn| txn.set(format!("w{i:08}"), b"v".to_vec())) {
                    Ok(()) => ok += 1,
                    Err(e) => assert!(matches!(e.root(), Error::BlockedWrites), "{e}"),
                }
                i += 1;
            }
            ok
        });
        for _ in 0..5 {
            std::thread::sleep(Duration::from_millis(20));
            db.drop_all().unwrap();
        }
        stop.store(true, Ordering::SeqCst);
        assert!(writer.join().unwrap() > 0);
    });
    // Writes after the last drop are all there.
    let before = num_keys(&db);
    db.update(|txn| txn.set(b"after".to_vec(), b"v".to_vec()))
        .unwrap();
    assert_eq!(num_keys(&db), before + 1);
    db.close().unwrap();
}

#[test]
fn drop_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let opt = drop_options(dir.path());
    let db = DB::open(opt.clone()).unwrap();
    let n = 10_000;
    populate(&db, n);
    assert_eq!(num_keys(&db), n as usize);
    db.drop_prefix(&[b"key000"]).unwrap();
    assert_eq!(num_keys(&db), n as usize - 10);
    db.drop_prefix(&[b"key00"]).unwrap();
    assert_eq!(num_keys(&db), n as usize - 100);
    let mut expected = n as usize;
    for i in 0..10 {
        let p = format!("key{i}");
        db.drop_prefix(&[p.as_bytes()]).unwrap();
        expected -= 1000;
        assert_eq!(num_keys(&db), expected);
    }
    db.drop_prefix(&[b"key1"]).unwrap();
    assert_eq!(num_keys(&db), 0);
    db.drop_prefix(&[b"key"]).unwrap();
    assert_eq!(num_keys(&db), 0);

    populate(&db, n);
    assert_eq!(num_keys(&db), n as usize);
    db.drop_prefix(&[b"key"]).unwrap();
    assert_eq!(num_keys(&db), 0);
    db.close().unwrap();

    let db = DB::open(opt).unwrap();
    assert_eq!(num_keys(&db), 0);
    db.close().unwrap();
}

/// Dropping a prefix keeps the other keys, wherever they are in the tree.
#[test]
fn drop_prefix_keeps_others_across_levels() {
    let dir = tempfile::tempdir().unwrap();
    let opt = drop_options(dir.path()).with_num_compactors(2);
    let db = DB::open(opt.clone()).unwrap();
    for round in 0..3 {
        let mut txn = db.new_transaction(true);
        for i in 0..2000 {
            let p = if i % 2 == 0 { "a" } else { "b" };
            let k = format!("{p}{i:05}");
            let v = format!("{round}-{i:0>60}");
            if let Err(Error::TxnTooBig) = txn.set(k.clone(), v.clone()) {
                txn.commit().unwrap();
                txn = db.new_transaction(true);
                txn.set(k, v).unwrap();
            }
        }
        txn.commit().unwrap();
        if round == 1 {
            db.flatten(1).unwrap();
        }
    }
    db.drop_prefix(&[b"a"]).unwrap();
    assert_eq!(num_keys(&db), 1000);
    db.view(|txn| {
        let item = txn.get(b"b00001")?;
        assert_eq!(item.value_copy()?, format!("2-{:0>60}", 1).into_bytes());
        assert!(matches!(txn.get(b"a00000"), Err(Error::KeyNotFound)));
        Ok(())
    })
    .unwrap();
    db.close().unwrap();
    let db = DB::open(opt).unwrap();
    assert_eq!(num_keys(&db), 1000);
    db.close().unwrap();
}

#[test]
fn drop_prefix_with_no_data() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(drop_options(dir.path())).unwrap();
    populate(&db, 100);
    db.drop_prefix(&[b"nothing"]).unwrap();
    assert_eq!(num_keys(&db), 100);
    db.drop_prefix(&[]).unwrap();
    db.close().unwrap();
}

#[test]
fn drop_all_drop_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(drop_options(dir.path())).unwrap();
    populate(&db, 1000);
    std::thread::scope(|s| {
        s.spawn(|| db.drop_all());
        s.spawn(|| db.drop_prefix(&[b"key"]));
    });
    // Either order leaves nothing (one of them may have been rejected).
    let n = num_keys(&db);
    assert!(n == 0 || n == 1000, "{n}");
    db.drop_all().unwrap();
    assert_eq!(num_keys(&db), 0);
    db.close().unwrap();
}

/// Go's TestBannedPrefixes.
#[test]
fn banned_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let opt = drop_options(dir.path()).with_namespace_offset(Some(0));
    let db = DB::open(opt.clone()).unwrap();
    let ns_key = |ns: u64, suffix: &str| {
        let mut k = ns.to_be_bytes().to_vec();
        k.extend_from_slice(suffix.as_bytes());
        k
    };
    for ns in 0..5u64 {
        db.update(|txn| txn.set(ns_key(ns, "-key"), b"v".to_vec()))
            .unwrap();
    }
    db.ban_namespace(1).unwrap();
    db.ban_namespace(3).unwrap();
    assert_eq!(db.banned_namespaces(), vec![1, 3]);
    let check = |db: &DB| {
        for ns in 0..5u64 {
            let got = db.view(|txn| txn.get(&ns_key(ns, "-key")).map(|_| ()));
            let set = db.update(|txn| txn.set(ns_key(ns, "-other"), b"v".to_vec()));
            if ns == 1 || ns == 3 {
                assert!(matches!(got, Err(Error::BannedKey)), "{ns}: {got:?}");
                assert!(matches!(set, Err(Error::BannedKey)), "{ns}: {set:?}");
            } else {
                got.unwrap();
                set.unwrap();
            }
        }
    };
    check(&db);
    db.close().unwrap();
    // The bans are stored.
    let db = DB::open(opt).unwrap();
    assert_eq!(db.banned_namespaces(), vec![1, 3]);
    check(&db);
    db.close().unwrap();

    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(drop_options(dir.path())).unwrap();
    assert!(matches!(db.ban_namespace(1), Err(Error::NamespaceMode)));
    db.close().unwrap();
}

/// Go's TestCompactL0OnClose: closing compacts (the oldest overlapping run
/// of) L0 into the levels below.
#[test]
fn compact_l0_on_close() {
    let dir = tempfile::tempdir().unwrap();
    let opt = drop_options(dir.path())
        .with_compact_l0_on_close(true)
        .with_num_compactors(0);
    let db = DB::open(opt.clone()).unwrap();
    populate(&db, 2000);
    db.close().unwrap();
    let db = DB::open(opt.with_read_only(true)).unwrap();
    let tables = db.tables();
    assert!(tables.iter().any(|t| t.level > 0), "{tables:?}");
    assert_eq!(num_keys(&db), 2000);
    db.close().unwrap();
}

/// Flatten leaves one level.
#[test]
fn flatten() {
    let dir = tempfile::tempdir().unwrap();
    let opt = drop_options(dir.path());
    let db = DB::open(opt.clone()).unwrap();
    for round in 0..4 {
        populate(&db, 2000);
        if round % 2 == 0 {
            db.flatten(2).unwrap();
        }
    }
    // Push the latest memtables into L0 first.
    db.close().unwrap();
    let db = DB::open(opt).unwrap();
    db.flatten(2).unwrap();
    let levels: std::collections::BTreeSet<usize> = db.tables().iter().map(|t| t.level).collect();
    assert_eq!(levels.len(), 1, "{levels:?}");
    assert_eq!(num_keys(&db), 2000);
    db.close().unwrap();
}

/// Entry keys written by GC keep their versions.
#[test]
fn gc_keeps_versions() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(gc_options(dir.path())).unwrap();
    write_100(&db);
    let before = db.view(|txn| Ok(txn.get(&key(60))?.version())).unwrap();
    for i in 0..45 {
        delete(&db, key(i));
    }
    rewrite_first_file(&db);
    let after = db.view(|txn| Ok(txn.get(&key(60))?.version())).unwrap();
    assert_eq!(before, after);
    // The value is in the LSM tree twice at that version; reads see one.
    let txn = db.new_transaction(false);
    let item = db
        .inner
        .get(&key_with_ts(&key(60), before))
        .unwrap()
        .unwrap();
    assert_eq!(item.version, before);
    drop(txn);
    db.close().unwrap();
}

/// GC writes back an old version shadowed by a delete; once compaction
/// drops the delete (and the original old version) in the last level, the
/// written-back copy must not resurface. Found by `tests/workload.rs`.
#[test]
fn gc_write_back_does_not_resurrect_deleted_key() {
    use crate::compaction::CompactDef;
    let dir = tempfile::tempdir().unwrap();
    let opt = gc_options(dir.path()).with_num_compactors(0);
    let db = DB::open_managed(opt.clone()).unwrap();
    let commit = |ts: u64, f: &dyn Fn(&mut Txn<'_>)| {
        let mut txn = db.new_transaction_at(ts, true);
        f(&mut txn);
        txn.commit_at(ts).unwrap();
    };
    commit(1, &|t| t.set(b"k".to_vec(), big_value(1)).unwrap());
    commit(2, &|t| t.delete(b"k".to_vec()).unwrap());
    // Fill the first value log file so it is not the one being written.
    for i in 0..40u64 {
        commit(3 + i, &|t| t.set(key(i), big_value(i)).unwrap());
    }
    db.close().unwrap();

    let db = DB::open_managed(opt).unwrap();
    let lc = &db.inner.lc;
    // Discard ts 0: compaction keeps both versions of k.
    while db.tables().iter().any(|t| t.level == 0) {
        lc.do_compact(&db.inner, 0, CompactionPriority::new(0, 1.0))
            .unwrap();
    }
    let fid = db.inner.vlog.sorted_fids()[0];
    crate::vlog::rewrite_for_test(&db.inner, fid).unwrap();

    // Now the delete and the old version can go from the last level.
    db.set_discard_ts(100);
    let last = lc.levels.len() - 1;
    let last_tables = lc.levels[last].read().tables.clone();
    for t in last_tables {
        let mut cd = CompactDef {
            compactor_id: -1,
            t: lc.level_targets(&db.inner.opt),
            this_level: last,
            next_level: last,
            top: vec![t],
            ..Default::default()
        };
        lc.run_compact_def(&db.inner, -1, last, &mut cd).unwrap();
    }
    let got = db.view(|txn| txn.get(b"k").map(|_| ()));
    assert!(matches!(got, Err(Error::KeyNotFound)), "{got:?}");
    db.close().unwrap();
}

/// GC moves a value and deletes its file while a transaction holds an item
/// that points into it (no iterator is open to defer the delete). In Go the
/// item then silently reads as empty. Found by the bank test.
#[test]
fn item_read_after_gc_moved_its_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(gc_options(dir.path())).unwrap();
    write_100(&db);
    let first = db.inner.vlog.sorted_fids()[0];
    let txn = db.new_transaction(false);
    let item = txn.get(&key(0)).unwrap();
    assert_eq!(ValuePointer::decode(&item.vptr).unwrap().fid, first);
    // An item from an iterator that is closed before the value is read.
    let from_iter = {
        let mut it = txn.iter(IteratorOptions {
            prefetch_values: false,
            ..Default::default()
        });
        it.seek(&key(1));
        it.item().clone()
    };
    // The snapshot's version is moved, though a newer one exists.
    db.update(|txn| txn.set(key(0), "new")).unwrap();

    rewrite_first_file(&db);
    assert!(!db.inner.vlog.sorted_fids().contains(&first));
    assert_eq!(item.value_copy().unwrap(), big_value(0));
    assert_eq!(from_iter.value_copy().unwrap(), big_value(1));
    // And again, after the copy moved too.
    while db.inner.vlog.sorted_fids().len() > 1 && db.inner.vlog.sorted_fids()[0] < 8 {
        rewrite_first_file(&db);
    }
    assert_eq!(item.value_copy().unwrap(), big_value(0));
    drop(from_iter);
    drop(item);
    drop(txn);
    assert_eq!(get(&db, &key(0)).unwrap(), b"new");
    db.close().unwrap();
}

/// An internal key ends in its inverted version, which starts with 0xff
/// bytes: `a` must not be taken for a key with the prefix `a\xff` (as in
/// Go). Found by `tests/model.rs`.
#[test]
fn version_bytes_are_not_part_of_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let opt = drop_options(dir.path()).with_namespace_offset(Some(0));
    let db = DB::open(opt).unwrap();
    let sub = db
        .subscribe(&[crate::pb::Match {
            prefix: b"a\xff".to_vec(),
            ignore_bytes: String::new(),
        }])
        .unwrap();
    let set = |k: &[u8]| db.update(|txn| txn.set(k, k)).unwrap();

    // From the memtable, from L0 and from a lower level.
    for flattened in [false, true] {
        set(b"a");
        set(b"a\xff\xff");
        if flattened {
            db.drop_prefix(&[b"a\xff\xff"]).unwrap(); // flushes
            set(b"a\xff\xff");
            db.flatten(1).unwrap();
        }
        db.drop_prefix(&[b"a\xff"]).unwrap();
        assert_eq!(get(&db, b"a").unwrap(), b"a");
        assert_eq!(num_keys(&db), 1);
    }

    // Too short to have a namespace, so none can be banned.
    db.ban_namespace(u64::from_be_bytes(*b"a\xff\xff\xff\xff\xff\xff\xff"))
        .unwrap();
    assert_eq!(num_keys(&db), 1, "the iterator hid a key get finds");

    db.close().unwrap();
    while let Some(list) = sub.recv() {
        for kv in list.kv {
            assert_eq!(kv.key, b"a\xff\xff", "published to the wrong prefix");
        }
    }
}

/// One flipped bit in a value log file costs one value, not (as in Go) every
/// value after it once GC deletes the file.
#[test]
fn gc_keeps_a_file_with_a_corrupt_entry() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(gc_options(dir.path())).unwrap();
    write_100(&db);
    let first = db.inner.vlog.sorted_fids()[0];
    db.close().unwrap();
    let path = crate::vlog::vlog_file_path(dir.path(), first);
    let good = fs::read(&path).unwrap();
    let mut bytes = good.clone();
    bytes[5 * (32 << 10)] ^= 1;
    fs::write(&path, bytes).unwrap();

    let readable = |db: &DB| {
        (0..100)
            .filter(|&i| get(db, &key(i)).is_ok_and(|v| v == big_value(i)))
            .count()
    };
    let db = DB::open(gc_options(dir.path())).unwrap();
    let err = crate::vlog::rewrite_for_test(&db.inner, first).unwrap_err();
    assert!(err.to_string().contains("corrupt entry"), "{err}");
    assert_eq!(readable(&db), 99);
    db.close().unwrap();

    // Zeros after the last entry are fine.
    let mut bytes = good;
    bytes.resize(bytes.len() + 5000, 0);
    fs::write(&path, bytes).unwrap();
    let db = DB::open(gc_options(dir.path())).unwrap();
    crate::vlog::rewrite_for_test(&db.inner, first).unwrap();
    assert!(!db.inner.vlog.sorted_fids().contains(&first));
    assert_eq!(readable(&db), 100);
    db.close().unwrap();
}

/// Records most of file `fid` as garbage, so that GC picks it. A higher
/// `rank` is picked first.
fn mark_garbage(db: &DB, fid: u32, rank: i64) {
    let stats = [(fid, (1 << 30) + rank)].into_iter().collect();
    db.inner.vlog.update_discard_stats(&stats);
}

/// GC reports a corrupt file once, keeps it, and still collects the others.
#[test]
fn gc_passes_over_corrupt_files() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(gc_options(dir.path())).unwrap();
    write_100(&db);
    let fids = db.inner.vlog.sorted_fids();
    let (flipped, short, good) = (fids[0], fids[1], fids[2]);
    db.close().unwrap();
    let path = crate::vlog::vlog_file_path(dir.path(), flipped);
    let mut bytes = fs::read(&path).unwrap();
    bytes[5 * (32 << 10)] ^= 1;
    fs::write(&path, bytes).unwrap();
    // Shorter than the file header.
    let path = crate::vlog::vlog_file_path(dir.path(), short);
    let bytes = fs::read(&path).unwrap();
    fs::write(&path, &bytes[..5]).unwrap();

    let db = DB::open(gc_options(dir.path())).unwrap();
    mark_garbage(&db, flipped, 3);
    mark_garbage(&db, short, 2);
    mark_garbage(&db, good, 1);
    for _ in [flipped, short] {
        let err = db.run_value_log_gc(0.5).unwrap_err();
        assert!(err.to_string().contains("corrupt entry"), "{err}");
    }
    db.run_value_log_gc(0.5).unwrap();
    let err = db.run_value_log_gc(0.5).unwrap_err();
    assert!(matches!(err.root(), Error::NoRewrite), "{err}");
    let left = db.inner.vlog.sorted_fids();
    assert!(left.contains(&flipped) && left.contains(&short), "{left:?}");
    assert!(!left.contains(&good), "{left:?}");

    // File ids start again after drop_all: the new files are not corrupt.
    db.drop_all().unwrap();
    write_100(&db);
    assert!(db.inner.vlog.sorted_fids()[..2] == [flipped, short]);
    mark_garbage(&db, flipped, 0);
    db.run_value_log_gc(0.5).unwrap();
    assert!(!db.inner.vlog.sorted_fids().contains(&flipped));
    db.close().unwrap();
}

/// With a higher value threshold than when the value was written, GC moves it
/// into the LSM tree instead of another value log file.
#[test]
fn item_read_after_gc_moved_its_value_inline() {
    let dir = tempfile::tempdir().unwrap();
    let value = vec![7u8; 2000];
    let db = DB::open(gc_options(dir.path())).unwrap();
    db.update(|txn| txn.set(key(0), value.clone())).unwrap();
    db.close().unwrap();

    // Opening starts a new value log file.
    let db = DB::open(gc_options(dir.path()).with_value_threshold(4096)).unwrap();
    let txn = db.new_transaction(false);
    let item = txn.get(&key(0)).unwrap();
    let first = ValuePointer::decode(&item.vptr).unwrap().fid;
    crate::vlog::rewrite_for_test(&db.inner, first).unwrap();
    assert!(!db.inner.vlog.sorted_fids().contains(&first));
    assert_eq!(item.value_copy().unwrap(), value);
    drop(item);
    drop(txn);
    db.close().unwrap();
}

/// Dropping a prefix discards the tables below that hold nothing else
/// without reading them. A table with only `a` is not one for `a\xff`.
#[test]
fn drop_prefix_keeps_a_bottom_table_of_a_shorter_key() {
    let dir = tempfile::tempdir().unwrap();
    let opt = drop_options(dir.path()).with_num_compactors(0);
    let db = DB::open(opt.clone().with_compact_l0_on_close(true)).unwrap();
    db.update(|txn| txn.set(b"a", b"bottom")).unwrap();
    db.close().unwrap();
    // An L0 table around it.
    let opt = opt.with_compact_l0_on_close(false);
    let db = DB::open(opt.clone()).unwrap();
    db.update(|txn| {
        txn.set(b"A", b"top")?;
        txn.set(b"a\xff\xff", b"top")
    })
    .unwrap();
    db.close().unwrap();

    let db = DB::open(opt).unwrap();
    let mut levels: Vec<usize> = db.tables().iter().map(|t| t.level).collect();
    levels.sort_unstable();
    assert!(
        levels.len() == 2 && levels[0] == 0 && levels[1] > 0,
        "{levels:?}"
    );
    db.drop_prefix(&[b"a\xff"]).unwrap();
    assert_eq!(get(&db, b"a").unwrap(), b"bottom");
    assert_eq!(get(&db, b"A").unwrap(), b"top");
    assert_eq!(num_keys(&db), 2);
    db.close().unwrap();
}

/// Opening the DB cuts off what a crash left at the end of the newest value
/// log file, but not the entries after a damaged one.
#[test]
fn open_keeps_values_after_a_corrupt_entry() {
    const N: u64 = 12;
    // Sizes around the steps of `RangeCrc`; one is bigger than all others.
    let value = |i: u64| big_value(i)[..[1500, 5000, 32 << 10][i as usize % 3]].to_vec();
    // What it does to the file, given the offsets of the entries (and the
    // end), and the values it damages.
    type Damage = fn(&mut Vec<u8>, &[usize]);
    let damages: [(&str, &[u64], Damage); 9] = [
        ("value", &[2], |b, at| b[at[2] + 1000] ^= 1),
        ("key length", &[2], |b, at| b[at[2] + 2] ^= 0x41),
        // Longer than the file.
        ("value length", &[2], |b, at| {
            b[at[2] + 3..at[2] + 6].fill(0xff)
        }),
        ("overflowing length", &[2], |b, at| {
            b[at[2] + 2..at[2] + 40].fill(0xff)
        }),
        ("checksum", &[2], |b, at| b[at[3] - 1] ^= 1),
        ("hole", &[2], |b, at| b[at[2]..at[3]].fill(0)),
        ("neighbours", &[2, 3], |b, at| {
            b[at[2] + 1000] ^= 1;
            b[at[3] + 1000] ^= 1;
        }),
        ("two places", &[2, 7], |b, at| {
            b[at[2] + 1000] ^= 1;
            b[at[7] + 1000] ^= 1;
        }),
        ("unfinished", &[], |b, at| {
            // Part of an entry, then the preallocated rest of the file.
            let part = b[at[2]..at[3] - 100].to_vec();
            b.extend(part);
            b.resize(b.len() + 100_000, 0);
        }),
    ];
    for encrypted in [false, true] {
        for (what, lost, damage) in damages {
            let what = format!("{what}, encrypted {encrypted}");
            let dir = tempfile::tempdir().unwrap();
            let mut opt = gc_options(dir.path());
            if encrypted {
                opt = opt
                    .with_encryption_key(vec![7; 16])
                    .with_index_cache_size(1 << 20);
            }
            let db = DB::open(opt.clone()).unwrap();
            for i in 0..N {
                db.update(|txn| txn.set(key(i), value(i))).unwrap();
            }
            let pointers: Vec<_> = (0..N)
                .map(|i| {
                    let txn = db.new_transaction(false);
                    ValuePointer::decode(&txn.get(&key(i)).unwrap().vptr).unwrap()
                })
                .collect();
            let fid = pointers[0].fid;
            assert!(pointers.iter().all(|vp| vp.fid == fid));
            let at: Vec<_> = pointers.iter().map(|vp| vp.offset as usize).collect();
            let path = crate::vlog::vlog_file_path(dir.path(), fid);
            db.close().unwrap();
            let good = fs::read(&path).unwrap();
            let mut bytes = good.clone();
            damage(&mut bytes, &at);
            fs::write(&path, &bytes).unwrap();

            // Reads from a file found to be damaged are verified in any case.
            for verify in [false, true] {
                let db = DB::open(opt.clone().with_verify_value_checksum(verify)).unwrap();
                for i in 0..N {
                    let got = get(&db, &key(i));
                    if lost.contains(&i) {
                        assert!(got.is_err(), "{what}: {i}");
                    } else {
                        assert!(got.unwrap() == value(i), "{what}: {i}");
                    }
                }
                db.close().unwrap();
                assert_eq!(fs::read(&path).unwrap().len(), good.len(), "{what}");
            }
            let db = DB::open(opt).unwrap();
            let gc = crate::vlog::rewrite_for_test(&db.inner, fid);
            assert_eq!(gc.is_err(), !lost.is_empty(), "{what}: {gc:?}");
            db.close().unwrap();
        }
    }
}

/// GC also writes the newest version of a key again, from any file. If that is
/// damaged, GC must not give it a new, valid checksum.
#[test]
fn gc_does_not_copy_damaged_values() {
    for (hole, same_file) in [(false, false), (true, false), (false, true), (true, true)] {
        let what = format!("hole {hole}, same file {same_file}");
        let dir = tempfile::tempdir().unwrap();
        let opt = gc_options(dir.path()).with_num_versions_to_keep(5);
        let mut db = DB::open(opt.clone()).unwrap();
        let pointer = |db: &DB| {
            let txn = db.new_transaction(false);
            ValuePointer::decode(&txn.get(b"k").unwrap().vptr).unwrap()
        };
        db.update(|txn| txn.set(b"k", vec![1; 5000])).unwrap();
        let old = pointer(&db);
        // Makes GC write back what it has so far before it gets to the damage.
        db.update(|txn| txn.set(b"m", vec![3; 5000])).unwrap();
        if !same_file {
            db.close().unwrap();
            db = DB::open(opt.clone()).unwrap();
        }
        db.update(|txn| txn.set(b"k", vec![2; 5000])).unwrap();
        let new = pointer(&db);
        assert_eq!(old.fid == new.fid, same_file);
        db.close().unwrap();
        // Another file, so that the damaged one is not the newest.
        DB::open(opt.clone()).unwrap().close().unwrap();

        let path = crate::vlog::vlog_file_path(dir.path(), new.fid);
        let mut bytes = fs::read(&path).unwrap();
        let at = new.offset as usize;
        if hole {
            bytes[at..at + new.len as usize].fill(0);
        } else {
            bytes[at + 1000] ^= 1;
        }
        fs::write(&path, bytes).unwrap();

        let db = DB::open(opt.clone()).unwrap();
        // By default only lengths are checked.
        assert_eq!(get(&db, b"k").is_err(), hole, "{what}");
        let err = crate::vlog::rewrite_for_test(&db.inner, old.fid).unwrap_err();
        assert!(
            matches!(
                err.root(),
                Error::ChecksumMismatch { .. } | Error::Corruption(_)
            ),
            "{what}: {err}"
        );
        db.close().unwrap();
        let db = DB::open(opt.with_verify_value_checksum(true)).unwrap();
        assert_eq!(pointer(&db).offset, new.offset, "{what}");
        assert!(get(&db, b"k").is_err(), "{what}");
        db.close().unwrap();
    }
}
