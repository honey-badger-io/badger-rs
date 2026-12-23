//! A small model test: random sequences of operations against a `BTreeMap`.
//!
//! `workload.rs` finds bugs with long concurrent runs; this finds them with
//! short sequential ones, which `proptest` shrinks to a minimal sequence.
//! The few keys are awkward on purpose (prefixes of each other, 0x00 and
//! 0xff bytes), and flushes, compactions, GC and reopens are operations of
//! their own, so a failure says exactly what it takes.
//!
//! `PROPTEST_CASES=<n>` changes the number of sequences (default 64).
//! Failures are saved in `model.regressions` and tried first next time.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::path::Path;

use badger::options::CompressionType;
use badger::{DB, Error, IteratorOptions, Options, Txn};
use proptest::prelude::*;
use proptest::test_runner::FileFailurePersistence;

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

const KEYS: [&[u8]; 12] = [
    b"a",
    b"a\0",
    b"a\0\0",
    b"ab",
    b"abc",
    b"a\xff",
    b"a\xff\xff",
    b"b",
    b"ba",
    b"c",
    b"\0",
    b"\xff\xff\xff\xff\xff\xff\xff\xff\xff",
];

/// Index into [`KEYS`].
type Key = usize;

#[derive(Debug, Clone)]
enum Write {
    /// Sets the key to this many bytes; from 512 on they go to the value log.
    Set(Key, usize),
    Delete(Key),
}

#[derive(Debug, Clone)]
enum Op {
    /// Writes in one transaction, which must see them; `false` discards it.
    Txn(Vec<Write>, bool),
    Get(Key),
    /// Iterates from a key on (or from the start), forward or in reverse.
    Scan {
        from: Option<Key>,
        reverse: bool,
    },
    /// Iterates over the keys that start with this key.
    ScanPrefix(Key),
    DropPrefix(Key),
    /// Moves everything to one level.
    Flatten,
    /// Rewrites value log files until none has much garbage.
    Gc,
    /// Closing flushes the memtable to L0.
    Reopen,
    /// Reopens from a copy of the files taken while the DB was open, as
    /// after a crash: the memtable comes back from its WAL.
    CrashAndReopen,
}

fn write() -> impl Strategy<Value = Write> {
    let key = 0..KEYS.len();
    let len = prop_oneof![3 => 0..20usize, 2 => 512..2000usize];
    prop_oneof![
        3 => (key.clone(), len).prop_map(|(k, len)| Write::Set(k, len)),
        1 => key.prop_map(Write::Delete),
    ]
}

fn op() -> impl Strategy<Value = Op> {
    let key = 0..KEYS.len();
    prop_oneof![
        10 => (prop::collection::vec(write(), 1..6), prop::bool::weighted(0.9))
            .prop_map(|(writes, commit)| Op::Txn(writes, commit)),
        3 => key.clone().prop_map(Op::Get),
        3 => (prop::option::of(key.clone()), any::<bool>())
            .prop_map(|(from, reverse)| Op::Scan { from, reverse }),
        2 => key.clone().prop_map(Op::ScanPrefix),
        1 => key.prop_map(Op::DropPrefix),
        2 => Just(Op::Flatten),
        2 => Just(Op::Gc),
        2 => Just(Op::Reopen),
        1 => Just(Op::CrashAndReopen),
    ]
}

fn options(dir: &Path, compression: CompressionType) -> Options {
    Options::new(dir)
        .with_compression(compression)
        .with_value_threshold(512)
        .with_mem_table_size(128 << 10)
        .with_value_log_file_size(1 << 20)
        // One file per few writes, so GC has finished files to work on.
        .with_value_log_max_entries(4)
        .with_base_table_size(16 << 10)
        .with_base_level_size(64 << 10)
        .with_num_compactors(2)
}

/// The `n`th value written: recognizable, and different from every other.
fn value(n: usize, len: usize) -> Vec<u8> {
    format!("{n}|")
        .into_bytes()
        .into_iter()
        .cycle()
        .take(len)
        .collect()
}

fn scan(txn: &Txn<'_>, opt: IteratorOptions, from: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut it = txn.iter(opt);
    let mut out = Vec::new();
    it.seek(from);
    while it.valid() {
        let item = it.item();
        out.push((item.key().to_vec(), item.value_copy().unwrap()));
        it.next();
    }
    out
}

/// The whole of `model` must be visible in `txn`.
fn check_all(txn: &Txn<'_>, model: &Model) -> Result<(), TestCaseError> {
    let got: Model = scan(txn, IteratorOptions::default(), &[])
        .into_iter()
        .collect();
    prop_assert_eq!(&got, model, "full scan");
    for k in KEYS {
        match txn.get(k) {
            Ok(item) => prop_assert_eq!(Some(&item.value_copy().unwrap()), model.get(k)),
            Err(Error::KeyNotFound) => prop_assert_eq!(None, model.get(k), "{:?}", k),
            Err(e) => return Err(TestCaseError::fail(format!("get {k:?}: {e}"))),
        }
    }
    Ok(())
}

fn run(ops: &[Op], compression: CompressionType) -> Result<(), TestCaseError> {
    let tmp = tempfile::tempdir().unwrap();
    let mut dir = tmp.path().join("db-0");
    let mut db = DB::open(options(&dir, compression)).unwrap();
    let mut model = Model::new();
    let mut writes = 0;

    for (i, op) in ops.iter().enumerate() {
        match op {
            Op::Txn(ws, commit) => {
                let mut txn = db.new_transaction(true);
                let mut after = model.clone();
                for w in ws {
                    match *w {
                        Write::Set(k, len) => {
                            writes += 1;
                            let v = value(writes, len);
                            txn.set(KEYS[k], v.clone()).unwrap();
                            after.insert(KEYS[k].to_vec(), v);
                        }
                        Write::Delete(k) => {
                            txn.delete(KEYS[k]).unwrap();
                            after.remove(KEYS[k]);
                        }
                    }
                }
                check_all(&txn, &after)?;
                if *commit {
                    txn.commit().unwrap();
                    model = after;
                }
            }
            Op::Get(k) => {
                let got = db.view(|txn| match txn.get(KEYS[*k]) {
                    Ok(item) => item.value_copy().map(Some),
                    Err(Error::KeyNotFound) => Ok(None),
                    Err(e) => Err(e),
                });
                let got = got.unwrap();
                prop_assert_eq!(got.as_ref(), model.get(KEYS[*k]));
            }
            Op::Scan { from, reverse } => {
                let from = from.map_or(&[][..], |k| KEYS[k]);
                let opt = IteratorOptions {
                    reverse: *reverse,
                    ..Default::default()
                };
                let got = db.view(|txn| Ok(scan(txn, opt, from))).unwrap();
                let pairs = |(k, v): (&Vec<u8>, &Vec<u8>)| (k.clone(), v.clone());
                let want: Vec<_> = match (from.is_empty(), *reverse) {
                    (true, false) => model.iter().map(pairs).collect(),
                    (true, true) => model.iter().rev().map(pairs).collect(),
                    (false, false) => model.range(from.to_vec()..).map(pairs).collect(),
                    (false, true) => model
                        .range((Bound::Unbounded, Bound::Included(from.to_vec())))
                        .rev()
                        .map(pairs)
                        .collect(),
                };
                prop_assert_eq!(got, want);
            }
            Op::ScanPrefix(k) => {
                let opt = IteratorOptions {
                    prefix: KEYS[*k].to_vec(),
                    ..Default::default()
                };
                let got = db.view(|txn| Ok(scan(txn, opt, &[]))).unwrap();
                let want: Vec<_> = model
                    .iter()
                    .filter(|(key, _)| key.starts_with(KEYS[*k]))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                prop_assert_eq!(got, want);
            }
            Op::DropPrefix(k) => {
                db.drop_prefix(&[KEYS[*k]]).unwrap();
                model.retain(|key, _| !key.starts_with(KEYS[*k]));
            }
            Op::Flatten => db.flatten(1).unwrap(),
            Op::Gc => loop {
                match db.run_value_log_gc(0.1) {
                    Ok(()) => {}
                    Err(Error::NoRewrite) => break,
                    Err(e) => return Err(TestCaseError::fail(format!("GC: {e}"))),
                }
            },
            Op::Reopen => {
                db.close().unwrap();
                db = DB::open(options(&dir, compression)).unwrap();
            }
            Op::CrashAndReopen => {
                // Let the flush of a recovered memtable (a drop waits for it,
                // even one that matches nothing) and compactions finish, or
                // the copy would mix two states of the files.
                db.drop_prefix(&[b"no such key"]).unwrap();
                db.flatten(1).unwrap();
                let copy = tmp.path().join(format!("db-{}", i + 1));
                std::fs::create_dir(&copy).unwrap();
                for f in std::fs::read_dir(&dir).unwrap() {
                    let f = f.unwrap();
                    if f.file_name() != "LOCK" {
                        std::fs::copy(f.path(), copy.join(f.file_name())).unwrap();
                    }
                }
                db.close().unwrap();
                db = DB::open(options(&copy, compression)).unwrap();
                dir = copy;
            }
        }
        db.view(|txn| Ok(check_all(txn, &model))).unwrap()?;
    }
    db.close().unwrap();
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: std::env::var("PROPTEST_CASES")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(64),
        max_shrink_iters: 2000,
        failure_persistence: Some(Box::new(FileFailurePersistence::WithSource("regressions"))),
        ..Default::default()
    })]

    #[test]
    fn matches_a_btreemap(
        ops in prop::collection::vec(op(), 1..40),
        compression in prop::sample::select(vec![
            CompressionType::None,
            CompressionType::Snappy,
            CompressionType::Zstd,
        ]),
    ) {
        run(&ops, compression)?;
    }
}
