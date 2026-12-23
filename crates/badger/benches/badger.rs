//! Benchmarks with a twin for Go Badger: `compat/go-fixtures/bench_test.go`
//! runs the same workloads, with the same data and options, under the same
//! names. Change both together. See `README.md` here.

use std::hint::black_box;
use std::path::Path;
use std::time::Duration;

use badger::options::CompressionType;
use badger::table::{Table, TableBuilder, TableOptions};
use badger::util::{KvIterator, ValueStruct, key_with_ts};
use badger::{DB, IteratorOptions, Options};
use criterion::{Criterion, Throughput, criterion_group, criterion_main};

/// Keys in the DB that is read from.
const DB_KEYS: u64 = 100_000;
/// Entries per batch written, scan and table.
const BATCH: u64 = 10_000;
/// Values from this size on go to the value log.
const VALUE_THRESHOLD: u64 = 1024;
/// A value that stays in the LSM tree, and one that does not.
const SIZES: [(&str, usize); 2] = [("inline", 128), ("vlog", 4096)];

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn key(i: u64) -> Vec<u8> {
    format!("key-{i:08}").into_bytes()
}

/// Random letters, which compress a little.
fn value(i: u64, len: usize) -> Vec<u8> {
    let mut r = Rng(i + 1);
    (0..len).map(|_| b'a' + (r.next() % 26) as u8).collect()
}

fn open(dir: &Path) -> DB {
    DB::open(Options::new(dir).with_value_threshold(VALUE_THRESHOLD)).unwrap()
}

fn fill(db: &DB, n: u64, len: usize) {
    let mut wb = db.new_write_batch();
    for i in 0..n {
        wb.set(key(i), value(i, len)).unwrap();
    }
    wb.flush().unwrap();
}

fn writes(c: &mut Criterion) {
    let mut g = c.benchmark_group("Write");
    for (name, len) in SIZES {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        let values: Vec<_> = (0..BATCH).map(|i| value(i, len)).collect();
        g.throughput(Throughput::Elements(1));
        let mut i = 0;
        g.bench_function(format!("txn/{name}"), |b| {
            b.iter(|| {
                i = (i + 1) % BATCH;
                db.update(|txn| txn.set(key(i), &values[i as usize][..]))
                    .unwrap();
            })
        });
        g.throughput(Throughput::Elements(BATCH));
        g.bench_function(format!("batch/{name}"), |b| {
            b.iter(|| {
                let mut wb = db.new_write_batch();
                for (i, v) in values.iter().enumerate() {
                    wb.set(key(i as u64), &v[..]).unwrap();
                }
                wb.flush().unwrap();
            })
        });
        db.close().unwrap();
    }
    g.finish();
}

fn reads(c: &mut Criterion) {
    let mut g = c.benchmark_group("Read");
    for (name, len) in SIZES {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        fill(&db, DB_KEYS, len);
        // Read from tables on one level, not from a memtable.
        db.close().unwrap();
        let db = open(dir.path());
        db.flatten(4).unwrap();

        g.throughput(Throughput::Elements(1));
        let mut r = Rng(42);
        g.bench_function(format!("get/{name}"), |b| {
            b.iter(|| {
                let k = key(r.next() % DB_KEYS);
                let n = db.view(|txn| txn.get(&k)?.value(|v| v.len())).unwrap();
                assert_eq!(n, len);
            })
        });
        g.bench_function(format!("get-missing/{name}"), |b| {
            b.iter(|| {
                let mut k = key(r.next() % DB_KEYS);
                k.push(b'x');
                let found = db.view(|txn| Ok(txn.get(&k).is_ok())).unwrap();
                assert!(!found);
            })
        });
        g.throughput(Throughput::Elements(BATCH));
        for (what, prefetch_values) in [("scan", true), ("scan-keys", false)] {
            g.bench_function(format!("{what}/{name}"), |b| {
                b.iter(|| {
                    let start = key(r.next() % (DB_KEYS - BATCH));
                    db.view(|txn| {
                        let mut it = txn.iter(IteratorOptions {
                            prefetch_values,
                            ..Default::default()
                        });
                        it.seek(&start);
                        for _ in 0..BATCH {
                            let item = it.item();
                            if prefetch_values {
                                item.value(|v| assert_eq!(v.len(), len))?;
                            }
                            black_box(item.key());
                            it.next();
                        }
                        Ok(())
                    })
                    .unwrap();
                })
            });
        }
        db.close().unwrap();
    }
    g.finish();
}

fn build_table(entries: &[(Vec<u8>, Vec<u8>)], opts: &TableOptions) -> Vec<u8> {
    let mut b = TableBuilder::new(opts.clone());
    for (k, v) in entries {
        let vs = ValueStruct {
            value: v,
            ..Default::default()
        };
        b.add(k, vs, 0);
    }
    b.finish().unwrap()
}

fn tables(c: &mut Criterion) {
    let mut g = c.benchmark_group("Table");
    let entries: Vec<_> = (0..BATCH)
        .map(|i| (key_with_ts(&key(i), 1), value(i, 128)))
        .collect();
    for (name, compression) in [
        ("none", CompressionType::None),
        ("snappy", CompressionType::Snappy),
        ("zstd", CompressionType::Zstd),
    ] {
        let opts = TableOptions {
            table_size: 64 << 20,
            block_size: 4096,
            bloom_false_positive: 0.01,
            compression,
            zstd_compression_level: 1,
            ..Default::default()
        };
        g.throughput(Throughput::Elements(BATCH));
        g.bench_function(format!("build/{name}"), |b| {
            b.iter(|| black_box(build_table(&entries, &opts)))
        });
        let t = Table::open_in_memory(build_table(&entries, &opts), 1, opts).unwrap();
        g.bench_function(format!("scan/{name}"), |b| {
            b.iter(|| {
                let mut it = t.iter(false, false);
                let mut n = 0;
                it.rewind();
                while it.valid() {
                    black_box(it.value());
                    n += 1;
                    it.next();
                }
                assert_eq!(n, BATCH);
            })
        });
        g.throughput(Throughput::Elements(1));
        let mut r = Rng(7);
        g.bench_function(format!("seek/{name}"), |b| {
            b.iter(|| {
                let k = &entries[(r.next() % BATCH) as usize].0;
                let mut it = t.iter(false, false);
                it.seek(k);
                assert!(it.valid());
            })
        });
    }
    g.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(20)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));
    targets = writes, reads, tables
}
criterion_main!(benches);
