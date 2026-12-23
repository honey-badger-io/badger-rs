//! Ports of Go's `metrics_test.go`: `TestWriteMetrics`, `TestVlogMetrics`
//! and `TestReadMetrics`, plus the gauges. Needs `--features metrics`.
//!
//! Metrics are global, so everything runs in one test.

use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, Instant};

use badger::{DB, Entry, Error, IteratorOptions, Options};
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

/// Metric values by name, or `name/key` for those with a key. Counters add
/// up since the last `reset`.
struct Metrics {
    snapshotter: Snapshotter,
    values: HashMap<String, f64>,
}

impl Metrics {
    /// Taking a snapshot resets the recorder, so keep the values here.
    fn refresh(&mut self) {
        for (key, _, _, value) in self.snapshotter.snapshot().into_vec() {
            let key = key.key();
            let mut name = key.name().to_string();
            for l in key.labels() {
                name = format!("{name}/{}", l.value());
            }
            match value {
                DebugValue::Counter(n) => *self.values.entry(name).or_default() += n as f64,
                // Zero also means "not set since the last snapshot".
                DebugValue::Gauge(g) if g.into_inner() != 0.0 => {
                    self.values.insert(name, g.into_inner());
                }
                DebugValue::Gauge(_) => {}
                DebugValue::Histogram(_) => {}
            }
        }
    }

    fn get(&mut self, name: &str) -> u64 {
        self.refresh();
        self.values.get(name).map_or(0, |&v| v as u64)
    }

    fn reset(&mut self) {
        self.refresh();
        self.values.clear();
    }
}

fn options(dir: &Path) -> Options {
    Options::new(dir).with_compact_l0_on_close(true)
}

/// Pseudorandom bytes, which do not compress.
fn random(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 32) as u8
        })
        .collect()
}

const NUM: u64 = 10;

fn write(db: &DB, value_len: usize) {
    for i in 0..NUM {
        let mut wb = db.new_managed_write_batch();
        wb.set_entry_at(Entry::new(random(i, 40), random(100 + i, value_len)), 1)
            .unwrap();
        wb.flush().unwrap();
    }
}

fn write_metrics(m: &mut Metrics) {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open_managed(options(dir.path())).unwrap();
    m.reset();
    write(&db, 1 << 12);
    // Key with its version, value, and 2 bytes of meta.
    let want = NUM * ((1 << 12) + 48 + 2);
    assert_eq!(m.get("badger_write_bytes_user"), want);
    assert_eq!(m.get("badger_put_num_user"), NUM);
    assert_eq!(m.get("badger_write_bytes_l0"), want);
    assert_eq!(m.get("badger_write_bytes_compaction/l6"), 0);

    // Closing compacts L0 into the last level.
    db.close().unwrap();
    let compacted = m.get("badger_write_bytes_compaction/l6");
    assert!((want..want + NUM * 200).contains(&compacted), "{compacted}");
    assert_eq!(m.get("badger_compaction_current_num_lsm"), 0);
}

fn vlog_metrics(m: &mut Metrics) {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open_managed(options(dir.path())).unwrap();
    m.reset();
    write(&db, 1 << 20);
    assert_eq!(m.get("badger_write_num_vlog"), NUM);
    let per_entry = (1 << 20)..(1 << 20) + 200;
    let written = m.get("badger_write_bytes_vlog");
    assert!(per_entry.contains(&(written / NUM)), "{written}");

    let txn = db.new_transaction_at(2, false);
    let item = txn.get(&random(0, 40)).unwrap();
    assert_eq!(item.version(), 1);
    assert_eq!(m.get("badger_read_num_vlog"), 0, "values are read lazily");
    item.value(|v| assert_eq!(v.len(), 1 << 20)).unwrap();
    assert_eq!(m.get("badger_read_num_vlog"), 1);
    assert!(per_entry.contains(&m.get("badger_read_bytes_vlog")));
}

fn read_metrics(m: &mut Metrics) {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open_managed(options(dir.path())).unwrap();
    let key = random(0, 40);
    write(&db, 1 << 15);
    m.reset();

    let txn = db.new_transaction_at(2, false);
    assert_eq!(txn.get(&key).unwrap().version(), 1);
    drop(txn);
    assert_eq!(m.get("badger_get_num_user"), 1);
    assert_eq!(m.get("badger_get_num_memtable"), 1);
    assert_eq!(m.get("badger_get_num_lsm/l6"), 0);

    db.close().unwrap();
    let db = DB::open_managed(options(dir.path())).unwrap();
    let txn = db.new_transaction_at(2, false);
    assert_eq!(txn.get(&key).unwrap().version(), 1);
    // Within the table's range, so only the bloom filter rules it out.
    let absent = [&key[..], b"x"].concat();
    assert!(matches!(txn.get(&absent), Err(Error::KeyNotFound)));
    assert_eq!(m.get("badger_get_num_lsm/l6"), 1);
    assert_eq!(m.get("badger_hit_num_lsm_bloom_filter/l6"), 1);
    assert_eq!(m.get("badger_hit_num_lsm_bloom_filter/DoesNotHave_HIT"), 1);
    assert_eq!(m.get("badger_hit_num_lsm_bloom_filter/DoesNotHave_ALL"), 2);
    assert_eq!(m.get("badger_read_bytes_lsm"), 1 << 15);
    assert_eq!(m.get("badger_get_with_result_num_user"), 2);

    drop(txn.key_iter(&key, IteratorOptions::default()));
    assert_eq!(m.get("badger_iterator_num_user"), 1);
}

fn gauges(m: &mut Metrics) {
    let dir = tempfile::tempdir().unwrap();
    let key = |name: &str| format!("{name}/{}", dir.path().display());
    let db = DB::open_managed(options(dir.path())).unwrap();
    write(&db, 1 << 20); // values in the value log, keys in a table
    db.close().unwrap();
    m.reset();
    // Sizes are reported when the DB opens.
    let db = DB::open_managed(options(dir.path()).with_read_only(true)).unwrap();
    let on_disk = |ext: &str| -> u64 {
        std::fs::read_dir(dir.path())
            .unwrap()
            .map(|f| f.unwrap())
            .filter(|f| f.path().extension().is_some_and(|e| e == ext))
            .map(|f| f.metadata().unwrap().len())
            .sum()
    };
    let (lsm, vlog) = (on_disk("sst"), on_disk("vlog"));
    assert!(lsm > 0 && vlog > NUM << 20);
    let deadline = Instant::now() + Duration::from_secs(10);
    while m.get(&key("badger_size_bytes_lsm")) != lsm
        || m.get(&key("badger_size_bytes_vlog")) != vlog
    {
        assert!(
            Instant::now() < deadline,
            "sizes were not reported: want {lsm} {vlog}, got {:?}",
            m.values
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(m.get(&key("badger_write_pending_num_memtable")), 0);
    let start = Instant::now();
    db.close().unwrap();
    assert!(start.elapsed() < Duration::from_secs(10), "close waited");
}

fn disabled(m: &mut Metrics) {
    let dir = tempfile::tempdir().unwrap();
    m.reset();
    let opt = options(dir.path()).with_metrics_enabled(false);
    let db = DB::open_managed(opt).unwrap();
    write(&db, 100);
    let txn = db.new_transaction_at(2, false);
    txn.get(&random(0, 40)).unwrap();
    drop(txn);
    db.close().unwrap();
    m.refresh();
    m.values.retain(|_, v| *v != 0.0);
    assert!(m.values.is_empty(), "{:?}", m.values);
}

#[test]
fn metrics() {
    let recorder = DebuggingRecorder::new();
    let mut m = Metrics {
        snapshotter: recorder.snapshotter(),
        values: HashMap::new(),
    };
    recorder.install().unwrap();
    write_metrics(&mut m);
    vlog_metrics(&mut m);
    read_metrics(&mut m);
    gauges(&mut m);
    disabled(&mut m);
}
