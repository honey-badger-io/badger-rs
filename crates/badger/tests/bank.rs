//! The bank test, inspired by Jepsen: port of Go's `badger/cmd/bank.go`
//! (`bank test` with `--check_stream` and `--check_subscriber`).
//!
//! Many accounts start with the same balance. Writer threads move money
//! between random pairs of them in transactions, so the total never changes.
//! Meanwhile readers add up every account in one snapshot, a stream copies
//! the DB into a second one, and a subscriber follows every write: all of
//! them must always see the same total.
//!
//! Differences from Go: the options are small enough that flushes and
//! compactions never stop, half of the accounts have padded values that go to
//! the value log, and a thread runs value log GC all the time (Go's command
//! keeps every version and does not run GC). Unlike the readers of
//! `workload.rs`, nothing here is serialized by the test: reads, commits,
//! compaction and GC all race. The subscriber must also end up with the exact
//! final balances, and the total is checked again after a reopen.
//!
//! `BADGER_BANK_SECS=<n>` changes how long each scenario runs (default 5; Go
//! runs for 3 minutes).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use badger::options::CompressionType;
use badger::{DB, Error, Item, IteratorOptions, Options, Result, Subscription, Txn, pb};

const KEY_PREFIX: &str = "account:";
const ACCOUNTS: usize = 400;
const INITIAL_BALANCE: u64 = 100;
const TOTAL: u64 = ACCOUNTS as u64 * INITIAL_BALANCE;
const WRITERS: u64 = 8;
const READERS: u64 = 3;

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(0x9e37_79b9_7f4a_7c15 ^ (seed + 1).wrapping_mul(0xff51_afd7_ed55_8ccd))
    }
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn key(account: usize) -> Vec<u8> {
    format!("{KEY_PREFIX}{account}").into_bytes()
}

/// The balance in decimal. Every other account is padded past the value
/// threshold, so its balance is stored in the value log.
fn encode(account: usize, balance: u64) -> Vec<u8> {
    let mut v = balance.to_string().into_bytes();
    if account.is_multiple_of(2) {
        v.resize(700, b' ');
    }
    v
}

fn decode(v: &[u8]) -> u64 {
    let s = std::str::from_utf8(v).expect("a balance is text");
    s.trim_end()
        .parse()
        .unwrap_or_else(|e| panic!("bad balance {s:?}: {e}"))
}

/// Finds `k` with a point read or an iterator seek (Go's `get`).
fn get<'t>(txn: &'t Txn<'_>, k: &[u8], r: &mut Rng) -> Result<Item<'t>> {
    if r.below(2) == 0 {
        return txn.get(k);
    }
    let mut it = txn.iter(IteratorOptions {
        prefetch_values: false,
        ..Default::default()
    });
    it.seek(k);
    if it.valid() {
        assert_eq!(it.item().key(), k, "seek landed on another key");
        return Ok(it.item().clone());
    }
    Err(Error::KeyNotFound)
}

fn balance(txn: &Txn<'_>, account: usize, r: &mut Rng) -> Result<u64> {
    get(txn, &key(account), r)?.value(decode)
}

/// Moves 5 from one account to another. `Ok(false)` if the payer is too poor
/// (Go's `errAbandoned`; Go also wants the payee to have 5, so accounts that
/// run dry stay out of the game and the test slowly comes to a halt).
fn move_money(db: &DB, from: usize, to: usize, r: &mut Rng) -> Result<bool> {
    db.update(|txn| {
        let (f, t) = (balance(txn, from, r)?, balance(txn, to, r)?);
        if f < 5 {
            return Ok(false);
        }
        txn.set(key(from), encode(from, f - 5))?;
        txn.set(key(to), encode(to, t + 5))?;
        Ok(true)
    })
}

type Balances = BTreeMap<Vec<u8>, u64>;

/// Every balance, looked up one account at a time (Go's `seekTotal`).
fn balances_by_seek(txn: &Txn<'_>, r: &mut Rng) -> Result<Balances> {
    (0..ACCOUNTS)
        .map(|i| Ok((key(i), balance(txn, i, r)?)))
        .collect()
}

/// Every balance, from one scan with prefetching.
fn balances_by_scan(txn: &Txn<'_>) -> Result<Balances> {
    let mut it = txn.iter(IteratorOptions {
        prefix: KEY_PREFIX.into(),
        ..Default::default()
    });
    let mut out = Balances::new();
    it.rewind();
    while it.valid() {
        let item = it.item();
        out.insert(item.key().to_vec(), item.value(decode)?);
        it.next();
    }
    Ok(out)
}

/// Checks the invariant. On failure, shows what changed since `prev`, the
/// last good snapshot of the same reader (in place of Go's `bank disect`).
fn check_total(what: &str, ts: u64, now: &Balances, prev: Option<&(u64, Balances)>) {
    let total: u64 = now.values().sum();
    if now.len() == ACCOUNTS && total == TOTAL {
        return;
    }
    let mut msg = format!(
        "{what} at ts {ts}: {} accounts with a total of {total}, want {ACCOUNTS} with {TOTAL}",
        now.len()
    );
    if let Some((prev_ts, prev)) = prev {
        msg += &format!("\nchanges since ts {prev_ts}:");
        for (k, was) in prev {
            let is = now.get(k);
            if is != Some(was) {
                msg += &format!("\n  {}: {was} -> {is:?}", String::from_utf8_lossy(k));
            }
        }
    }
    panic!("{msg}");
}

/// Sets the flag when dropped, so a panicking thread stops the others.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

#[derive(Default, Debug)]
struct Stats {
    moves: AtomicU64,
    conflicts: AtomicU64,
    abandoned: AtomicU64,
    reads: AtomicU64,
    streams: AtomicU64,
    gc_rewrites: AtomicU64,
}

fn add(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

fn small_options(dir: &Path) -> Options {
    Options::new(dir)
        .with_value_threshold(512)
        .with_mem_table_size(128 << 10)
        .with_value_log_file_size(1 << 20)
        .with_base_table_size(32 << 10)
        .with_base_level_size(128 << 10)
        .with_num_level_zero_tables(2)
        .with_num_level_zero_tables_stall(6)
        .with_num_compactors(3)
}

/// Follows the subscription until the DB closes. GC publishes the old
/// versions it writes back (as in Go), so only newer versions count.
fn follow(sub: Subscription) -> Balances {
    let mut latest: BTreeMap<Vec<u8>, (u64, u64)> = BTreeMap::new();
    while let Some(list) = sub.recv() {
        for kv in list.kv {
            let balance = decode(&kv.value);
            let e = latest.entry(kv.key).or_default();
            if kv.version >= e.0 {
                *e = (kv.version, balance);
            }
        }
    }
    assert!(!sub.fell_behind(), "the subscriber fell behind");
    latest.into_iter().map(|(k, (_, b))| (k, b)).collect()
}

/// Streams a snapshot of `db` into the emptied `copy` and checks it there.
fn check_stream(db: &DB, copy: &DB) {
    copy.drop_all().unwrap();
    let mut batch = copy.new_write_batch();
    db.new_stream()
        .orchestrate(|list| {
            list.kv
                .into_iter()
                .try_for_each(|kv| batch.set(kv.key, kv.value))
        })
        .unwrap();
    batch.flush().unwrap();
    let got = copy.view(balances_by_scan).unwrap();
    check_total("stream", 0, &got, None);
}

fn run_bank(name: &str, configure: impl Fn(Options) -> Options) {
    let secs = std::env::var("BADGER_BANK_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5);
    let tmp = tempfile::tempdir().unwrap();
    let opt = configure(small_options(&tmp.path().join("bank")));
    let db = DB::open(opt.clone()).unwrap();
    let copy = DB::open(small_options(&tmp.path().join("stream"))).unwrap();

    let sub = db
        .subscribe(&[pb::Match {
            prefix: KEY_PREFIX.into(),
            ignore_bytes: String::new(),
        }])
        .unwrap();
    let follower = std::thread::spawn(move || follow(sub));

    let mut wb = db.new_write_batch();
    for i in 0..ACCOUNTS {
        wb.set(key(i), encode(i, INITIAL_BALANCE)).unwrap();
    }
    wb.flush().unwrap();

    let stats = Stats::default();
    let stop = AtomicBool::new(false);
    let start = Instant::now();
    // On a slow machine, carry on until GC rewrote a few files.
    let running = || {
        let secs = match stats.gc_rewrites.load(Ordering::Relaxed) {
            0..5 => secs + 120,
            _ => secs,
        };
        !stop.load(Ordering::Relaxed) && start.elapsed() < Duration::from_secs(secs)
    };
    std::thread::scope(|s| {
        for i in 0..WRITERS {
            let (db, stats, stop, running) = (&db, &stats, &stop, &running);
            s.spawn(move || {
                let _stop = StopOnDrop(stop);
                let mut r = Rng::new(i);
                while running() {
                    let (from, to) = (r.below(ACCOUNTS), r.below(ACCOUNTS));
                    if from == to {
                        continue;
                    }
                    match move_money(db, from, to, &mut r) {
                        Ok(true) => add(&stats.moves),
                        Ok(false) => add(&stats.abandoned),
                        Err(Error::Conflict) => add(&stats.conflicts),
                        Err(e) => panic!("moving money from {from} to {to}: {e}"),
                    }
                }
            });
        }
        for i in 0..READERS {
            let (db, stats, stop, running) = (&db, &stats, &stop, &running);
            s.spawn(move || {
                let _stop = StopOnDrop(stop);
                let mut r = Rng::new(100 + i);
                let mut prev: Option<(u64, Balances)> = None;
                while running() {
                    let scan = r.below(2) == 0;
                    let (ts, now) = db
                        .view(|txn| {
                            let now = if scan {
                                balances_by_scan(txn)?
                            } else {
                                balances_by_seek(txn, &mut r)?
                            };
                            Ok((txn.read_ts(), now))
                        })
                        .unwrap_or_else(|e| panic!("reading balances (scan: {scan}): {e}"));
                    let what = if scan { "scan" } else { "point reads" };
                    check_total(what, ts, &now, prev.as_ref());
                    prev = Some((ts, now));
                    add(&stats.reads);
                }
            });
        }
        let (db, copy, stats, stop, running) = (&db, &copy, &stats, &stop, &running);
        s.spawn(move || {
            let _stop = StopOnDrop(stop);
            while running() {
                check_stream(db, copy);
                add(&stats.streams);
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        s.spawn(move || {
            let _stop = StopOnDrop(stop);
            while running() {
                match db.run_value_log_gc(0.3) {
                    Ok(()) => add(&stats.gc_rewrites),
                    Err(e) if matches!(e.root(), Error::NoRewrite) => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(e) => panic!("value log GC: {e}"),
                }
            }
        });
    });

    let max_level = db.tables().iter().map(|t| t.level).max().unwrap_or(0);
    eprintln!("{name}: {stats:?}, max level {max_level}");
    assert!(stats.moves.load(Ordering::Relaxed) > 0, "no money moved");
    assert!(stats.reads.load(Ordering::Relaxed) > 0, "nothing was read");
    assert!(stats.streams.load(Ordering::Relaxed) > 0, "no stream ran");
    assert!(
        stats.gc_rewrites.load(Ordering::Relaxed) > 0,
        "GC never rewrote a file"
    );
    assert!(max_level > 0, "compaction never ran");

    let last = db.view(balances_by_scan).unwrap();
    check_total("final scan", db.max_version(), &last, None);
    db.close().unwrap();
    // Closing ended the subscription, after its last update.
    let followed = follower.join().unwrap();
    assert!(followed == last, "the subscriber missed a write");

    let db = DB::open(opt.with_read_only(true)).unwrap();
    db.verify_checksum().unwrap();
    let reopened = db.view(balances_by_scan).unwrap();
    assert!(reopened == last, "balances changed across a reopen");
    let seeked = db.view(|txn| balances_by_seek(txn, &mut Rng::new(0)));
    assert!(seeked.unwrap() == last, "point reads and scans disagree");
}

#[test]
fn bank() {
    run_bank("bank", |o| o.with_compression(CompressionType::None));
}

#[test]
fn bank_zstd_encrypted() {
    run_bank("bank-zstd-aes", |o| {
        o.with_compression(CompressionType::Zstd)
            .with_encryption_key((0..32).collect::<Vec<u8>>())
            .with_index_cache_size(1 << 20)
    });
}
