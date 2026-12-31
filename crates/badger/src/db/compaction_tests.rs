//! Ports of Go's `levels_test.go` (compaction), plus L0 stall tests.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use super::*;
use crate::compaction::{CompactDef, CompactionPriority, KeyRange, contains_prefix};
use crate::manifest::new_create_change;
use crate::options::CompressionType;
use crate::structs::{BIT_DELETE, BIT_DISCARD_EARLIER_VERSIONS};
use crate::table::{Table, TableBuilder, TableOptions, new_filename};
use crate::util::keys::key_with_ts;
use crate::util::value::ValueStruct;

/// Go's `keyValVersion`: key, value, version, meta.
type Kvv = (&'static str, &'static str, u64, u8);

const D: u8 = BIT_DELETE;
const DISCARD: u8 = BIT_DISCARD_EARLIER_VERSIONS;

fn opts(dir: &std::path::Path) -> Options {
    Options::new(dir)
        .with_num_compactors(0)
        .with_num_versions_to_keep(1)
}

/// Go's runBadgerTest with `managedTxns = true`.
fn run_managed(opt: impl FnOnce(&std::path::Path) -> Options, f: impl FnOnce(&DB)) {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open_managed(opt(dir.path())).unwrap();
    f(&db);
    db.close().unwrap();
}

fn lc(db: &DB) -> &LevelsController {
    &db.inner.lc
}

fn tables(db: &DB, level: usize) -> Vec<Arc<Table>> {
    lc(db).levels[level].read().tables.clone()
}

fn set_size(db: &DB, level: usize, size: u64) {
    lc(db).levels[level].write().total_size = size;
}

/// Go's `buildTable` helpers: a table file with the next table id.
fn build_table(db: &DB, add: impl FnOnce(&mut TableBuilder)) -> Arc<Table> {
    let topt = TableOptions {
        block_size: db.inner.opt.block_size,
        bloom_false_positive: db.inner.opt.bloom_false_positive,
        ..Default::default()
    };
    let mut b = TableBuilder::new(topt);
    add(&mut b);
    let id = lc(db).reserve_file_id();
    Table::create(new_filename(id, &db.inner.opt.dir), b).unwrap()
}

/// Records `t` in the manifest at `level` and adds it there.
fn add_to_level(db: &DB, t: Arc<Table>, level: usize) {
    db.inner
        .manifest
        .add_changes(vec![new_create_change(
            t.id(),
            level as u32,
            0,
            t.compression_type(),
        )])
        .unwrap();
    let h = &lc(db).levels[level];
    h.add_table(t);
    h.sort_tables();
}

/// Go's `createAndOpen`.
fn create_and_open(db: &DB, td: &[Kvv], level: usize) {
    let t = build_table(db, |b| {
        for &(k, v, version, meta) in td {
            let vs = ValueStruct {
                value: v.as_bytes(),
                meta,
                ..Default::default()
            };
            b.add(&key_with_ts(k.as_bytes(), version), vs, 0);
        }
    });
    add_to_level(db, t, level);
}

/// Go's `getAllAndCheck`: every version, deleted ones included.
fn get_all_and_check(db: &DB, expected: &[Kvv]) {
    let got: Vec<(String, String, u64, u8)> = db
        .view(|txn| {
            let mut it = txn.iter(IteratorOptions {
                all_versions: true,
                internal_access: true,
                ..Default::default()
            });
            let mut out = Vec::new();
            it.rewind();
            while it.valid() {
                let item = it.item();
                out.push((
                    String::from_utf8(item.key().to_vec()).unwrap(),
                    String::from_utf8(item.value_copy()?).unwrap(),
                    item.version(),
                    item.meta,
                ));
                it.next();
            }
            Ok(out)
        })
        .unwrap();
    let want: Vec<(String, String, u64, u8)> = expected
        .iter()
        .map(|&(k, v, ver, m)| (k.to_string(), v.to_string(), ver, m))
        .collect();
    assert_eq!(got, want);
}

/// A compaction of all tables of `this` into all tables of `next`, with
/// `next` as the base level.
fn cdef(db: &DB, this: usize, next: usize) -> CompactDef {
    let mut t = lc(db).level_targets(&db.inner.opt);
    t.base_level = next;
    CompactDef {
        compactor_id: -1,
        this_level: this,
        next_level: next,
        top: tables(db, this),
        bot: tables(db, next),
        t,
        ..Default::default()
    }
}

fn run_cdef(db: &DB, mut cd: CompactDef) -> Result<()> {
    let l = cd.this_level;
    lc(db).run_compact_def(&db.inner, -1, l, &mut cd)
}

fn compact(db: &DB, this: usize, next: usize) {
    run_cdef(db, cdef(db, this, next)).unwrap();
}

#[test]
fn check_overlap() {
    // Same keys.
    run_managed(opts, |db| {
        create_and_open(db, &[("foo", "bar", 3, 0)], 0);
        create_and_open(db, &[("foo", "bar", 2, 0)], 1);
        let (l0, l1) = (tables(db, 0), tables(db, 1));
        assert!(lc(db).check_overlap(&l0, 0));
        assert!(lc(db).check_overlap(&l0, 1));
        assert!(!lc(db).check_overlap(&l0, 2));
        assert!(!lc(db).check_overlap(&l1, 2));
        assert!(!lc(db).check_overlap(&l0, 3));
        assert!(!lc(db).check_overlap(&l1, 3));
    });
    // Overlapping keys.
    run_managed(opts, |db| {
        create_and_open(
            db,
            &[("a", "x", 1, 0), ("b", "x", 1, 0), ("foo", "bar", 3, 0)],
            0,
        );
        create_and_open(db, &[("foo", "bar", 2, 0)], 1);
        let (l0, l1) = (tables(db, 0), tables(db, 1));
        assert!(lc(db).check_overlap(&l0, 0));
        assert!(lc(db).check_overlap(&l1, 1));
        assert!(lc(db).check_overlap(&l0, 1));
        assert!(!lc(db).check_overlap(&l0, 2));
        assert!(!lc(db).check_overlap(&l0, 3));
    });
    // Non-overlapping.
    run_managed(opts, |db| {
        create_and_open(
            db,
            &[("a", "x", 1, 0), ("b", "x", 1, 0), ("c", "bar", 3, 0)],
            0,
        );
        create_and_open(db, &[("foo", "bar", 2, 0)], 1);
        let l0 = tables(db, 0);
        assert!(!lc(db).check_overlap(&l0, 1));
        assert!(!lc(db).check_overlap(&l0, 2));
        assert!(!lc(db).check_overlap(&l0, 3));
    });
}

#[test]
fn compaction_level0_to_level1() {
    run_managed(opts, |db| {
        create_and_open(db, &[("foo", "bar", 3, 0), ("fooz", "baz", 1, 0)], 0);
        create_and_open(db, &[("foo", "bar", 2, 0)], 0);
        create_and_open(db, &[("foo", "bar", 1, 0)], 1);
        db.set_discard_ts(10);
        get_all_and_check(
            db,
            &[
                ("foo", "bar", 3, 0),
                ("foo", "bar", 2, 0),
                ("foo", "bar", 1, 0),
                ("fooz", "baz", 1, 0),
            ],
        );
        compact(db, 0, 1);
        get_all_and_check(db, &[("foo", "bar", 3, 0), ("fooz", "baz", 1, 0)]);
    });
}

#[test]
fn compaction_level0_to_level1_with_duplicates() {
    run_managed(opts, |db| {
        // foo@3 is in L0 again because GC rewrote it.
        create_and_open(db, &[("foo", "barNew", 3, 0), ("fooz", "baz", 1, 0)], 0);
        create_and_open(db, &[("foo", "bar", 4, 0)], 0);
        create_and_open(db, &[("foo", "bar", 3, 0)], 1);
        db.set_discard_ts(10);
        get_all_and_check(
            db,
            &[
                ("foo", "bar", 4, 0),
                ("foo", "barNew", 3, 0),
                ("fooz", "baz", 1, 0),
            ],
        );
        compact(db, 0, 1);
        get_all_and_check(db, &[("foo", "bar", 4, 0), ("fooz", "baz", 1, 0)]);
    });
}

#[test]
fn compaction_level0_to_level1_with_lower_overlap() {
    run_managed(opts, |db| {
        create_and_open(db, &[("foo", "bar", 4, 0), ("fooz", "baz", 1, 0)], 0);
        create_and_open(db, &[("foo", "bar", 3, 0)], 0);
        create_and_open(db, &[("foo", "bar", 2, 0)], 1);
        create_and_open(db, &[("foo", "bar", 1, 0)], 2);
        db.set_discard_ts(10);
        compact(db, 0, 1);
        get_all_and_check(
            db,
            &[
                ("foo", "bar", 4, 0),
                ("foo", "bar", 1, 0),
                ("fooz", "baz", 1, 0),
            ],
        );
    });
}

#[test]
fn compaction_level1_to_level2() {
    run_managed(opts, |db| {
        create_and_open(db, &[("foo", "bar", 3, 0), ("fooz", "baz", 1, 0)], 1);
        create_and_open(db, &[("foo", "bar", 2, 0)], 2);
        db.set_discard_ts(10);
        compact(db, 1, 2);
        get_all_and_check(db, &[("foo", "bar", 3, 0), ("fooz", "baz", 1, 0)]);
    });
}

#[test]
fn compaction_delete_with_overlap() {
    run_managed(opts, |db| {
        create_and_open(db, &[("foo", "bar", 3, D), ("fooz", "baz", 1, D)], 1);
        create_and_open(db, &[("foo", "bar", 2, 0)], 2);
        create_and_open(db, &[("foo", "bar", 1, 0)], 3);
        db.set_discard_ts(10);
        get_all_and_check(
            db,
            &[
                ("foo", "bar", 3, D),
                ("foo", "bar", 2, 0),
                ("foo", "bar", 1, 0),
                ("fooz", "baz", 1, D),
            ],
        );
        compact(db, 1, 2);
        // The deletes stay: L3 overlaps (checked once for the compaction).
        get_all_and_check(
            db,
            &[
                ("foo", "bar", 3, D),
                ("foo", "bar", 1, 0),
                ("fooz", "baz", 1, D),
            ],
        );
        compact(db, 2, 3);
        get_all_and_check(db, &[]);
    });
}

#[test]
fn compaction_delete_with_bottom_overlap() {
    run_managed(opts, |db| {
        create_and_open(db, &[("foo", "bar", 3, D)], 1);
        create_and_open(db, &[("foo", "bar", 2, 0), ("fooz", "baz", 2, D)], 2);
        create_and_open(db, &[("fooz", "baz", 1, 0)], 3);
        db.set_discard_ts(10);
        compact(db, 1, 2);
        // The bottom table overlaps L3, so the deletes stay.
        get_all_and_check(
            db,
            &[
                ("foo", "bar", 3, D),
                ("fooz", "baz", 2, D),
                ("fooz", "baz", 1, 0),
            ],
        );
    });
}

#[test]
fn compaction_delete_without_overlap() {
    run_managed(opts, |db| {
        create_and_open(db, &[("foo", "bar", 3, D), ("fooz", "baz", 1, D)], 1);
        create_and_open(db, &[("fooo", "barr", 2, 0)], 2);
        db.set_discard_ts(10);
        compact(db, 1, 2);
        get_all_and_check(db, &[("fooo", "barr", 2, 0)]);
    });
}

#[test]
fn compaction_delete_with_splits() {
    run_managed(opts, |db| {
        create_and_open(db, &[("C", "bar", 3, D)], 1);
        for k in ["A", "B", "C", "D"] {
            create_and_open(db, &[(k, "bar", 2, 0)], 2);
        }
        create_and_open(db, &[("fooz", "baz", 1, 0)], 3);
        db.set_discard_ts(10);
        get_all_and_check(
            db,
            &[
                ("A", "bar", 2, 0),
                ("B", "bar", 2, 0),
                ("C", "bar", 3, D),
                ("C", "bar", 2, 0),
                ("D", "bar", 2, 0),
                ("fooz", "baz", 1, 0),
            ],
        );
        compact(db, 1, 2);
        get_all_and_check(
            db,
            &[
                ("A", "bar", 2, 0),
                ("B", "bar", 2, 0),
                ("D", "bar", 2, 0),
                ("fooz", "baz", 1, 0),
            ],
        );
    });
}

#[test]
fn compaction_two_versions() {
    run_managed(
        |d| opts(d).with_num_versions_to_keep(2),
        |db| {
            create_and_open(db, &[("foo", "bar", 3, 0), ("fooz", "baz", 1, D)], 1);
            create_and_open(db, &[("foo", "bar", 2, 0)], 2);
            create_and_open(db, &[("foo", "bar", 1, 0)], 3);
            db.set_discard_ts(10);
            let all = [
                ("foo", "bar", 3, 0),
                ("foo", "bar", 2, 0),
                ("foo", "bar", 1, 0),
                ("fooz", "baz", 1, D),
            ];
            get_all_and_check(db, &all);
            compact(db, 1, 2);
            // Two versions are kept.
            get_all_and_check(db, &all);
            compact(db, 2, 3);
            get_all_and_check(db, &[("foo", "bar", 3, 0), ("foo", "bar", 2, 0)]);
        },
    );
}

#[test]
fn compaction_all_versions() {
    let all_versions = |d: &std::path::Path| opts(d).with_num_versions_to_keep(i32::MAX as usize);
    run_managed(all_versions, |db| {
        create_and_open(db, &[("foo", "bar", 3, 0), ("fooz", "baz", 1, D)], 1);
        create_and_open(db, &[("foo", "bar", 2, 0)], 2);
        create_and_open(db, &[("foo", "bar", 1, 0)], 3);
        db.set_discard_ts(10);
        let all = [
            ("foo", "bar", 3, 0),
            ("foo", "bar", 2, 0),
            ("foo", "bar", 1, 0),
            ("fooz", "baz", 1, D),
        ];
        compact(db, 1, 2);
        get_all_and_check(db, &all);
        compact(db, 2, 3);
        get_all_and_check(
            db,
            &[
                ("foo", "bar", 3, 0),
                ("foo", "bar", 2, 0),
                ("foo", "bar", 1, 0),
            ],
        );
    });
    run_managed(all_versions, |db| {
        create_and_open(db, &[("foo", "bar", 3, D), ("fooz", "baz", 1, D)], 1);
        create_and_open(db, &[("fooo", "barr", 2, 0)], 2);
        db.set_discard_ts(10);
        compact(db, 1, 2);
        get_all_and_check(db, &[("fooo", "barr", 2, 0)]);
    });
}

#[test]
fn discard_ts() {
    // All keys above the discard timestamp: nothing goes.
    run_managed(opts, |db| {
        create_and_open(db, &[("foo", "bar", 4, 0), ("fooz", "baz", 3, 0)], 0);
        create_and_open(db, &[("foo", "bar", 3, 0)], 0);
        create_and_open(db, &[("foo", "bar", 2, 0)], 1);
        db.set_discard_ts(1);
        let all = [
            ("foo", "bar", 4, 0),
            ("foo", "bar", 3, 0),
            ("foo", "bar", 2, 0),
            ("fooz", "baz", 3, 0),
        ];
        get_all_and_check(db, &all);
        compact(db, 0, 1);
        get_all_and_check(db, &all);
    });
    // Some keys above it.
    run_managed(opts, |db| {
        create_and_open(
            db,
            &[
                ("foo", "bar", 4, 0),
                ("foo", "bar", 3, 0),
                ("foo", "bar", 2, 0),
                ("fooz", "baz", 2, 0),
            ],
            0,
        );
        create_and_open(db, &[("foo", "bbb", 1, 0)], 1);
        db.set_discard_ts(3);
        compact(db, 0, 1);
        get_all_and_check(
            db,
            &[
                ("foo", "bar", 4, 0),
                ("foo", "bar", 3, 0),
                ("fooz", "baz", 2, 0),
            ],
        );
    });
    // All keys below it: one version of each is left.
    run_managed(opts, |db| {
        create_and_open(db, &[("foo", "bar", 4, 0), ("fooz", "baz", 3, 0)], 0);
        create_and_open(db, &[("foo", "bar", 3, 0)], 0);
        create_and_open(db, &[("foo", "bar", 2, 0)], 1);
        db.set_discard_ts(10);
        compact(db, 0, 1);
        get_all_and_check(db, &[("foo", "bar", 4, 0), ("fooz", "baz", 3, 0)]);
    });
}

/// The first discard_earlier_versions entry below the discard timestamp is
/// kept, even with unlimited versions.
#[test]
fn discard_first_version() {
    run_managed(
        |d| opts(d).with_num_versions_to_keep(i32::MAX as usize),
        |db| {
            for (version, meta) in [(1, 0), (2, DISCARD), (3, 0), (4, 0), (9, 0), (10, DISCARD)] {
                create_and_open(db, &[("foo", "bar", version, meta)], 0);
            }
            db.set_discard_ts(7);
            compact(db, 0, 1);
            get_all_and_check(
                db,
                &[
                    ("foo", "bar", 10, DISCARD),
                    ("foo", "bar", 9, 0),
                    ("foo", "bar", 4, 0),
                    ("foo", "bar", 3, 0),
                    ("foo", "bar", 2, DISCARD),
                ],
            );
        },
    );
}

#[test]
fn same_level() {
    run_managed(
        |d| {
            opts(d)
                .with_num_versions_to_keep(i32::MAX as usize)
                .with_lmax_compaction(true)
        },
        |db| {
            let rows = |k: &'static str, kfoo: &'static str| {
                [
                    (k, "bar", 4, DISCARD),
                    (k, "bar", 3, 0),
                    (k, "bar", 2, 0),
                    (kfoo, "baz", 2, 0),
                ]
            };
            let (a, b, c) = (rows("A", "Afoo"), rows("B", "Bfoo"), rows("C", "Cfoo"));
            for t in [&a, &b, &c] {
                create_and_open(db, t, 6);
            }
            lc(db).validate().unwrap();
            let all: Vec<Kvv> = a.iter().chain(&b).chain(&c).copied().collect();
            get_all_and_check(db, &all);

            let lmax = |db: &DB| {
                let mut cd = cdef(db, 6, 6);
                let t6 = tables(db, 6);
                cd.top = vec![Arc::clone(&t6[0])];
                cd.bot = t6[1..].to_vec();
                cd.t.base_level = 1;
                run_cdef(db, cd).unwrap();
            };
            db.set_discard_ts(3);
            lmax(db);
            get_all_and_check(db, &all);
            lc(db).validate().unwrap();

            db.set_discard_ts(7);
            lmax(db);
            get_all_and_check(
                db,
                &[
                    ("A", "bar", 4, DISCARD),
                    ("Afoo", "baz", 2, 0),
                    ("B", "bar", 4, DISCARD),
                    ("Bfoo", "baz", 2, 0),
                    ("C", "bar", 4, DISCARD),
                    ("Cfoo", "baz", 2, 0),
                ],
            );
            lc(db).validate().unwrap();
        },
    );
}

#[test]
fn table_contains_prefix() {
    run_managed(opts, |db| {
        let t = build_table(db, |b| {
            for k in ["key1", "key3", "key31", "key32", "key4"] {
                for version in [2, 1] {
                    let vs = ValueStruct {
                        value: b"value",
                        ..Default::default()
                    };
                    b.add(&key_with_ts(k.as_bytes(), version), vs, 0);
                }
            }
        });
        t.delete_on_drop();
        for p in ["key", "key1", "key3", "key32", "key4"] {
            assert!(contains_prefix(&t, p.as_bytes()), "{p}");
        }
        for p in ["key0", "key2", "key323", "key5"] {
            assert!(!contains_prefix(&t, p.as_bytes()), "{p}");
        }
    });
}

/// A table of 40,000 stale versions of one 100-byte key starting with
/// `prefix`, made to look 10 hours old.
fn stale_table(db: &DB, prefix: u8) -> Arc<Table> {
    let mut t = build_table(db, |b| {
        let mut key = vec![0u8; 100];
        key[0] = prefix;
        let val = vec![7u8; 500];
        for i in (1..=40_000u64).rev() {
            let vs = ValueStruct {
                value: &val,
                ..Default::default()
            };
            b.add_stale_key(&key_with_ts(&key, i), vs, 0);
        }
    });
    Arc::get_mut(&mut t)
        .unwrap()
        .set_created_at(SystemTime::now() - Duration::from_secs(10 * 3600));
    t
}

/// A compaction whose tables are being picked fails to pick them again
/// until it is unregistered.
#[test]
fn fill_table_cleanup() {
    run_managed(
        |d| Options::new(d).with_num_compactors(0),
        |db| {
            for level in [5, 6] {
                add_to_level(db, stale_table(db, 1), level);
                assert!(lc(db).levels[level].total_stale_size() > 0);
            }
            lc(db).validate().unwrap();
            db.set_discard_ts(1 << 30);
            let mut t = lc(db).level_targets(&db.inner.opt);
            t.file_sz[6] = 1 << 30;
            let mut p = CompactionPriority::new(6, 0.0);
            p.t = Some(t.clone());
            let mut cd = CompactDef {
                p,
                t,
                this_level: 5,
                next_level: 6,
                ..Default::default()
            };
            assert!(lc(db).fill_tables(&db.inner, &mut cd));
            assert!(!lc(db).fill_tables(&db.inner, &mut cd));
            lc(db).cstatus.lock().unwrap().delete(&cd);
            assert!(lc(db).fill_tables(&db.inner, &mut cd));
            lc(db).cstatus.lock().unwrap().delete(&cd);
        },
    );
}

/// A last-level compaction drops stale data.
#[test]
fn stale_data_cleanup() {
    run_managed(
        |d| {
            Options::new(d)
                .with_num_compactors(0)
                .with_lmax_compaction(true)
        },
        |db| {
            for prefix in 1..5 {
                add_to_level(db, stale_table(db, prefix), 6);
            }
            lc(db).validate().unwrap();
            assert!(lc(db).levels[6].total_stale_size() > 0);
            db.set_discard_ts(1 << 30);
            let mut t = lc(db).level_targets(&db.inner.opt);
            t.file_sz[6] = 1 << 30;
            let mut p = CompactionPriority::new(6, 0.0);
            p.t = Some(t);
            assert!(lc(db).do_compact(&db.inner, -1, p).unwrap());
            assert_eq!(lc(db).levels[6].total_stale_size(), 0);
        },
    );
}

/// Huge levels never make L0 compact into itself (Go's
/// TestBaseLevelZeroBySize).
#[test]
fn base_level_zero_by_size() {
    const GB: u64 = 1 << 30;
    const TB: u64 = 1 << 40;
    for lmax in [10 * GB, 100 * GB, 500 * GB, TB, 2 * TB] {
        run_managed(
            |d| Options::new(d).with_num_compactors(0),
            |db| {
                set_size(db, 6, lmax);
                set_size(db, 1, GB);
                set_size(db, 0, GB);
                let t = lc(db).level_targets(&db.inner.opt);
                assert_ne!(t.base_level, 0);
                let mut p = CompactionPriority::new(0, 0.0);
                p.t = Some(t);
                // L0 is empty: nothing to pick, and no panic.
                assert!(!lc(db).do_compact(&db.inner, 0, p).unwrap());
                // Undo the fake sizes before the tables are dropped.
                for l in [0, 1, 6] {
                    set_size(db, l, 0);
                }
            },
        );
    }
}

#[test]
fn level_targets() {
    let data: &[Kvv] = &[("foo", "bar", 3, 0), ("fooz", "baz", 1, 0)];
    let base = Options::new("").base_level_size;
    let mult = Options::new("").level_size_multiplier as u64;
    let max = Options::new("").max_levels;
    let base_level = |db: &DB| lc(db).level_targets(&db.inner.opt).base_level;
    // Restores the real sizes so closing does not trip over fake ones.
    let reset = |db: &DB| {
        for l in &lc(db).levels {
            let mut s = l.write();
            s.total_size = s.tables.iter().map(|t| t.size()).sum();
        }
    };

    // L0 → L6 when L5 is not empty fails.
    run_managed(opts, |db| {
        create_and_open(db, data, 0);
        create_and_open(db, data, max - 2);
        create_and_open(db, data, max - 1);
        set_size(db, max - 1, base * 2);
        set_size(db, max - 2, base / 4);
        let mut cd = cdef(db, 0, max - 1);
        cd.t.base_level = max - 1;
        let err = run_cdef(db, cd).unwrap_err();
        let want = format!(
            "there is a non-empty level {} above base level {}",
            max - 2,
            max - 1
        );
        assert!(err.to_string().contains(&want), "{err}");
        reset(db);
    });
    // L6 below base_level_size: L5 is the base.
    run_managed(opts, |db| {
        create_and_open(db, data, 0);
        create_and_open(db, data, max - 2);
        create_and_open(db, data, max - 1);
        set_size(db, max - 1, base / 2);
        set_size(db, max - 2, base / 4);
        assert_eq!(base_level(db), max - 2);
        reset(db);
    });
    // L5 and L6 below base_level_size, L4 not empty: L4.
    run_managed(opts, |db| {
        create_and_open(db, data, 0);
        for l in [max - 3, max - 2, max - 1] {
            create_and_open(db, data, l);
        }
        set_size(db, max - 1, base / 2);
        set_size(db, max - 2, base / 2);
        set_size(db, max - 3, base / 4);
        assert_eq!(base_level(db), max - 3);
        reset(db);
    });
    // Every level has data: L1.
    for size in [base / 2, base * 2] {
        run_managed(opts, |db| {
            create_and_open(db, data, 0);
            for l in 1..max {
                create_and_open(db, data, l);
                set_size(db, l, size);
            }
            assert_eq!(base_level(db), 1);
            reset(db);
        });
    }
    // L5 above base_level_size: L4.
    run_managed(opts, |db| {
        create_and_open(db, data, 0);
        create_and_open(db, data, max - 2);
        create_and_open(db, data, max - 1);
        set_size(db, max - 2, base * 2);
        set_size(db, max - 1, base * (mult * 2 + 1));
        assert_eq!(base_level(db), max - 3);
        reset(db);
    });
    // Only L0 has data: the last level.
    run_managed(opts, |db| {
        create_and_open(db, data, 0);
        assert_eq!(base_level(db), max - 1);
    });
    // L5 exactly at base_level_size: L5.
    run_managed(opts, |db| {
        create_and_open(db, data, 0);
        create_and_open(db, data, max - 2);
        create_and_open(db, data, max - 1);
        set_size(db, max - 2, base);
        set_size(db, max - 1, base * 2);
        assert_eq!(base_level(db), max - 2);
        reset(db);
    });
}

#[test]
fn level_targets_stray_levels() {
    let data: &[Kvv] = &[("foo", "bar", 3, 0), ("fooz", "baz", 1, 0)];
    let base = Options::new("").base_level_size;
    let max = Options::new("").max_levels;
    let base_level = |db: &DB| lc(db).level_targets(&db.inner.opt).base_level;
    let reset = |db: &DB| {
        for l in &lc(db).levels {
            let mut s = l.write();
            s.total_size = s.tables.iter().map(|t| t.size()).sum();
        }
    };
    // A stray at L2 clamps the base level to it.
    run_managed(opts, |db| {
        create_and_open(db, data, 0);
        create_and_open(db, data, 2);
        create_and_open(db, data, max - 1);
        set_size(db, 2, base / 4);
        set_size(db, max - 1, base * 100);
        assert_eq!(base_level(db), 2);
        reset(db);
    });
    // A collapsed tree keeps the base at the shallowest non-empty level.
    run_managed(opts, |db| {
        create_and_open(db, data, 0);
        for l in [1, 2, 3, max - 1] {
            create_and_open(db, data, l);
            set_size(db, l, base / 4);
        }
        set_size(db, max - 1, base * 100);
        assert_eq!(base_level(db), 1);
        reset(db);
    });
    // Once the strays are gone the base level recovers.
    run_managed(opts, |db| {
        create_and_open(db, data, 0);
        create_and_open(db, data, max - 1);
        set_size(db, max - 1, base * 100);
        assert_eq!(base_level(db), max - 2);
        reset(db);
    });
}

/// A deleted key stays deleted through compactions (Go's
/// TestDeletedKeyReappears, PR #2278).
#[test]
fn deleted_key_reappears() {
    let dir = tempfile::tempdir().unwrap();
    let open = |compact_on_close: bool| {
        DB::open_managed(
            Options::new(dir.path())
                .with_value_log_file_size(1 << 20)
                .with_num_compactors(0)
                .with_base_level_size(16 << 10)
                .with_base_table_size(8 << 10)
                .with_compression(CompressionType::None)
                .with_value_threshold(1 << 20)
                .with_compact_l0_on_close(compact_on_close),
        )
        .unwrap()
    };
    let pad = vec![b'p'; 20 << 10];
    let foo = vec![b'f'; 2 << 10];

    // An expired pad entry big enough that L6 makes L5 the base level.
    let db = open(true);
    let mut txn = db.new_transaction_at(0, true);
    let mut e = Entry::new(b"pad".to_vec(), pad);
    e.expires_at = 1;
    txn.set_entry(e).unwrap();
    txn.commit_at(10).unwrap();
    db.close().unwrap();

    let db = open(true);
    assert_eq!(lc(&db).level_targets(&db.inner.opt).base_level, 5);
    let mut txn = db.new_transaction_at(0, true);
    txn.set(b"foo".to_vec(), foo).unwrap();
    txn.commit_at(20).unwrap();
    db.close().unwrap();

    // Drop the pad from L6, which empties it.
    let db = open(false);
    db.set_discard_ts(15);
    let mut cd = cdef(&db, 6, 6);
    cd.bot.clear();
    run_cdef(&db, cd).unwrap();
    assert_eq!(lc(&db).levels[6].total_size(), 0);
    db.close().unwrap();

    let db = open(true);
    let mut txn = db.new_transaction_at(0, true);
    txn.delete(b"foo".to_vec()).unwrap();
    txn.commit_at(21).unwrap();
    db.close().unwrap();

    let db = open(false);
    db.set_discard_ts(25);
    if !tables(&db, 6).is_empty() {
        let mut cd = cdef(&db, 6, 6);
        cd.bot.clear();
        run_cdef(&db, cd).unwrap();
    }
    compact(&db, 5, 6);
    let err = db.view(|txn| txn.get(b"foo").map(|_| ())).unwrap_err();
    assert!(matches!(err, Error::KeyNotFound), "{err}");
    db.close().unwrap();
}

/// The flush thread waits while L0 is full and continues once compaction
/// (here: removing tables) makes room.
#[test]
fn l0_stall_and_unstall() {
    let dir = tempfile::tempdir().unwrap();
    let opt = Options::new(dir.path())
        .with_num_compactors(0)
        .with_num_level_zero_tables(1)
        .with_num_level_zero_tables_stall(2);
    let db = DB::open_managed(opt).unwrap();
    let data: &[Kvv] = &[("foo", "bar", 1, 0)];
    create_and_open(&db, data, 0);
    create_and_open(&db, data, 0);

    let (tx, rx) = crossbeam_channel::bounded(1);
    std::thread::scope(|s| {
        s.spawn(|| {
            let t = build_table(&db, |b| {
                b.add(&key_with_ts(b"foo", 2), ValueStruct::default(), 0)
            });
            lc(&db).add_level0_table(&db.inner, t).unwrap();
            tx.send(()).unwrap();
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(300)).is_err(),
            "did not stall"
        );
        let first = tables(&db, 0).remove(0);
        lc(&db).levels[0].delete_tables(&[first]);
        lc(&db).signal_l0_drained();
        rx.recv_timeout(Duration::from_secs(5))
            .expect("did not resume");
    });
    assert_eq!(tables(&db, 0).len(), 2);
    db.close().unwrap();
}

/// Closing does not hang on a flush stalled on a full L0, with compaction
/// disabled (Go's TestL0StallCloseNoHang).
#[test]
fn l0_stall_close_no_hang() {
    let dir = tempfile::tempdir().unwrap();
    let opt = Options::new(dir.path())
        .with_mem_table_size(1 << 15)
        .with_value_log_file_size(1 << 20)
        .with_value_threshold(32)
        .with_num_compactors(0)
        .with_num_level_zero_tables(1)
        .with_num_level_zero_tables_stall(2);
    let db = DB::open(opt.clone()).unwrap();
    let val = vec![b'v'; 512];
    for i in 0..400 {
        db.update(|txn| txn.set(format!("key{i:05}"), val.clone()))
            .unwrap();
    }
    db.close().unwrap();
    // Everything is still there.
    let db = DB::open(opt).unwrap();
    db.view(|txn| {
        for i in 0..400 {
            txn.get(format!("key{i:05}").as_bytes())?;
        }
        Ok(())
    })
    .unwrap();
    db.close().unwrap();
}

/// Background compactors keep L0 small, and the tree stays readable.
#[test]
fn background_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let opt = Options::new(dir.path())
        .with_mem_table_size(1 << 15)
        .with_base_table_size(1 << 13)
        .with_base_level_size(1 << 15)
        .with_value_log_file_size(1 << 20)
        .with_value_threshold(64)
        .with_num_level_zero_tables(2)
        .with_num_level_zero_tables_stall(4)
        .with_compression(CompressionType::None);
    let db = DB::open(opt.clone()).unwrap();
    for round in 0..20u32 {
        for chunk in 0..10u32 {
            db.update(|txn| {
                for i in chunk * 20..(chunk + 1) * 20 {
                    txn.set(format!("key{i:05}"), format!("value-{round}-{i}").repeat(4))?;
                }
                Ok(())
            })
            .unwrap();
        }
    }
    // Wait for compaction to move data below L0.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while db.tables().iter().all(|t| t.level == 0) {
        assert!(std::time::Instant::now() < deadline, "no compaction ran");
        std::thread::sleep(Duration::from_millis(50));
    }
    db.view(|txn| {
        for i in 0..200u32 {
            let v = txn.get(format!("key{i:05}").as_bytes())?.value_copy()?;
            assert_eq!(v, format!("value-19-{i}").repeat(4).into_bytes());
        }
        Ok(())
    })
    .unwrap();
    let levels = db.levels();
    assert_eq!(levels.len(), opt.max_levels);
    assert_eq!(levels.iter().filter(|l| l.is_base_level).count(), 1);
    db.close().unwrap();
}

#[test]
fn key_range_of_tables() {
    run_managed(opts, |db| {
        create_and_open(db, &[("b", "x", 3, 0), ("d", "x", 1, 0)], 1);
        create_and_open(db, &[("a", "x", 2, 0)], 0);
        let mut all = tables(db, 0);
        all.extend(tables(db, 1));
        let kr = KeyRange::of_tables(&all);
        assert_eq!(kr.left, key_with_ts(b"a", u64::MAX));
        assert_eq!(kr.right, key_with_ts(b"d", 0));
    });
}

fn corrupt_opts(dir: &std::path::Path) -> Options {
    opts(dir)
        .with_compression(CompressionType::Snappy)
        .with_num_level_zero_tables(1)
        .with_num_level_zero_tables_stall(20)
}

/// Writes key0000..key0999 as one L0 table of its own.
fn write_l0_table(dir: &std::path::Path, value: &str) {
    let db = DB::open(corrupt_opts(dir)).unwrap();
    let mut wb = db.new_write_batch();
    for i in 0..1000 {
        wb.set(format!("key{i:04}"), format!("{value}-{i:0>60}"))
            .unwrap();
    }
    wb.flush().unwrap();
    db.close().unwrap();
}

/// The L0 table files, oldest first.
fn sst_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "sst"))
        .collect();
    files.sort();
    files
}

/// Zeroes some bytes in the middle of a table, so that a block or two of it
/// do not decompress.
fn corrupt_middle(path: &std::path::Path) {
    let mut bytes = std::fs::read(path).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid..mid + 1000].fill(0);
    std::fs::write(path, bytes).unwrap();
}

fn readable(db: &DB) -> usize {
    db.view(|txn| {
        Ok((0..1000)
            .filter(|i| txn.get(format!("key{i:04}").as_bytes()).is_ok())
            .count())
    })
    .unwrap()
}

/// A compaction that cannot read a block fails and keeps its tables. (Go
/// takes the block for the end of the table, then deletes the table with
/// every readable key after it.)
#[test]
fn compaction_keeps_a_table_with_a_corrupt_block() {
    let dir = tempfile::tempdir().unwrap();
    write_l0_table(dir.path(), "v");
    let files = sst_files(dir.path());
    assert_eq!(files.len(), 1);
    corrupt_middle(&files[0]);

    let db = DB::open(corrupt_opts(dir.path())).unwrap();
    let compact = || lc(&db).do_compact(&db.inner, 0, CompactionPriority::new(0, 1.0));
    let err = compact().unwrap_err();
    assert!(err.to_string().contains(".sst"), "{err}");
    assert_eq!(sst_files(dir.path()), files);
    let n = readable(&db);
    assert!((800..1000).contains(&n), "{n}");
    // The table is set aside now, not tried over and over.
    assert!(!compact().unwrap());

    // Everything else that needs all the keys fails too.
    let err = db.drop_prefix(&[b"key01"]).unwrap_err();
    assert!(err.to_string().contains(".sst"), "{err}");
    let err = db.backup(&mut Vec::new(), 0).unwrap_err();
    assert!(err.to_string().contains(".sst"), "{err}");
    assert_eq!(sst_files(dir.path()), files);
    assert_eq!(readable(&db), n);
    db.close().unwrap();
}

/// Iteration ends at a corrupt block and says so. It does not go on with
/// older versions of the keys that cannot be read.
#[test]
fn iterator_reports_a_corrupt_block() {
    let dir = tempfile::tempdir().unwrap();
    write_l0_table(dir.path(), "old");
    write_l0_table(dir.path(), "new");
    let files = sst_files(dir.path());
    assert_eq!(files.len(), 2);
    corrupt_middle(&files[1]);

    let db = DB::open(corrupt_opts(dir.path())).unwrap();
    for reverse in [false, true] {
        for all_versions in [false, true] {
            db.view(|txn| {
                let mut it = txn.iter(IteratorOptions {
                    reverse,
                    all_versions,
                    ..Default::default()
                });
                let (mut n, mut old) = (0, 0);
                it.rewind();
                while it.valid() {
                    assert!(it.error().is_none());
                    n += 1;
                    old += it.item().value(|v| v.starts_with(b"old") as usize)?;
                    it.next();
                }
                assert!(it.error().is_some());
                assert!(n > 100, "{n}");
                if !all_versions {
                    assert!(n < 1000 && old == 0, "{n} {old}");
                }
                // A range that ends before the corrupt block is fine.
                let mut it = txn.iter(IteratorOptions {
                    prefix: b"key00".to_vec(),
                    ..Default::default()
                });
                let mut n = 0;
                it.rewind();
                while it.valid() {
                    n += 1;
                    it.next();
                }
                assert!(n == 100 && it.error().is_none(), "{n}");
                Ok(())
            })
            .unwrap();
        }
    }
    db.close().unwrap();
}

/// A corrupt L0 table keeps L0 from going down, but the newer tables are
/// still merged with each other, which puts off a write stall.
#[test]
fn l0_compacts_around_a_corrupt_table() {
    let dir = tempfile::tempdir().unwrap();
    for i in 0..5 {
        write_l0_table(dir.path(), &format!("v{i}"));
    }
    let files = sst_files(dir.path());
    assert_eq!(files.len(), 5);
    corrupt_middle(&files[0]);
    // Tables from the last 10 seconds are not merged within L0.
    for f in &files {
        let f = std::fs::File::options().write(true).open(f).unwrap();
        f.set_modified(SystemTime::now() - Duration::from_secs(60))
            .unwrap();
    }

    let db = DB::open(corrupt_opts(dir.path())).unwrap();
    let compact = || lc(&db).do_compact(&db.inner, 0, CompactionPriority::new(0, 1.0));
    assert!(compact().is_err());
    assert_eq!(tables(&db, 0).len(), 5);
    assert!(compact().unwrap());
    assert_eq!(tables(&db, 0).len(), 2);
    assert!(files[0].exists());
    let v = db.view(|txn| txn.get(b"key0500")?.value_copy()).unwrap();
    assert!(v.starts_with(b"v4"));
    db.close().unwrap();
}

/// Below L0, a corrupt table fails the splits that read it. Nothing is
/// discarded then, though other splits worked; and compactions that do not
/// need the table still run.
#[test]
fn compaction_below_l0_with_a_corrupt_table() {
    run_managed(opts, |db| {
        // Six tables in L6 whose values are in value log file 1.
        for i in 0..6u32 {
            let vp = crate::structs::ValuePointer {
                fid: 1,
                len: 100,
                offset: 0,
            }
            .encode();
            let topt = TableOptions {
                block_size: 1024,
                bloom_false_positive: 0.01,
                ..Default::default()
            };
            let mut b = TableBuilder::new(topt.clone());
            for k in 0..200 {
                let vs = ValueStruct {
                    meta: crate::structs::BIT_VALUE_POINTER,
                    value: &vp,
                    ..Default::default()
                };
                b.add(&key_with_ts(format!("t{i}k{k:03}").as_bytes(), 1), vs, 100);
            }
            let mut bytes = b.finish().unwrap().to_vec();
            if i == 5 {
                bytes[..200].fill(0); // in the first block
            }
            let path = new_filename(lc(db).reserve_file_id(), &db.inner.opt.dir);
            std::fs::write(&path, bytes).unwrap();
            add_to_level(db, Table::open(&path, topt).unwrap(), 6);
        }
        // Newer versions of the first and the last key, in L5.
        let top = |db: &DB, keys: &[&str], ts| {
            let t = build_table(db, |b| {
                for k in keys {
                    let vs = ValueStruct {
                        value: b"new",
                        ..Default::default()
                    };
                    b.add(&key_with_ts(k.as_bytes(), ts), vs, 0);
                }
            });
            add_to_level(db, t, 5);
        };
        top(db, &["t0k000", "t5k199"], 5);
        db.set_discard_ts(10);

        let compact = || lc(db).do_compact(&db.inner, -1, CompactionPriority::new(5, 1.0));
        assert!(compact().is_err());
        assert_eq!((tables(db, 5).len(), tables(db, 6).len()), (1, 6));
        assert_eq!(db.inner.vlog.discard_of(1), 0);
        assert!(!compact().unwrap());
        let err = db.flatten(1).unwrap_err();
        assert!(err.to_string().contains("corrupt"), "{err}");

        // Without the first table, one that does not reach the corrupt one.
        lc(db).levels[5].write().tables.clear();
        top(db, &["t0k000", "t0k001"], 6);
        assert!(compact().unwrap());
        assert_eq!(db.inner.vlog.discard_of(1), 200);
        assert_eq!(tables(db, 5).len(), 0);
    });
}

/// Compaction verifies checksums though reads do not by default: it must not
/// write a damaged value again under a new checksum. In L0 and below it.
#[test]
fn compaction_verifies_checksums() {
    for below in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let opt = corrupt_opts(dir.path()).with_compression(CompressionType::None);
        let write = |opt: Options, value: &str| {
            let db = DB::open(opt).unwrap();
            let mut wb = db.new_write_batch();
            for i in 0..1000 {
                wb.set(format!("key{i:04}"), format!("{value}-{i:0>60}"))
                    .unwrap();
            }
            wb.flush().unwrap();
            db.close().unwrap();
        };
        write(opt.clone().with_compact_l0_on_close(below), "first");
        let files = sst_files(dir.path());
        assert_eq!(files.len(), 1);
        let mut bytes = std::fs::read(&files[0]).unwrap();
        let mid = bytes.len() / 2;
        let at = mid
            + bytes[mid..]
                .windows(6)
                .position(|w| w == b"first-")
                .unwrap();
        bytes[at] ^= 1;
        std::fs::write(&files[0], bytes).unwrap();
        if below {
            write(opt.clone(), "second");
        }
        let files = sst_files(dir.path());

        let db = DB::open(opt).unwrap();
        assert_eq!(tables(&db, 0).len(), 1);
        assert_eq!(files.len(), 1 + below as usize);
        // Unverified blocks in the cache do not get around it.
        assert_eq!(readable(&db), 1000);
        let err = lc(&db)
            .do_compact(&db.inner, 0, CompactionPriority::new(0, 1.0))
            .unwrap_err();
        assert!(err.to_string().contains("checksum mismatch"), "{err}");
        assert_eq!(sst_files(dir.path()), files);
        assert_eq!(readable(&db), 1000);
        db.close().unwrap();
    }
}

/// Writes `puts` and `deletes` as one L0 table and closes the DB.
fn write_l0(opt: Options, puts: &[(&str, &str)], deletes: &[&str]) {
    let db = DB::open(opt).unwrap();
    db.update(|txn| {
        for (k, v) in puts {
            txn.set(*k, *v)?;
        }
        for k in deletes {
            txn.delete(*k)?;
        }
        Ok(())
    })
    .unwrap();
    db.close().unwrap();
}

/// Makes every table look old enough to be merged within L0.
fn age_tables(dir: &std::path::Path) {
    for f in sst_files(dir) {
        let f = std::fs::File::options().write(true).open(f).unwrap();
        f.set_modified(SystemTime::now() - Duration::from_secs(60))
            .unwrap();
    }
}

/// The first five bytes of a value, `None` if the key is not found.
fn get5(db: &DB, k: &str) -> Option<String> {
    db.view(|txn| match txn.get(k.as_bytes()) {
        Ok(item) => Ok(Some(item.value(|v| {
            String::from_utf8_lossy(&v[..v.len().min(5)]).into_owned()
        })?)),
        Err(Error::KeyNotFound) => Ok(None),
        Err(e) => Err(e),
    })
    .unwrap()
}

/// Merging L0 tables around a corrupt one keeps the deletes that hide keys
/// in it.
#[test]
fn l0_compaction_around_a_corrupt_table_keeps_deletes() {
    let dir = tempfile::tempdir().unwrap();
    write_l0_table(dir.path(), "old00");
    let opt = corrupt_opts(dir.path());
    write_l0(opt.clone(), &[], &["key0010"]);
    // (Tables that do not overlap the corrupt one would go down.)
    for i in 0..4 {
        write_l0(opt.clone(), &[(&format!("key001{i}x"), "x")], &[]);
    }
    corrupt_middle(&sst_files(dir.path())[0]);
    age_tables(dir.path());

    let db = DB::open(opt).unwrap();
    let compact = || lc(&db).do_compact(&db.inner, 0, CompactionPriority::new(0, 1.0));
    assert_eq!(get5(&db, "key0010"), None);
    assert!(compact().is_err());
    assert!(compact().unwrap());
    assert_eq!(tables(&db, 0).len(), 2);
    assert_eq!(get5(&db, "key0010"), None, "a deleted key is back");
    assert_eq!(get5(&db, "key0011").as_deref(), Some("old00"));
    db.close().unwrap();
}

/// The oldest data may be in an upper level: after a reopen, L0 is in the
/// order of the table ids, and a merged table has a high one. A delete that
/// went down before it must stay until it is gone. Other deletes may go.
#[test]
fn compaction_keeps_deletes_of_keys_in_upper_levels() {
    // The delete goes from L5 to L6, or is rewritten in L6.
    for (this, upper) in [(5, 0), (5, 4), (6, 0), (6, 5)] {
        run_managed(opts, |db| {
            create_and_open(db, &[("a", "x", 1, 0), ("k", "old", 2, 0)], upper);
            create_and_open(db, &[("b", "", 9, D), ("k", "", 10, D)], this);
            db.set_discard_ts(20);
            let mut cd = cdef(db, this, 6);
            if this == 6 {
                cd.bot.clear();
            }
            lc(db)
                .run_compact_def(&db.inner, -1, this, &mut cd)
                .unwrap();
            let got = db.view(|txn| txn.get(b"k").map(|_| ()));
            assert!(matches!(got, Err(Error::KeyNotFound)), "{this} {upper}");
            let left: u32 = tables(db, 6).iter().map(|t| t.key_count()).sum();
            assert_eq!(left, 1, "{this} {upper}: b is in no other table");
        });
    }
}

/// A table that cannot be opened fails `DB::open`, unless it is to be skipped:
/// without it, old values and deleted keys would show.
#[test]
fn open_with_a_corrupt_table() {
    type Damage = fn(&mut Vec<u8>);
    let damages: [(&str, Damage); 5] = [
        // The index ends right before its length, checksum and the checksum's
        // length.
        ("index", |b| {
            let be = |b: &[u8], at: usize| u32::from_be_bytes(b[at..at + 4].try_into().unwrap());
            let sum = b.len() - 4 - be(b, b.len() - 4) as usize;
            let index = sum - 4 - be(b, sum - 4) as usize;
            b[index + 10] ^= 1;
        }),
        ("footer", |b| {
            b.iter_mut().rev().take(4).for_each(|x| *x = 0xff)
        }),
        // The block starts with "a". Its last key is "b".
        ("last key", |b| {
            let at = b.iter().position(|&x| x == b'b').unwrap();
            b[at] = b'z';
        }),
        ("cut", |b| b.truncate(b.len() / 2)),
        ("empty", |b| b.clear()),
    ];
    for (what, damage) in damages {
        let dir = tempfile::tempdir().unwrap();
        let opt = opts(dir.path()).with_compression(CompressionType::None);
        write_l0(
            opt.clone(),
            &[("a", "old"), ("b", "old"), ("c", "old")],
            &[],
        );
        write_l0(opt.clone(), &[("a", "new")], &["b"]);
        let path = &sst_files(dir.path())[1];
        let good = std::fs::read(path).unwrap();
        let mut bad = good.clone();
        damage(&mut bad);
        std::fs::write(path, &bad).unwrap();

        for read_only in [false, true] {
            let err = DB::open(opt.clone().with_read_only(read_only)).err();
            let err = err.unwrap_or_else(|| panic!("{what}: opened")).to_string();
            assert!(err.contains("skip_corrupt_tables"), "{what}: {err}");
            assert!(err.contains("000002.sst"), "{what}: {err}");
        }
        let skip = opt.clone().with_skip_corrupt_tables(true);
        let err = DB::open(skip.clone()).err().unwrap();
        assert!(matches!(err, Error::InvalidOptions(_)), "{what}: {err}");
        let db = DB::open(skip.with_read_only(true)).unwrap();
        for k in ["a", "b", "c"] {
            assert_eq!(get5(&db, k).as_deref(), Some("old"), "{what}: {k}");
        }
        db.close().unwrap();
        // Skipping kept the file, and did not forget the table.
        assert_eq!(std::fs::read(path).unwrap(), bad, "{what}");
        assert!(DB::open(opt.clone()).is_err(), "{what}");
        std::fs::write(path, good).unwrap();
        let db = DB::open(opt).unwrap();
        for (k, v) in [("a", Some("new")), ("b", None), ("c", Some("old"))] {
            assert_eq!(get5(&db, k).as_deref(), v, "{what}: {k}");
        }
        db.close().unwrap();
    }
}

/// An I/O error is not corruption: the table may be fine.
#[cfg(unix)]
#[test]
fn unreadable_tables_are_not_skipped() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let opt = opts(dir.path());
    write_l0(opt.clone(), &[("a", "x")], &[]);
    let path = &sst_files(dir.path())[0];
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::File::open(path).is_ok() {
        return; // root
    }
    let opt = opt.with_read_only(true).with_skip_corrupt_tables(true);
    let err = DB::open(opt).err().unwrap();
    assert!(matches!(err.root(), Error::Io(_)), "{err}");
}

/// What the docs of `skip_corrupt_tables` say to do after a crash: a normal
/// open fails, but repairs the logs, and then a read-only one works.
#[test]
fn skip_corrupt_tables_after_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    write_l0(opts(dir.path()), &[("a", "x")], &[]);
    let db = DB::open(opts(dir.path())).unwrap();
    db.update(|txn| txn.set("b", "wal")).unwrap();
    let crashed = tempfile::tempdir().unwrap();
    for e in std::fs::read_dir(dir.path()).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), crashed.path().join(e.file_name())).unwrap();
    }
    db.close().unwrap();
    std::fs::write(&sst_files(crashed.path())[0], "bad").unwrap();

    let opt = opts(crashed.path());
    let skip = opt
        .clone()
        .with_read_only(true)
        .with_skip_corrupt_tables(true);
    let err = DB::open(skip.clone()).err().unwrap();
    assert!(matches!(err.root(), Error::TruncateNeeded), "{err}");
    let err = DB::open(opt).err().unwrap();
    assert!(err.to_string().contains("skip_corrupt_tables"), "{err}");
    let db = DB::open(skip).unwrap();
    assert_eq!(get5(&db, "a"), None);
    assert_eq!(get5(&db, "b").as_deref(), Some("wal"));
    db.close().unwrap();
}

/// A damaged WAL after a crash: the DB does not open without the commits after
/// the damage, unless told to.
#[test]
fn damaged_wal_after_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let db = DB::open(opts(dir.path())).unwrap();
    for k in ["a", "b", "c"] {
        db.update(|txn| txn.set(k, format!("val-{k}"))).unwrap();
    }
    let crashed = tempfile::tempdir().unwrap();
    for e in std::fs::read_dir(dir.path()).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), crashed.path().join(e.file_name())).unwrap();
    }
    db.close().unwrap();

    let wal = crate::memtable::mem_file_path(crashed.path(), 1);
    let good = std::fs::read(&wal).unwrap();
    let at = good.windows(5).position(|w| w == b"val-b").unwrap();
    let mut bad = good.clone();
    bad[at] ^= 1;
    std::fs::write(&wal, &bad).unwrap();
    let opt = opts(crashed.path());
    for _ in 0..2 {
        let err = DB::open(opt.clone()).err().unwrap();
        assert!(matches!(err.root(), Error::Corruption(_)), "{err}");
        assert!(std::fs::read(&wal).unwrap() == bad);
    }
    // The failed opens did no harm: with the WAL repaired, all is there.
    let copy = tempfile::tempdir().unwrap();
    for e in std::fs::read_dir(crashed.path()).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), copy.path().join(e.file_name())).unwrap();
    }
    std::fs::write(crate::memtable::mem_file_path(copy.path(), 1), &good).unwrap();
    let db = DB::open(opts(copy.path())).unwrap();
    for k in ["a", "b", "c"] {
        assert_eq!(get5(&db, k), Some(format!("val-{k}")));
    }
    db.close().unwrap();

    let db = DB::open(opt.clone().with_truncate_corrupt_wal(true)).unwrap();
    assert_eq!(get5(&db, "a").as_deref(), Some("val-a"));
    assert_eq!((get5(&db, "b"), get5(&db, "c")), (None, None));
    db.update(|txn| txn.set("d", "new")).unwrap();
    db.close().unwrap();
    let db = DB::open(opt).unwrap();
    assert_eq!(get5(&db, "d").as_deref(), Some("new"));
    db.close().unwrap();
}

/// L0 tables that do not overlap a corrupt one go down past it.
#[test]
fn l0_tables_beside_a_corrupt_one_go_down() {
    let dir = tempfile::tempdir().unwrap();
    let opt = corrupt_opts(dir.path());
    write_l0_table(dir.path(), "v");
    write_l0(opt.clone(), &[("a", "1")], &[]);
    write_l0(opt.clone(), &[("key0001", "new"), ("m", "1")], &[]);
    write_l0(opt.clone(), &[("a", "2"), ("b", "2")], &[]);
    // Overlaps the second newest, which stays.
    write_l0(opt.clone(), &[("m", "2")], &[]);
    corrupt_middle(&sst_files(dir.path())[0]);
    let db = DB::open(opt).unwrap();
    let compact = || lc(&db).do_compact(&db.inner, -1, CompactionPriority::new(0, 1.0));
    assert!(compact().is_err());
    assert!(compact().unwrap());
    assert!(!compact().unwrap());
    assert_eq!(tables(&db, 0).len(), 3);
    for (k, v) in [("a", "2"), ("b", "2"), ("m", "2"), ("key0001", "new")] {
        assert_eq!(get5(&db, k).as_deref(), Some(v));
    }
    db.close().unwrap();
}

/// Tables that hold only the prefix can be dropped wherever they are
/// corrupt.
#[test]
fn drop_prefix_of_a_corrupt_table() {
    for middle in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        write_l0_table(dir.path(), "v");
        let path = &sst_files(dir.path())[0];
        if middle {
            corrupt_middle(path);
        } else {
            let mut bytes = std::fs::read(path).unwrap();
            bytes[..200].fill(0);
            std::fs::write(path, bytes).unwrap();
        }
        let db = DB::open(corrupt_opts(dir.path())).unwrap();
        db.drop_prefix(&[b"key"]).unwrap();
        assert_eq!(db.tables().len(), 0, "{middle}");
        assert_eq!(readable(&db), 0);
        db.close().unwrap();
    }
}

/// Dropping a whole L0 table counts its values for value log GC.
#[test]
fn drop_prefix_updates_discard_stats() {
    let dir = tempfile::tempdir().unwrap();
    let opt = opts(dir.path()).with_value_threshold(1024);
    let value = "v".repeat(5000);
    write_l0(opt.clone(), &[("key1", &value), ("key2", &value)], &[]);
    let db = DB::open(opt).unwrap();
    db.drop_prefix(&[b"key"]).unwrap();
    assert_eq!(db.tables().len(), 0);
    assert!(db.inner.vlog.discard_of(1) > 10_000);
    db.close().unwrap();
}

/// Wherever the corrupt table is, L0 shrinks: the tables older than it go
/// down, the newer ones are merged.
#[test]
fn l0_compacts_on_both_sides_of_a_corrupt_table() {
    for at in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..10 {
            write_l0_table(dir.path(), &format!("val{i}"));
        }
        let corrupt = sst_files(dir.path())[at].clone();
        corrupt_middle(&corrupt);
        age_tables(dir.path());
        let db = DB::open(corrupt_opts(dir.path())).unwrap();
        let before = readable(&db);
        for _ in 0..5 {
            let p = CompactionPriority::new(0, 1.0);
            let _ = lc(&db).do_compact(&db.inner, 0, p);
        }
        assert_eq!(tables(&db, 0).len(), 2, "corrupt table at {at}");
        assert!(corrupt.exists());
        assert_eq!(readable(&db), before);
        assert_eq!(get5(&db, "key0001").as_deref(), Some("val9-"));
        db.close().unwrap();
    }
}

/// Last-level compactions pass over corrupt tables, as the one to rewrite
/// and as its neighbours.
#[test]
fn max_level_compaction_passes_over_corrupt_tables() {
    run_managed(opts, |db| {
        let mut corrupt = Vec::new();
        for prefix in 1..5 {
            let t = stale_table(db, prefix);
            if prefix % 2 == 1 {
                t.mark_corrupt(&Error::Eof);
                corrupt.push(t.id());
            }
            add_to_level(db, t, 6);
        }
        db.set_discard_ts(1 << 30);
        let compact = || {
            let mut t = lc(db).level_targets(&db.inner.opt);
            t.file_sz[6] = 1 << 30;
            let mut p = CompactionPriority::new(6, 0.0);
            p.t = Some(t);
            lc(db).do_compact(&db.inner, -1, p).unwrap()
        };
        assert!(compact());
        assert!(compact());
        assert!(!compact());
        let left: Vec<u64> = tables(db, 6).iter().map(|t| t.id()).collect();
        assert!(corrupt.iter().all(|id| left.contains(id)), "{left:?}");
    });
}

/// A `drop_prefix` that fails does not bring back older versions. It does
/// not need to read a table that only holds the prefix.
#[test]
fn drop_prefix_with_a_corrupt_table() {
    let dir = tempfile::tempdir().unwrap();
    write_l0_table(dir.path(), "old00");
    corrupt_middle(&sst_files(dir.path())[0]);
    let db = DB::open(corrupt_opts(dir.path())).unwrap();
    db.update(|txn| {
        txn.set("key0010", "new00")?;
        txn.delete("key0011")
    })
    .unwrap();
    assert!(db.drop_prefix(&[b"key001"]).is_err());
    assert_eq!(get5(&db, "key0010").as_deref(), Some("new00"));
    assert_eq!(get5(&db, "key0011"), None);

    // Whether there is such a key cannot be told.
    let bad = (0..1000)
        .map(|i| format!("key{i:04}"))
        .find(|k| db.view(|txn| txn.get(k.as_bytes()).map(|_| ())).is_err() && k != "key0011")
        .unwrap();
    assert!(db.drop_prefix(&[bad.as_bytes()]).is_err());
    assert!(contains_prefix(&tables(&db, 0)[0], bad.as_bytes()));
    assert!(!contains_prefix(&tables(&db, 0)[0], b"key0010x"));

    db.update(|txn| txn.set("other", "x")).unwrap();
    db.drop_prefix(&[b"key"]).unwrap();
    assert_eq!(get5(&db, "other").as_deref(), Some("x"));
    db.view(|txn| {
        let mut it = txn.iter(IteratorOptions::default());
        it.rewind();
        assert_eq!(it.item().key(), b"other");
        it.next();
        assert!(!it.valid() && it.error().is_none());
        Ok(())
    })
    .unwrap();
    db.close().unwrap();
}

/// Zeroes the trailer of the uncompressed block with the 900-byte value
/// `v`, up to the next block, which starts with the key `next`.
fn corrupt_block(path: &std::path::Path, v: u8, next: &[u8]) {
    let mut bytes = std::fs::read(path).unwrap();
    let find = |from: usize, what: &[u8]| {
        from + bytes[from..]
            .windows(what.len())
            .position(|w| w == what)
            .unwrap()
    };
    let start = find(0, &[v; 900]) + 900;
    let end = find(start, next) - 4; // the entry header
    assert!((10..40).contains(&(end - start)), "{start} {end}");
    bytes[start..end].fill(0);
    std::fs::write(path, bytes).unwrap();
}

/// Options that put every 900-byte value in a block of its own.
fn block_per_key_opts(dir: &std::path::Path) -> Options {
    corrupt_opts(dir)
        .with_compression(CompressionType::None)
        .with_block_size(1024)
        .with_num_versions_to_keep(10)
        // No bloom filters: reads look at the blocks.
        .with_bloom_false_positive(0.0)
}

/// What was read completely is not an error because the block after it is
/// corrupt.
#[test]
fn no_error_past_what_was_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    let opt = block_per_key_opts(dir.path());
    write_l0(opt.clone(), &[("k2", "first")], &[]);
    let values: Vec<String> = ["a", "b", "c", "d", "e"].map(|v| v.repeat(900)).into();
    let keys = ["k1", "k2", "k3", "k4", "k5"];
    let puts: Vec<(&str, &str)> = keys
        .into_iter()
        .zip(values.iter().map(|v| v.as_str()))
        .collect();
    write_l0(opt.clone(), &puts, &[]);
    corrupt_block(&sst_files(dir.path())[1], b'c', b"k4"); // k3's

    let db = DB::open(opt).unwrap();
    db.view(|txn| {
        // Both tables' versions, though the newer table fails right after.
        let mut it = txn.key_iter(b"k2", IteratorOptions::default());
        let mut n = 0;
        it.rewind();
        while it.valid() {
            n += 1;
            it.next();
        }
        assert!(n == 2 && it.error().is_none(), "{n} {:?}", it.error());

        for (key, bad) in [("k2", false), ("k3", true), ("k4", false)] {
            let mut it = txn.key_iter(key.as_bytes(), IteratorOptions::default());
            it.rewind();
            while it.valid() {
                it.next();
            }
            assert_eq!(it.error().is_some(), bad, "{key}");
        }
        // Before, at and after the corrupt block.
        let reverse = IteratorOptions {
            reverse: true,
            ..Default::default()
        };
        for (seek, want) in [("k0", None), ("k25", Some("k2")), ("k55", Some("k5"))] {
            let mut it = txn.iter(reverse.clone());
            it.seek(seek.as_bytes());
            let got = it.valid().then(|| it.item().key().to_vec());
            assert_eq!(got.as_deref(), want.map(str::as_bytes), "{seek}");
            assert!(it.error().is_none(), "{seek}");
        }
        // The corrupt block may end with a newer version of k4.
        for seek in ["k35", "k45"] {
            let mut it = txn.iter(reverse.clone());
            it.seek(seek.as_bytes());
            assert!(!it.valid() && it.error().is_some(), "{seek}");
        }

        assert!(matches!(txn.get(b"k25"), Err(Error::KeyNotFound)));
        assert!(!matches!(txn.get(b"k3"), Ok(_) | Err(Error::KeyNotFound)));
        Ok(())
    })
    .unwrap();

    let merge = |key: &str| {
        let f = |old: &[u8], new: &[u8]| [old, new].concat();
        let m = db.get_merge_operator(key, f, Duration::from_secs(100));
        let res = m.get();
        m.stop();
        res
    };
    assert_eq!(merge("k2").unwrap().len(), 905);
    let err = merge("k3").unwrap_err();
    assert!(err.to_string().contains(".sst"), "{err}");
    db.close().unwrap();
}

/// Going backwards, a key's versions come oldest first. If the newest cannot
/// be read, the older ones are not the key's value.
#[test]
fn reverse_iteration_needs_the_newest_version() {
    let dir = tempfile::tempdir().unwrap();
    let opt = block_per_key_opts(dir.path());
    let db = DB::open(opt.clone()).unwrap();
    for v in ["1", "2", "3"] {
        db.update(|txn| txn.set("kk", v.repeat(900))).unwrap();
    }
    db.update(|txn| txn.set("kz", "z".repeat(900))).unwrap();
    db.close().unwrap();
    corrupt_block(&sst_files(dir.path())[0], b'3', b"kk");

    let db = DB::open(opt).unwrap();
    db.view(|txn| {
        let mut it = txn.iter(IteratorOptions {
            reverse: true,
            ..Default::default()
        });
        it.rewind();
        assert_eq!(it.item().key(), b"kz");
        it.next();
        assert!(!it.valid(), "an old version of {:?}", it.item().key());
        assert!(it.error().is_some());
        Ok(())
    })
    .unwrap();
    db.close().unwrap();
}

/// If the banned namespaces cannot be read, only a read-only open goes on.
#[test]
fn open_with_unreadable_banned_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let opt = corrupt_opts(dir.path()).with_namespace_offset(Some(0));
    let db = DB::open(opt.clone()).unwrap();
    let mut wb = db.new_write_batch();
    // Around "!badger!".
    for ns in [0x20u64 << 56, 0x22 << 56] {
        for i in 0..1000u32 {
            let key = [&ns.to_be_bytes()[..], &i.to_be_bytes()].concat();
            wb.set(key, format!("{i:0>60}")).unwrap();
        }
    }
    wb.flush().unwrap();
    db.close().unwrap();
    let path = &sst_files(dir.path())[0];
    let mut bytes = std::fs::read(path).unwrap();
    let n = bytes.len();
    bytes[n * 3 / 10..n * 6 / 10].fill(0);
    std::fs::write(path, bytes).unwrap();

    let err = DB::open(opt.clone()).map(|_| ()).unwrap_err();
    assert!(err.to_string().contains("read-only"), "{err}");
    let db = DB::open(opt.with_read_only(true)).unwrap();
    let key = [&(0x20u64 << 56).to_be_bytes()[..], &7u32.to_be_bytes()].concat();
    db.view(|txn| txn.get(&key).map(|_| ())).unwrap();
    db.close().unwrap();
}

/// Random writes, reopens, compactions, dropped prefixes and damaged blocks
/// against a model. Every read is right or fails; none is silently wrong.
mod damage {
    use std::collections::BTreeMap;

    use super::*;

    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 20) as usize % n
        }
    }

    type Model = BTreeMap<String, String>;

    fn options(dir: &std::path::Path) -> Options {
        opts(dir)
            .with_mem_table_size(1 << 20)
            .with_value_threshold(1 << 10)
            .with_block_size(128)
            .with_compression(CompressionType::None)
            .with_num_level_zero_tables_stall(1000)
            // Damage must not pass for data.
            .with_checksum_verification_mode(crate::options::ChecksumVerificationMode::OnBlockRead)
    }

    /// Reads everything in every way. Errors are fine if `damaged`.
    fn check(db: &DB, model: &Model, damaged: bool, what: &str) {
        db.view(|txn| {
            for i in 0..KEYS {
                let k = key(i);
                match txn.get(k.as_bytes()).and_then(|item| item.value_copy()) {
                    Ok(v) => assert_eq!(
                        Some(v.as_slice()),
                        model.get(&k).map(|v| v.as_bytes()),
                        "{what}: {k}"
                    ),
                    Err(Error::KeyNotFound) => assert_eq!(None, model.get(&k), "{what}: {k}"),
                    Err(e) => assert!(damaged, "{what}: {k}: {e}"),
                }
            }
            for (reverse, prefix) in [(false, ""), (true, ""), (false, "k1"), (false, "k17")] {
                let mut want: Vec<_> = model
                    .iter()
                    .filter(|(k, _)| k.starts_with(prefix))
                    .collect();
                if reverse {
                    want.reverse();
                }
                let mut it = txn.iter(IteratorOptions {
                    reverse,
                    prefix: prefix.into(),
                    prefetch_size: 3,
                    ..Default::default()
                });
                let mut n = 0;
                it.rewind();
                while it.valid() {
                    let got = (it.item().key().to_vec(), it.item().value_copy()?);
                    let want = want
                        .get(n)
                        .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()));
                    assert_eq!(Some(got), want, "{what}: scan {reverse} {prefix} at {n}");
                    n += 1;
                    it.next();
                }
                match it.error() {
                    None => assert_eq!(
                        n,
                        want.len(),
                        "{what}: scan {reverse} {prefix} is incomplete"
                    ),
                    Some(e) => assert!(damaged, "{what}: {e}"),
                }
            }
            Ok(())
        })
        .unwrap();
    }

    const KEYS: usize = 30;

    fn key(i: usize) -> String {
        format!("k{i:02}")
    }

    /// Compacts a random level (as far as it can be).
    fn compact(db: &DB, r: &mut Rng) -> Result<()> {
        let filled: Vec<usize> = (0..7).filter(|&l| !tables(db, l).is_empty()).collect();
        let Some(&level) = filled.get(r.below(filled.len().max(1))) else {
            return Ok(());
        };
        if level == 6 {
            let mut cd = cdef(db, 6, 6);
            cd.top = vec![cd.top[r.below(cd.top.len())].clone()];
            cd.bot.clear();
            return lc(db).run_compact_def(&db.inner, -1, 6, &mut cd);
        }
        let mut t = lc(db).level_targets(&db.inner.opt);
        t.base_level = filled.iter().copied().find(|&l| l > 0).unwrap_or(5).min(5);
        t.file_sz = vec![1 << 20; 7];
        let mut p = CompactionPriority::new(level, 1.0);
        p.t = Some(t);
        if r.below(2) == 0 {
            p.adjusted = 0.5; // L0 to L0
        }
        lc(db).do_compact(&db.inner, 0, p).map(|_| ())
    }

    fn run(seed: u64, damage: bool) {
        let mut r = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let dir = tempfile::tempdir().unwrap();
        let mut db = DB::open(options(dir.path())).unwrap();
        let mut model = Model::new();
        let mut damaged = false;
        for step in 0..50 {
            let what = format!("seed {seed} damage {damage} step {step}");
            match r.below(20) {
                0..8 => {
                    // A table with a few keys close to each other.
                    let base = r.below(KEYS);
                    db.update(|txn| {
                        for _ in 0..1 + r.below(5) {
                            let k = key((base + r.below(8)) % KEYS);
                            if r.below(5) < 2 {
                                txn.delete(k.as_str())?;
                                model.remove(&k);
                            } else {
                                let v = format!("{step}-{}", "v".repeat(r.below(60)));
                                txn.set(k.as_str(), v.as_str())?;
                                model.insert(k, v);
                            }
                        }
                        Ok(())
                    })
                    .unwrap();
                    db.close().unwrap();
                    // The newest table is often too recent for L0 to L0.
                    let files = sst_files(dir.path());
                    let old = files.len() - r.below(2).min(files.len());
                    for f in &files[..old] {
                        let f = std::fs::File::options().write(true).open(f).unwrap();
                        f.set_modified(SystemTime::now() - Duration::from_secs(60))
                            .unwrap();
                    }
                    let mut undo = None;
                    if damage && !files.is_empty() && r.below(6) == 0 {
                        let f = &files[r.below(files.len())];
                        let good = std::fs::read(f).unwrap();
                        let mut bad = good.clone();
                        bad[r.below(good.len() / 2)] ^= 0x55;
                        std::fs::write(f, bad).unwrap();
                        undo = Some((f, good));
                    }
                    // With damage to the index, or to the last block, the DB
                    // may not open. This test is about the other blocks.
                    let opened = DB::open(options(dir.path()));
                    db = match (opened, undo) {
                        (Ok(db), Some(_)) => {
                            assert_eq!(db.tables().len(), files.len(), "{what}");
                            damaged = true;
                            db
                        }
                        (opened, Some((f, good))) => {
                            drop(opened);
                            std::fs::write(f, good).unwrap();
                            DB::open(options(dir.path())).unwrap()
                        }
                        (opened, None) => opened.unwrap_or_else(|e| panic!("{what}: {e}")),
                    };
                }
                8..19 => {
                    if let Err(e) = compact(&db, &mut r) {
                        assert!(damaged, "{what}: {e}");
                    }
                }
                _ => {
                    let prefix = format!("k{}", r.below(3));
                    let res = db.drop_prefix(&[prefix.as_bytes()]);
                    if let Err(e) = res {
                        assert!(damaged, "{what}: {e}");
                        // Some keys may be gone, the others are as before.
                        for i in 0..KEYS {
                            let k = key(i);
                            let got = db.view(|txn| txn.get(k.as_bytes()).map(|_| ()));
                            if k.starts_with(&prefix) && matches!(got, Err(Error::KeyNotFound)) {
                                model.remove(&k);
                            } else if k.starts_with(&prefix) && got.is_err() {
                                return; // cannot tell
                            }
                        }
                    } else {
                        model.retain(|k, _| !k.starts_with(&prefix));
                    }
                }
            }
            check(&db, &model, damaged, &what);
        }
        db.close().unwrap();
    }

    #[test]
    fn reads_are_right_or_fail() {
        // More seeds: BADGER_DAMAGE_SEEDS=2000 cargo test --release ...
        let seeds = std::env::var("BADGER_DAMAGE_SEEDS").map_or(24, |s| s.parse().unwrap());
        let next = std::sync::atomic::AtomicU64::new(0);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    loop {
                        let seed = next.fetch_add(1, Ordering::Relaxed);
                        if seed >= seeds {
                            return;
                        }
                        run(seed, seed.is_multiple_of(2));
                    }
                });
            }
        });
    }
}
