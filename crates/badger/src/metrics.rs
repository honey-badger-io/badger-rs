//! Metrics, under Go Badger's names. Port of Go's `y/metrics.go`.
//!
//! With the `metrics` cargo feature, the crate reports through the
//! [`metrics`](https://docs.rs/metrics) facade: the application installs a
//! recorder (a Prometheus exporter, say) to see them. Without the feature
//! (the default) every function here is empty. [`Options::metrics_enabled`]
//! turns them off per DB.
//!
//! [`Options::metrics_enabled`]: crate::Options::metrics_enabled
//!
//! | Name | Kind | Counts |
//! |---|---|---|
//! | `badger_get_num_user` | counter | key lookups |
//! | `badger_get_with_result_num_user` | counter | lookups that found a value |
//! | `badger_iterator_num_user` | counter | iterators created |
//! | `badger_put_num_user` | counter | entries written |
//! | `badger_write_bytes_user` | counter | bytes written |
//! | `badger_get_num_memtable` | counter | memtables searched |
//! | `badger_get_num_lsm{key="l<n>"}` | counter | tables searched |
//! | `badger_hit_num_lsm_bloom_filter{key="l<n>"}` | counter | tables a bloom filter ruled out |
//! | `badger_hit_num_lsm_bloom_filter{key="DoesNotHave_ALL"}` | counter | bloom filter checks |
//! | `badger_hit_num_lsm_bloom_filter{key="DoesNotHave_HIT"}` | counter | of those, keys ruled out |
//! | `badger_read_bytes_lsm` | counter | value bytes read from tables |
//! | `badger_write_bytes_l0` | counter | bytes written to memtables |
//! | `badger_write_bytes_compaction{key="l<n>"}` | counter | table bytes compaction wrote |
//! | `badger_compaction_current_num_lsm` | gauge | tables being compacted |
//! | `badger_read_num_vlog`, `badger_read_bytes_vlog` | counter | value log reads |
//! | `badger_write_num_vlog`, `badger_write_bytes_vlog` | counter | value log writes |
//! | `badger_write_pending_num_memtable{key="<dir>"}` | gauge | requests being written |
//! | `badger_size_bytes_lsm{key="<dir>"}` | gauge | size of the tables, each minute |
//! | `badger_size_bytes_vlog{key="<value dir>"}` | gauge | size of the value log, each minute |
//!
//! As in Go, the totals without a `key` add up every DB in the process. The
//! `key` label is the key of Go's `expvar.Map`.

pub(crate) const GETS: &str = "badger_get_num_user";
pub(crate) const GETS_WITH_RESULTS: &str = "badger_get_with_result_num_user";
pub(crate) const ITERATORS: &str = "badger_iterator_num_user";
pub(crate) const PUTS: &str = "badger_put_num_user";
pub(crate) const BYTES_WRITTEN_USER: &str = "badger_write_bytes_user";
pub(crate) const MEMTABLE_GETS: &str = "badger_get_num_memtable";
pub(crate) const LSM_GETS: &str = "badger_get_num_lsm";
pub(crate) const BLOOM_HITS: &str = "badger_hit_num_lsm_bloom_filter";
pub(crate) const BYTES_READ_LSM: &str = "badger_read_bytes_lsm";
pub(crate) const BYTES_WRITTEN_L0: &str = "badger_write_bytes_l0";
pub(crate) const BYTES_COMPACTED: &str = "badger_write_bytes_compaction";
pub(crate) const COMPACTION_TABLES: &str = "badger_compaction_current_num_lsm";
pub(crate) const VLOG_READS: &str = "badger_read_num_vlog";
pub(crate) const BYTES_READ_VLOG: &str = "badger_read_bytes_vlog";
pub(crate) const VLOG_WRITES: &str = "badger_write_num_vlog";
pub(crate) const BYTES_WRITTEN_VLOG: &str = "badger_write_bytes_vlog";
pub(crate) const PENDING_WRITES: &str = "badger_write_pending_num_memtable";
#[cfg(feature = "metrics")]
const LSM_SIZE: &str = "badger_size_bytes_lsm";
#[cfg(feature = "metrics")]
const VLOG_SIZE: &str = "badger_size_bytes_vlog";

pub(crate) use imp::*;

#[cfg(feature = "metrics")]
mod imp {
    use std::borrow::Cow;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::thread::JoinHandle;
    use std::time::Duration;

    use crossbeam_channel::{RecvTimeoutError, Sender};
    use metrics::{counter, gauge};

    use super::{COMPACTION_TABLES, LSM_SIZE, VLOG_SIZE};
    use crate::error::Result;
    use crate::options::Options;

    pub(crate) fn add(enabled: bool, name: &'static str, n: u64) {
        if enabled {
            counter!(name).increment(n);
        }
    }

    /// Adds to the counter of one key of Go's `expvar.Map`.
    pub(crate) fn add_key(enabled: bool, name: &'static str, key: &'static str, n: u64) {
        if enabled {
            counter!(name, "key" => key).increment(n);
        }
    }

    /// Adds to the counter of a level.
    pub(crate) fn add_level(enabled: bool, name: &'static str, level: usize, n: u64) {
        if enabled {
            const NAMES: [&str; 7] = ["l0", "l1", "l2", "l3", "l4", "l5", "l6"];
            let key = match NAMES.get(level) {
                Some(&l) => Cow::Borrowed(l),
                None => Cow::Owned(format!("l{level}")),
            };
            counter!(name, "key" => key).increment(n);
        }
    }

    /// Sets the gauge of a directory.
    pub(crate) fn set_dir(enabled: bool, name: &'static str, dir: &Path, n: u64) {
        if enabled {
            gauge!(name, "key" => dir.display().to_string()).set(n as f64);
        }
    }

    /// Counts tables as being compacted until dropped.
    pub(crate) struct CompactingTables(Option<f64>);

    impl CompactingTables {
        pub fn new(enabled: bool, tables: usize) -> Self {
            let n = enabled.then_some(tables as f64);
            if let Some(n) = n {
                gauge!(COMPACTION_TABLES).increment(n);
            }
            CompactingTables(n)
        }
    }

    impl Drop for CompactingTables {
        fn drop(&mut self) {
            if let Some(n) = self.0 {
                gauge!(COMPACTION_TABLES).decrement(n);
            }
        }
    }

    /// A thread that reports the size of the DB's files when it starts and
    /// then every minute (Go's `updateSize`). Dropping this stops it.
    pub(crate) struct SizeReporter(Option<(Sender<()>, JoinHandle<()>)>);

    impl SizeReporter {
        pub fn start(opt: &Options) -> Result<Self> {
            if !opt.metrics_enabled || opt.in_memory {
                return Ok(SizeReporter(None));
            }
            let (dir, value_dir) = (opt.dir.clone(), opt.value_dir.clone());
            let (stop, rx) = crossbeam_channel::bounded::<()>(0);
            let thread = std::thread::Builder::new()
                .name("badger-size".into())
                .spawn(move || {
                    loop {
                        report(&dir, "sst", LSM_SIZE);
                        report(&value_dir, "vlog", VLOG_SIZE);
                        match rx.recv_timeout(Duration::from_secs(60)) {
                            Err(RecvTimeoutError::Timeout) => {}
                            _ => return,
                        }
                    }
                })?;
            Ok(SizeReporter(Some((stop, thread))))
        }
    }

    impl Drop for SizeReporter {
        fn drop(&mut self) {
            if let Some((stop, thread)) = self.0.take() {
                drop(stop);
                let _ = thread.join();
            }
        }
    }

    /// Sets the gauge of `dir` to the total size of its `*.<ext>` files.
    fn report(dir: &PathBuf, ext: &str, name: &'static str) {
        let Ok(files) = fs::read_dir(dir) else { return };
        let size = files
            .flatten()
            .filter(|f| f.path().extension().is_some_and(|e| e == ext))
            .filter_map(|f| f.metadata().ok())
            .map(|m| m.len())
            .sum();
        set_dir(true, name, dir, size);
    }
}

/// The same functions, doing nothing.
#[cfg(not(feature = "metrics"))]
mod imp {
    use std::path::Path;

    use crate::error::Result;
    use crate::options::Options;

    #[inline(always)]
    pub(crate) fn add(_enabled: bool, _name: &'static str, _n: u64) {}

    #[inline(always)]
    pub(crate) fn add_key(_enabled: bool, _name: &'static str, _key: &'static str, _n: u64) {}

    #[inline(always)]
    pub(crate) fn add_level(_enabled: bool, _name: &'static str, _level: usize, _n: u64) {}

    #[inline(always)]
    pub(crate) fn set_dir(_enabled: bool, _name: &'static str, _dir: &Path, _n: u64) {}

    pub(crate) struct CompactingTables;

    impl CompactingTables {
        #[inline(always)]
        pub fn new(_enabled: bool, _tables: usize) -> Self {
            let _ = super::COMPACTION_TABLES;
            CompactingTables
        }
    }

    pub(crate) struct SizeReporter;

    impl SizeReporter {
        #[inline(always)]
        pub fn start(_opt: &Options) -> Result<Self> {
            Ok(SizeReporter)
        }
    }
}
