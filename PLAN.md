# Badger → Rust port plan

Port of [dgraph-io/badger v4.9.6](https://github.com/dgraph-io/badger/tree/v4.9.6) to Rust.

**Status:** Phase 8 in progress (2026-12-31): everything is built. Next are Phases 8a and 8b
(a more idiomatic API, optional Tokio support), then what is "Still open" in Phase 8.

## Decisions

| Topic | Decision |
|---|---|
| Purpose | Learning port: correctness and understanding come first, performance tuning later |
| Scope | The library's current feature set, in full; the `badger` command-line tool is not ported |
| On-disk format | **Byte-compatible with Go Badger v4.9.6**: SST, vlog, `.mem` WAL, MANIFEST, KEYREGISTRY, DISCARD |
| Concurrency | `std::thread` + `crossbeam-channel` in the engine, no async runtime there; optional Tokio layer on top (Phase 8b) |
| API style | Closure-based, mirroring Go: `db.update(\|txn\| ...)`, `item.value(\|v\| ...)`. Phase 8a replaces this with a more idiomatic Rust API |
| Errors | `Result<T, Error>` everywhere; a `thiserror` enum mirroring `errors.go`; no `y.Check`-style panics |
| Ref counting | Go `IncrRef`/`DecrRef` → `Arc` + `Drop` (the file is deleted when the last reference drops) |
| Go reference source | `~/Projects/badger` at tag `v4.9.6` (`git worktree add ../badger-go-v4.9.6 v4.9.6`), or the module cache copy `~/go/pkg/mod/github.com/dgraph-io/badger/v4@v4.9.6` |

## Size of the Go source (v4.9.6)

| Area (Go) | Non-test LOC | Responsibility |
|---|---|---|
| `db.go`, `levels.go`, `compaction.go`, `level_handler.go` | ~4.7k | Opening the DB, write pipeline, LSM levels, compaction |
| `value.go`, `discard.go` | ~1.4k | Value log and its garbage collection |
| `txn.go`, `iterator.go`, `batch.go`, `merge.go` | ~2.0k | MVCC, oracle, iterators |
| `table/` | ~2.2k | SST builder/reader, block iterator, merge iterator |
| `skl/`, `memtable.go` | ~1.2k | Arena skiplist, memtable + WAL |
| `manifest.go`, `key_registry.go` | ~0.9k | Manifest, encryption key registry |
| `stream*.go`, `backup.go`, `publisher.go` | ~1.5k | Stream framework, backup/restore, subscriptions |
| `y/`, `trie/`, `options.go`, misc | ~2.5k | Utilities, bloom, checksums, encryption, watermark |
| `pb/`, `fb/` | generated | Protobuf (manifest, KV) and FlatBuffers (table index) |
| **Total** | **~17k**, plus ~16.5k of tests and the CLI | |

## Dependency mapping

| Go | Rust |
|---|---|
| ristretto (block and index cache) | `moka` or `quick_cache`, with a weigher for cost |
| `ristretto/z` (Closer, Buffer, MemHash, Allocator) | Own `util` module: shutdown signal + `JoinHandle`s, `Vec<u8>` arena, `xxhash-rust` |
| klauspost zstd / snappy | `zstd`, `snap` |
| CRC32C, xxhash | `crc32c`, `xxhash-rust` |
| AES-CTR | `aes` + `ctr` |
| mmap / `x/sys` | `memmap2`, `rustix`/`libc`, `fs4` (dir locking) |
| protobuf / flatbuffers | `prost` + `prost-build`, `flatbuffers` (from `fb/flatbuffer.fbs`) |
| OpenTelemetry | `metrics` crate behind a `metrics` feature |
| testify | built-in tests, `proptest`, `tempfile` |

## Workspace layout

```
badger-rust/
  Cargo.toml                 # workspace
  crates/
    badger/                  # library
      src/
        util/                # y/: keys+ts, checksum, bloom, encrypt, watermark, closer
        trie/
        proto/               # prost-generated (pb/)
        fb/                  # flatbuffers-generated (fb/)
        skl/                 # arena skiplist (unsafe lives here)
        table/               # builder, table, block iter, merge iter
        memtable.rs          # memtable + WAL (logFile)
        vlog/                # value log, discard stats, GC
        manifest.rs
        key_registry.rs
        levels/              # levels controller, level handler, compaction
        oracle.rs, txn.rs, iterator.rs
        batch.rs, merge.rs, stream.rs, stream_writer.rs, backup.rs, publisher.rs
        options.rs, error.rs, db.rs, lib.rs
    badger-fixtures/         # test support: loads compat/fixtures, writes JSON Go can verify
  compat/
    go-fixtures/             # small Go program (go.mod pins badger v4.9.6)
    fixtures/                # generated DBs/SSTs, committed (~40 MB, ~14 MB compressed)
  benches/                   # criterion benchmarks
```

## Phases

Each phase lists the Go files to study, what to build, and how to know it is done.

### Phase 0: scaffolding (done)
Details of the fixtures: `compat/README.md`. What Phase 0 taught us:
- Go cannot open a crash snapshot (unflushed `.mem`) read-only (`ErrTruncateNeeded`),
  so its expected contents come from a recovered copy.
- `Flatten` does not push L0 tables down; `CompactL0OnClose` does.
- `ValueThreshold` must be ≤ 15% of `MemTableSize` (maxBatchSize).
- Regenerating is not byte-reproducible: KEYREGISTRY, vlog headers and encrypted
  blocks carry random IVs.

- Cargo workspace, `rustfmt`/`clippy` config, CI (GitHub Actions: test, clippy, miri on `skl`).
- `compat/go-fixtures`: a Go program that generates fixtures:
  - single SSTs (no compression / snappy / zstd; with and without encryption; checksum modes)
  - `.mem` WAL files, vlog files, MANIFEST, KEYREGISTRY
  - full DBs: small and large values (so some values land in the vlog), deletes, expiries, many versions
  - a JSON "expected contents" dump next to each DB
- `compat/go-fixtures verify <dir>`: Go opens a DB written by Rust and checks it against the JSON dump.
- **Done when:** `cargo test` runs green on an empty crate and the fixtures generate.

### Phase 1: foundations (`y/`, `trie/`, `pb/`, `fb/`, `options.go`, `errors.go`) (done)
Result: `crates/badger/src/{util,trie,pb,fb,options,error,structs}`. Go's tests for
`y/` and `trie/` are ported (except PageBuffer and the allocator tests: neither type
is used outside `y`). `tests/golden_phase1.rs` matches Go byte for byte via
`compat/golden/phase1.json`, including a TableIndex built by Rust's flatbuffers
builder. `tests/sst_index.rs` decodes the index of every SST fixture.

Deviations and findings:
- `protoc`/`flatc` are not needed: the prost structs and the flatbuffers
  accessors/builders are written by hand, and the golden tests check them.
- `WaterMark` uses a mutex and condvar instead of a goroutine and channel. Beginning
  an index below `done_until` panics, as in Go, so begins must be ordered (the
  oracle does this under its lock).
- `ValueStruct<'a>` borrows its value; `Entry` owns its key and value.
- `ValuePointer` is encoded little-endian (Go copies the struct's memory).
- Go's `onDiskSize` in the table index includes the vlog bytes referenced by value
  pointers, plus the *unencrypted* index length.
- `y.Throttle`, `z.Closer`, compression helpers and options validation were moved
  to the phases that first use them (2–4). The `Logger` option was dropped in
  favour of the `log` facade.
- Under Miri, tests that use AES or CRC32C hardware instructions are skipped
  (Miri cannot execute them), and Miri runs with isolation disabled.

- Key/timestamp encoding (`KeyWithTs`, `ParseTs`, `ParseKey`, `CompareKeys`, `SameKey`).
- `ValueStruct` encoding, varints, `header` for vlog/WAL entries (`structs.go`).
- Checksums (CRC32C, xxhash64) and `pb::Checksum` verification.
- Bloom filter with Go's exact hash (`y.Hash`) and filter layout.
- AES-CTR encryption with an IV per block or entry.
- `WaterMark` (done-until tracking) using threads + channels.
- Trie used by Subscribe prefix matching.
- `prost` build for `badgerpb4.proto`; generated flatbuffers code for the table index.
- `Options` builder with the same defaults as Go `DefaultOptions`.
- **Done when:** Go unit tests for `y/` and `trie/` are ported, and bloom/checksum outputs match Go bit for bit (golden values exported from Go).

### Phase 2: tables (`table/`) (done)
Result: `crates/badger/src/table/` (reader, block and table iterators, concat and
merge iterators, builder, caches) and `util/{compression,iterator}.rs`. Go's
table, builder and merge-iterator tests are ported (`table/tests.rs`).
`tests/table_compat.rs` covers the three "done when" points below. For the third,
`go-fixtures verify-sst` checks the Rust-built tables (CI and `make compat`).

Deviations and findings:
- A table's compression type is not stored in the file; the reader is told
  (the DB gets it from the manifest). Opening with the wrong one fails.
- Entry headers and block entry offsets are little-endian (Go copies memory);
  entry counts, checksum and index lengths are big-endian.
- Tables live in `Arc`; `Table::delete_on_drop` replaces Go's refcount-to-zero
  deletion. Table bytes are `bytes::Bytes` over the mmap, so blocks and the index
  are zero-copy slices.
- Blocks are compressed/encrypted synchronously (Go uses a goroutine pool).
- `quick_cache` replaces ristretto for the block and index caches.
- Without an index cache, an encrypted table keeps its decrypted index in memory.
- A fresh table iterator is invalid until positioned (Go's reports valid).
  Corrupt blocks stop iteration with an error (`TableIterator::error`) instead
  of being treated as the end of the block.
- MSRV raised to 1.88 for `let` chains.

- Reading over `memmap2`: footer → index (flatbuffers) → block offsets → blocks; decompression and decryption; checksum verification modes.
- Block iterator (entry diff-encoded keys against the base key), table iterator (seek, seek-for-prev, reversed), `ConcatIterator`, `MergeIterator`.
- Block cache and index cache.
- Builder: block packing, bloom per table, index building, compression + encryption.
- **Done when:**
  - every Go-generated SST fixture reads back exactly,
  - SSTs from Rust's builder (no compression, no encryption) are **byte-identical** to Go's for the same input,
  - SSTs from Rust's builder (compressed/encrypted) are readable by Go.

### Phase 3: skiplist + memtable (`skl/`, `memtable.go`) (done)
Result: `crates/badger/src/{skl,memtable,log_file,key_registry}` and
`util/file.rs` (`MmapFile`, `sync_dir`). Go's skiplist tests are ported
(`skl/tests.rs`, also run under Miri), plus loom models (`skl/loom_tests.rs`,
`make loom`, CI) and memtable/WAL tests. `tests/memtable_compat.rs` replays the
Go crash fixtures' WALs (`crash-wal` and the new `crash-wal-encrypted`) and
matches Go's recovered contents, resolving value pointers through the vlog.

Deviations and findings:
- Atomics use acquire/release instead of Go's sequential consistency: the
  release CAS that links a node publishes its bytes, and the release store
  of the value word publishes a new value.
- Loom cannot model atomics placed in raw memory, so under `cfg(loom)` the
  arena keeps its atomic words in side tables. Loom then checks the CAS
  protocol (a racy load-then-store link is caught), while Miri checks the
  publication of the plain bytes (a `Relaxed` link CAS is reported as a data
  race). Neither tool catches both kinds of bug.
- Under loom, tower heights come from a hash of the key, since loom requires
  every explored execution to be deterministic.
- Reference counting is `Arc<Skiplist>`. A memtable deletes its WAL on drop
  only after `delete_wal_on_drop` (the flush path calls it); otherwise
  dropping it just closes the WAL. `MemTable::put` takes `&self` (the WAL is
  behind a mutex) so memtables can be shared as `Arc<MemTable>`.
- `Skiplist::get` returns `Option`. Keys over `u16::MAX` bytes panic instead of
  being silently truncated; a full arena panics, as in Go.
- `logFile` has no internal lock yet (the value log will need one for
  concurrent reads and appends). `errStop` is gone: nothing returns it.
- The key registry (planned for Phase 4) was ported here, since replaying an
  encrypted WAL needs it. `WriteKeyRegistry` writes keys sorted by id (Go
  iterates a map). New keys are flushed with `sync_data` instead of `O_DSYNC`.
- Replaying a WAL that another `MmapFile` still maps truncates it under that
  mapping, in Go as well. The DB must never map a file twice.
- `go-fixtures gen <out> <name>...` regenerates only the named fixtures, so new
  fixtures can be added without churning the committed ones.

- Arena with `AtomicU32` offsets, lock-free insert with CAS, the same height distribution and node layout.
- Keep the `unsafe` code in `skl/` only, with safety comments on every block.
- Memtable = skiplist + WAL (`logFile`): mmapped, preallocated, encrypted entries, truncation on replay.
- **Done when:** concurrent insert/get tests pass under `loom` (small model) and `miri`, and Go `.mem` fixtures replay correctly.

### Phase 4: open a DB read-only (`manifest.go`, `levels.go`, `level_handler.go`, `db.go` open path) (done)
Result: `crates/badger/src/{db,txn,iterator,oracle,levels,vlog,manifest,dir_lock}.rs`.
`DB::open` / `DB::open_managed` (read-only), `db.view`, `Txn::get`,
`Txn::iter` / `key_iter` (forward, reverse, all versions, prefix, seek,
since_ts), `Item::value` / `value_copy`. `tests/db_compat.rs` opens every
readable Go fixture DB and matches its JSON dump entry for entry, and also
checks gets, latest-version iteration both ways, prefix/seek/key iterators,
managed reads at older timestamps, the shared directory lock and a wrong
encryption key. Go's manifest and pick-tables tests are ported.

Deviations and findings:
- Only read-only opens work; anything else is `InvalidOptions` until Phase 5.
  `ValueLog::open` likewise only opens existing files read-only.
- No value prefetching: `prefetch_values` is ignored and values are read when
  `Item::value` is called (Phase 7). Without prefetch, Go's iterator buffers
  at most one item ahead; reading lazily gives the same results.
- Items borrow the DB (`Item<'db>`), iterators borrow their transaction, and a
  transaction ends when dropped, so Go's "unclosed iterator" panic cannot
  happen. Values are passed to a closure (`Item::value(|v| ...)`), straight
  from the mapped vlog file when unencrypted.
- `IteratorOptions` has only public fields; Go's private `prefixIsKey` is a
  flag on the iterator, set by `Txn::key_iter`.
- Read-only opens never delete table files missing from the manifest (Go's
  `revertToManifest` deletes them even in read-only mode).
- Tables are opened one by one (Go uses three goroutines).
- The directory lock uses `std`'s `File::try_lock{,_shared}` (flock on Unix),
  so the MSRV is now 1.89. No lock on non-Unix platforms yet.
- `checkAndSetOptions` is `Options::check_and_set`; a missing block cache with
  compression or encryption is an error instead of a panic.
- The crate now logs through the `log` facade.
- Manifest replay (change sets, rewrite), directory lock (KEYREGISTRY was done in Phase 3).
- Level handlers, table loading, point `get` across memtables → L0 → Ln with version selection.
- Read-only `Txn` + `Iterator` (no prefetch yet) and the vlog read path (value pointers).
- **Done when (the main milestone):** Rust opens every Go fixture DB read-only and matches its JSON dump.

### Phase 5: write path (`db.go` write loop, `txn.go`, `value.go` write side, `memtable.go` flush) (done)
Result: `crates/badger/src/{write,oracle,txn,vlog,db}.rs`. `DB::open` now
opens read-write and in-memory DBs; `db.update`, `Txn::set` / `set_entry` /
`delete` / `commit`, managed `commit_at`, `db.sync`, `db.close`. Go's
`txn_test.go` and the write-path tests of `db_test.go` are ported
(`src/db/tests.rs`). `tests/write_compat.rs` writes eight DBs (inline and
vlog values, rotated vlog files, versions/deletes/expiry, 12 overlapping L0
tables, zstd, AES with and without snappy, managed) and `go-fixtures verify`
accepts every one (`make compat`, CI). `tests/crash.rs` SIGKILLs a writer
child at random points and checks that acknowledged transactions survive,
transactions are all-or-nothing and commits have no gaps (60 rounds pass
locally; skipping WAL replay makes it fail).

Deviations and findings:
- Threads: one writer (batches up to 3000 requests, then writes them on the
  same thread; Go overlaps collecting and writing) and one memtable flusher.
  Closing drops the write channel's sender behind an `RwLock` gate, so no
  request can be queued after the writer drains the channel.
- No L0 write stall yet: without compaction (Phase 6) it would block writes
  forever, so L0 just grows.
- Each vlog file has an `RwLock`; the writer takes it for every append, and
  readers hold it while using the value. The value threshold is fixed
  (`vlog_percentile` / dynamic threshold not ported). No DISCARD file yet
  (it belongs to GC, Phase 6); Go creates it when it opens the DB read-write.
- Transactions: `commit` consumes the transaction, dropping discards it,
  and writes take `&mut Txn` (so no writes while an iterator is alive). Go's
  `CommitWith` (async callback) is not ported; commit from another thread
  instead. Conflict fingerprints use xxhash64 instead of Go's runtime hash
  (they are never stored).
- An error in a write batch is reported to every request in it as
  `Error::Shared`.
- A memtable WAL is deleted after its L0 table is in the manifest; an empty
  memtable's WAL is deleted at close, as in Go.

- Write channel → batching → vlog write (for large values) → WAL → skiplist.
- Oracle: read/commit timestamps, conflict detection via key fingerprints, `WaterMark`s for read and txn marks.
- `Txn` (update, set, delete, entries with TTL/meta/user meta), `db.view`/`db.update`.
- Rotating memtables, flushing to L0, writing manifest changes.
- **Done when:** Rust writes a DB and the Go verifier accepts it; crash-in-the-middle tests (kill the child process) reopen consistently.

### Phase 6: background work (`levels.go` compaction, `compaction.go`, `discard.go`, `value.go` GC) (done)
Result: `crates/badger/src/{compaction,discard}.rs`, plus compaction state in
`levels.rs` and GC in `vlog.rs`. Compactor threads (dynamic level targets,
Pebble-style score adjustment, L0 → Lbase / L0 → L0 / Li → Li+1 / Lmax → Lmax,
parallel sub-compactions over key splits), L0 write stalls, the `DISCARD`
file, `run_value_log_gc`, `flatten`, `drop_all`, `drop_prefix`,
`ban_namespace`, `compact_l0_on_close`, `levels()` and `verify_checksum()`.
Go's compaction tests from `levels_test.go`, the GC, discard and drop tests
are ported (`src/db/{compaction,gc}_tests.rs`, `discard.rs`).
`tests/workload.rs` runs 20,000 random operations per scenario (sets with
inline and value-log values, deletes, expired entries, drop_prefix, one
drop_all, GC, reopens) against a `BTreeMap` model while two reader threads
check snapshots; `go-fixtures verify` accepts the result, plain and with
zstd + AES (`make compat`, CI). The crash test now runs with compaction,
rewrites and GC in the child.

Deviations and findings:
- **GC could resurrect deleted keys** (found by the workload test, present in
  Go too): GC writes back the versions the LSM tree still points to, old ones
  included. Such a copy lands *above* the delete that shadows it; once
  compaction drops the delete and the original further down, the old value
  is visible again. Go only guards against deletes committed during the
  rewrite (`gcDiscardTs`). The port also writes the key's newest version
  again right after the old one, so it stays shadowed
  (`gc_write_back_does_not_resurrect_deleted_key`).
- After GC, versions no read can see (expired ones, or old ones whose
  written-back copy compaction dropped) may still be listed with a pointer
  into a deleted file, so an all-versions iteration can fail to read their
  values, as in Go. The workload uses inline values for expired entries and
  flattens before dumping.
- L0 → L0 compactions pick a contiguous run of L0 tables, and the output
  takes their place: L0 stays in age order. Go may skip tables in the
  middle and then sorts L0 by key, so a GC-rewritten copy could lose to the
  older copy it replaced.
- Blocking writes for a drop does not restart the writer and flush threads:
  an empty request drains the writer (the `block_writes` flag is re-checked
  under the write-channel gate), and the drop waits for the flush queue to
  empty with L0 stalls disabled. `drop_all` keeps table ids increasing (Go
  restarts at 1), so an open reader's old table can never share a file name
  with a new one.
- Removed tables are marked `delete_on_drop`; vlog files GC removes while no
  iterator is open are deleted in place under their lock (later reads get an
  error, never unmapped memory). Open iterators defer deletion, as in Go.
- `DISCARD` slots are inserted in place, keeping them sorted (Go appends and
  re-sorts every slot on each insert).
- Sub-compactions run on scoped threads; each builds its tables itself (Go
  starts a goroutine per table). Compactors stop through a dropped channel.
- `vlog_percentile` (dynamic value threshold) is still not ported.

- Compaction priorities, L0 → Lbase, dynamic level sizes, table splits, L0 stalls.
- Discard stats file, `run_value_log_gc`, vlog file rewrite.
- `flatten`, `drop_all`, `drop_prefix`, banned namespaces.
- **Done when:** a long randomized workload test (model = `BTreeMap`) passes with compaction and GC active; Go reads the result.

### Phase 7: remaining features (done)
Result: `crates/badger/src/{batch,merge,stream,stream_writer,backup,publisher}.rs`,
iterator prefetching in `iterator.rs`, and `key_registry::rotate_master_key`.
Ported: `batch_test.go`, the write batch tests of `managed_db_test.go`,
`merge_test.go`, the remaining iterator tests (`iterator_test.go`,
`db_test.go`, `txn_test.go`; in `src/db/iterator_tests.rs`),
`stream_test.go` (the manual big-stream tests at a smaller size),
`stream_writer_test.go`, `backup_test.go`, `publisher_test.go` and
`badger/cmd/rotate_test.go` (`tests/key_rotation.rs`). Compatibility:
`tests/backup_compat.rs` loads Go's backups of fixture DBs (committed in
`compat/fixtures/backup`, written by `go-fixtures gen`) and Go loads
Rust's (`go-fixtures verify-backup`); `tests/write_compat.rs` adds a DB
copied with Stream → StreamWriter and one whose data keys rotated per table
and whose master key Rust rotated, both verified by Go (`make compat`, CI).

Deviations and findings:
- `Txn::start_commit` returns a `PendingCommit` (wait for the result with
  `wait`) instead of Go's `CommitWith` callback. The write request owns a
  `CommitMark` guard that marks the commit timestamp done when dropped: the
  writer drops it after writing, so a commit is visible to new transactions
  whether or not anyone waits (a new non-managed transaction waits for every
  earlier commit, as in Go). Any other fate of the request (failed send,
  writer panic) drops it too, so reads never wait forever.
- `WriteBatch` methods take `&mut self` (no internal mutex); `flush`
  consumes the batch and dropping it cancels, so Go's
  `ErrCommitAfterFinish` cannot happen. In-flight commits are bounded by
  waiting on the oldest `PendingCommit` instead of a `y.Throttle`.
- As in Go, after a commit error the batch keeps buffering writes, but
  nothing more is committed and `flush` returns the error. Unlike Go, not
  even one more transaction is committed once an error is seen, and `flush`
  waits for commits in flight even when its own commit fails.
- `MergeOperator` borrows the DB; dropping it (or `stop`) stops its thread
  after a last merge. The merged value is written synchronously, so it is
  in the DB once `stop` returns (Go's `batchSetAsync` does not wait).
  `get_merge_operator` panics on a managed DB (Go's goroutine panics on its
  first merge instead).
- Prefetching reads ahead in batches: the iterator keeps up to
  `prefetch_size` items buffered and, when half are used, refills and
  copies the new items' value log values, on up to 8 scoped threads for
  batches of 16+ reads (Go starts a goroutine per item). A failed prefetch
  is silent; `Item::value` reads again and returns the error (Go logs it
  and returns an empty value). Without `prefetch_values` the buffer holds
  one item and values are read on demand.
- `Stream::orchestrate(send)`: `send` gets a `pb::KvList` (not a
  `z.Buffer`) on the calling thread. All producer threads share one
  read-only transaction, so the stream is one snapshot (Go's goroutines
  each take a read timestamp in non-managed mode). Range boundaries are
  user keys, so each key is in exactly one range by plain comparison (Go
  splits at internal keys). No context: an error from a producer or `send`
  stops everything and the first cause is returned. Go's two key-to-list
  callbacks are one that also gets the thread id.
- `StreamWriter::write` takes a `pb::KvList`. The streams of one `write`
  are built on scoped threads; each writes its full tables synchronously
  (Go: a goroutine per stream and per table). A write to a closed stream
  or keys out of order are errors (Go panics). `flush` consumes the
  writer, dropping it is `Cancel`; the pause on writes and compactions is
  a guard held from `prepare` on. A non-managed flush advances the oracle
  in place (only ever forward) instead of replacing it.
  `prepare_incremental` on a DB with only L0 data flattens it and writes
  above the level the data landed on (Go assumes the last level).
- `DB::load` keeps at most `max_pending_writes` batches in flight by
  waiting on the oldest (Go: `y.Throttle`), and advances the oracle once
  at the end. A backup cut short is an error (`InvalidDump` for a partial
  length prefix).
- `DB::subscribe(&matches)` returns a `Subscription` (`recv`,
  `recv_timeout`; dropping it unsubscribes) instead of running a callback
  until a context ends. It does not borrow the DB and ends (`None`) when
  the DB closes. The writer thread matches keys (only with subscribers)
  and queues only matching KVs to the publisher thread; queue sizes are
  Go's, so a stalled subscriber eventually blocks writes, as in Go. Like
  Go, `meta` carries the user meta, deletes arrive with empty values, and
  an empty prefix also matches the `!badger!txn` markers.
- Master key rotation is a library function, `rotate_master_key(dir, old,
  new)` (Go has it only in the `rotate` command).
  It takes the directory lock, so it fails on an open DB (Go does not
  check). Data keys rotate by age as in Go (Phase 3).

- Iterator prefetch, key-only iteration, `all_versions`, prefix iteration.
- Managed mode (`managed_db.go`), `WriteBatch` (`batch.go`), merge operator (`merge.go`).
- Stream framework (`stream.go`), `StreamWriter` (`stream_writer.go`).
- Backup/load (`backup.go`), Subscribe (`publisher.go`), encryption key rotation.
- **Done when:** the corresponding Go tests are ported and pass; Go-produced backups load in Rust and the reverse.

### Phase 8: hardening
Result: `tests/bank.rs` (Go's `bank test` with its stream and subscriber
checks, plus value log values and GC running all the time; `make bank` runs it
for 3 minutes), `fuzz/` with four `cargo-fuzz` targets (`make fuzz`),
`tests/model.rs` (`proptest`), the `metrics` cargo feature (`src/metrics.rs`,
Go's metric names; `metrics_test.go` ported) and benchmarks with a Go twin
(`crates/badger/benches`, `make bench` / `make bench-go`).

The fuzz harness is `src/fuzz.rs`, compiled only for fuzzing and tests. It
recomputes checksums, so the fuzzers get past them. `cargo test` runs the same
functions on the seeds (`fuzz/seeds`, cut from the Go fixtures), on mutations
of them and on inputs that once crashed.

Bugs found, all fixed with a regression test (Go has the first three):
- **A read could race value log GC** (bank): GC moved a value and deleted its
  file between `Txn::get` and `Item::value`. The read failed; Go returns an
  *empty value*. `Item::value` now looks up where the value went (another
  file, or the LSM tree if `value_threshold` was raised). Iterators
  are also counted before they collect their tables, not after.
- **`drop_prefix` deleted keys outside the prefix** (model test): prefixes were
  matched against internal keys, whose version starts with 0xff bytes, so
  dropping `a\xff` also dropped `a`. Subscriptions, banned namespaces and
  stream ranges had the same mistake; all use `has_prefix` now.
- **GC lost values after a corrupt entry** (reading the code): iteration stops
  there, and GC then deleted the file with the live values after it. It now
  fails and keeps the file, and later runs pass over it.
- Corrupt tables and logs (fuzzing): keys too short to have a version, an
  empty last block, and a snappy header that asks for gigabytes are errors
  now. A decompressed block is limited to 256 MiB.
- A reverse seek that hit a corrupt block carried on in the block the iterator
  was in before (found next to a fuzzing crash).
- **Compaction deleted readable data next to a corrupt block** (review, after
  Phase 8): iterators could not report an error, so a bad block passed for the
  end of its table, and the table was then deleted. `KvIterator::error` now
  reports it, with the key where the unread part starts. The compaction fails,
  keeps its tables, and later ones pass over the corrupt table. Unlike Go,
  compaction also verifies every block's checksum, whatever
  `checksum_verification_mode` says. A merge fails where the unread part
  starts; streams, backups, merge operators and `drop_prefix` return the
  error, and users check `Iterator::error`.
- **Deleted keys came back** (review; Go has it too): L0 to L0 compactions
  leave tables out, and L0 is in id order after a reopen, so a delete can go
  down before older versions of its key. Compaction only looked at lower
  levels before dropping it. It now keeps a delete if a table outside the
  compaction, from L0 down, may hold the key (key range and bloom filter).
- **A table with a damaged index was left out** when the DB was opened, with
  only a log message (review; Go does this). Its keys were missing, and older
  versions and deleted keys showed. `DB::open` now fails, unless
  `skip_corrupt_tables` is set, which requires `read_only`: after writes to
  such a DB, repairing the table could bring back dropped data or keep the DB
  from opening.
- **A damaged last key of a table** went unnoticed when it was opened (Go has
  this too): the key was missing, or the table seemed to overlap the next one.
  The last block's checksum is now always verified.
- New WAL and value log files were not synced to their directory, so a power
  loss could drop them with their synced writes (review; Go has this too,
  except for the first WAL).
- A failed `DB::open` left a new WAL behind, and the DB then did not open
  read-only (found with the test for the above; Go has the same order).
- **Opening the DB cut off good values** (review of PR #3; Go does this too): a
  corrupt entry in the newest value log file passed for a partial write, and
  the file was cut there. `LogFile::data_end` now looks for valid entries after
  it, and cuts only what follows the last one. Reads from such a file are
  always verified.
- **GC gave damaged values a valid checksum** (review of PR #6): it
  writes the newest version of a key again, and read it unverified. A value
  whose entry was zeroed also read as an empty one.
- **Opening the DB after a crash dropped commits after a corrupt WAL entry**,
  without an error (Go does this too): the entry passed for a partial write.
  If committed entries follow it (`LogFile::committed_after`), or a newer WAL
  has entries, `DB::open` now fails and keeps the file. They are not replayed, since a transaction could
  be incomplete, or build on a lost one. `truncate_corrupt_wal` cuts the WAL
  at the damage, as Go does. A power loss can also leave such a WAL, if later
  pages of unsynced writes reached the disk before earlier ones. With
  `sync_writes`, those are only commits that had not returned yet.
- `drop_prefix` flushes the whole memtable first. Go leaves the prefix out, so
  if the drop then fails, older versions are visible again.

Deviations:
- `vlog_percentile` other than 0 is refused with `InvalidOptions`.
- In the bank test only the payer needs money. In Go both accounts do, so
  empty accounts never recover and activity dies down.
- Metrics go through the `metrics` facade instead of `expvar`; the key of an
  `expvar.Map` is a `key` label.

Still open:
- The one-hour fuzz runs (`make fuzz`). Ten minutes per target were clean
  after the fixes.
- Running the benchmarks for both sides on an idle machine and writing the
  results to `crates/badger/benches/README.md` (so far only smoke-tested),
  then a profiling pass if time allows.
- A corrupt last entry in the newest memtable WAL still passes for a partial
  write and is cut off, as nothing after it shows that it was complete. So does
  the end of any WAL if it was replaced by zeros, like the unused rest of it.
- To decide: with `sync_writes`, sync a transaction before its finish marker is
  written. A power loss during a commit could then no longer look like damage,
  at the cost of a second sync per commit.
- Writing to the DB inside an `Item::value` callback can deadlock (review of
  PR #3): the callback holds the read lock of the value's file, and the write
  waits for it if that is the file being written.
- To decide: Go's `GetSequence`, `StreamDB`, `DB.Size`, the cache metrics and
  `PrintHistogram` are not ported. Port them or list them as out of scope.

- `bank` consistency test (Go's `badger/cmd/bank.go`), as a library test.
- `cargo-fuzz` on the decoders (block, index, vlog header, manifest): corrupt input must
  give an error, never a panic or a huge allocation. Seed the corpora from the Go fixtures.
- A small `proptest` model test (set/delete/get/iterate/reopen against a `BTreeMap`), next to
  `tests/workload.rs`, mainly for shrinking failures to a minimal sequence.
- `vlog_percentile`: return `InvalidOptions` when it is set. Today it is accepted but ignored;
  the dynamic value threshold stays unported.
- Metrics behind a feature flag.
- Criterion benchmarks compared with Go for interest; a profiling pass if time allows.
- **Done when:** the `bank` test passes with compaction and GC active, every fuzz target runs
  for an hour without a crash, and the benchmarks run for both Rust and Go.

### Phase 8a: idiomatic API (planned)
Before the long fuzz runs and the benchmarks of Phase 8, so that they cover the
final code. The API stays synchronous and the on-disk format does not change.

- `DB` becomes `Db`: cheap to clone, with an explicit `close()`.
- `Txn`, `Item`, iterators and the like own a handle to the DB instead of
  borrowing it, so they can move to other threads and tasks.
- `Item::value` returns `Bytes` instead of taking a callback. This copies values
  read from the value log, and removes the callback deadlock ("Still open" above).
- Iterators implement `std::iter::Iterator` over `Result<Item>`; `seek` stays.
- `Txn::get` returns `Result<Option<Item>>`; `Txn::range` and `Txn::prefix`.
- **Done when:** all tests, benchmarks and fuzz targets use the new API and pass,
  including `make compat`.

### Phase 8b: Tokio support (planned)
Behind a `tokio` cargo feature, as a layer around the engine. The engine keeps its
threads: page faults on mapped files and compaction block a thread, `async` or not.

- `AsyncDb` with async `view`, `update`, `get`, `backup` and `close`. Reads and
  transaction closures run on `spawn_blocking`.
- Commits wait on a `oneshot` channel instead of holding a thread.
- Subscriptions and range scans as `Stream`s over bounded channels.
- **Done when:** the bank test also passes through `AsyncDb`, and a build without
  the feature does not depend on Tokio.

## Testing strategy

1. **Ported Go tests.** Port each `_test.go` alongside its module and keep the test names so they map back.
2. **Cross-implementation compatibility.** Go-written fixtures read in Rust, and Rust-written DBs verified by Go (`compat/`).
3. **Model-based tests.** `proptest` command sequences (set/delete/get/iterate/reopen) checked against a `BTreeMap`.
4. **Concurrency checks.** `loom` for the skiplist and watermark; `miri` for `unsafe` code; the ported `bank` test.
5. **Crash tests.** Spawn a writer child process, `SIGKILL` it at random points, reopen, and verify.

## Main risks

| Risk | Mitigation |
|---|---|
| `unsafe` code in the arena skiplist | Isolate it in `skl/`, document safety invariants, use loom + miri |
| Values borrowed from mmap outliving their file | Closure-based value access, `Arc` guards held by iterators/items |
| Shutdown ordering of background threads | One `Closer`-like primitive per subsystem; explicit `close()` plus best-effort `Drop` |
| Go behaviours that differ in Rust (zeroed memory, slice aliasing, panics) | Port the tests early in each phase; compare against Go fixtures |
| Small format differences (varint, endianness, padding) | Byte-identical builder test in Phase 2; golden files |
| Scope creep | Phase gates: don't start a phase until the previous "done when" passes |

## Learning notes

Keep a `NOTES.md` per phase: the Go design, why it works, and what changed in Rust. Good topics include the WiscKey key/value separation, the arena skiplist, oracle conflict detection, leveled compaction scoring, and vlog GC.
