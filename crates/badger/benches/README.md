# Benchmarks

`badger.rs` here and `compat/go-fixtures/bench_test.go` run the same workloads,
with the same data and options, under the same names:

```sh
make bench      # this port (criterion)
make bench-go   # Go Badger v4.9.6 (testing.B)
```

- `Write/txn`: one 1-key transaction at a time. `Write/batch`: 10,000 entries in
  a write batch.
- `Read/get`, `get-missing`: random keys of a flattened DB with 100,000 keys.
  `scan`, `scan-keys`: 10,000 entries from a random key on, with and without
  values.
- `Table/build`, `scan`, `seek`: one in-memory table of 10,000 entries, per
  compression type, without a block cache.

`inline` values (128 bytes) stay in the LSM tree; `vlog` values (4 KiB) go to the
value log.

No results are recorded yet. Run both on an otherwise idle machine.
