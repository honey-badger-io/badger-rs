// Benchmarks of Go Badger with a twin for the Rust port:
// crates/badger/benches/badger.rs runs the same workloads, with the same data
// and options, under the same names. Change both together.
package main

import (
	"errors"
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/table"
	"github.com/dgraph-io/badger/v4/y"
)

const (
	benchDBKeys         = 100_000
	benchBatch          = 10_000
	benchValueThreshold = 1024
)

var benchSizes = []struct {
	name string
	len  int
}{{"inline", 128}, {"vlog", 4096}}

type benchRng uint64

func (r *benchRng) next() uint64 {
	*r ^= *r << 13
	*r ^= *r >> 7
	*r ^= *r << 17
	return uint64(*r)
}

func benchKey(i uint64) []byte { return []byte(fmt.Sprintf("key-%08d", i)) }

func benchValue(i uint64, n int) []byte {
	r := benchRng(i + 1)
	v := make([]byte, n)
	for j := range v {
		v[j] = 'a' + byte(r.next()%26)
	}
	return v
}

func check(b *testing.B, err error) {
	if err != nil {
		b.Helper()
		b.Fatal(err)
	}
}

func benchOpen(b *testing.B, dir string) *badger.DB {
	db, err := badger.Open(badger.DefaultOptions(dir).
		WithValueThreshold(benchValueThreshold).
		WithLogger(nil))
	check(b, err)
	return db
}

func perEntry(b *testing.B, n int) {
	b.ReportMetric(float64(b.N)*float64(n)/b.Elapsed().Seconds()/1e6, "Mentries/s")
}

func BenchmarkWrite(b *testing.B) {
	for _, size := range benchSizes {
		db := benchOpen(b, b.TempDir())
		values := make([][]byte, benchBatch)
		for i := range values {
			values[i] = benchValue(uint64(i), size.len)
		}
		i := 0
		b.Run("txn/"+size.name, func(b *testing.B) {
			for n := 0; n < b.N; n++ {
				i = (i + 1) % benchBatch
				check(b, db.Update(func(txn *badger.Txn) error {
					return txn.Set(benchKey(uint64(i)), values[i])
				}))
			}
			perEntry(b, 1)
		})
		b.Run("batch/"+size.name, func(b *testing.B) {
			for n := 0; n < b.N; n++ {
				wb := db.NewWriteBatch()
				for i, v := range values {
					check(b, wb.Set(benchKey(uint64(i)), v))
				}
				check(b, wb.Flush())
			}
			perEntry(b, benchBatch)
		})
		check(b, db.Close())
	}
}

func BenchmarkRead(b *testing.B) {
	for _, size := range benchSizes {
		dir := b.TempDir()
		db := benchOpen(b, dir)
		wb := db.NewWriteBatch()
		for i := uint64(0); i < benchDBKeys; i++ {
			check(b, wb.Set(benchKey(i), benchValue(i, size.len)))
		}
		check(b, wb.Flush())
		// Read from tables on one level, not from a memtable.
		check(b, db.Close())
		db = benchOpen(b, dir)
		check(b, db.Flatten(4))

		r := benchRng(42)
		b.Run("get/"+size.name, func(b *testing.B) {
			for n := 0; n < b.N; n++ {
				k := benchKey(r.next() % benchDBKeys)
				check(b, db.View(func(txn *badger.Txn) error {
					item, err := txn.Get(k)
					if err != nil {
						return err
					}
					return item.Value(func(v []byte) error {
						if len(v) != size.len {
							return fmt.Errorf("%d bytes", len(v))
						}
						return nil
					})
				}))
			}
			perEntry(b, 1)
		})
		b.Run("get-missing/"+size.name, func(b *testing.B) {
			for n := 0; n < b.N; n++ {
				k := append(benchKey(r.next()%benchDBKeys), 'x')
				check(b, db.View(func(txn *badger.Txn) error {
					if _, err := txn.Get(k); !errors.Is(err, badger.ErrKeyNotFound) {
						return fmt.Errorf("found %s: %v", k, err)
					}
					return nil
				}))
			}
			perEntry(b, 1)
		})
		for _, scan := range []struct {
			name     string
			prefetch bool
		}{{"scan", true}, {"scan-keys", false}} {
			b.Run(scan.name+"/"+size.name, func(b *testing.B) {
				for n := 0; n < b.N; n++ {
					start := benchKey(r.next() % (benchDBKeys - benchBatch))
					check(b, db.View(func(txn *badger.Txn) error {
						opt := badger.DefaultIteratorOptions
						opt.PrefetchValues = scan.prefetch
						it := txn.NewIterator(opt)
						defer it.Close()
						it.Seek(start)
						for i := 0; i < benchBatch; i++ {
							item := it.Item()
							if scan.prefetch {
								if err := item.Value(func(v []byte) error {
									if len(v) != size.len {
										return fmt.Errorf("%d bytes", len(v))
									}
									return nil
								}); err != nil {
									return err
								}
							}
							_ = item.Key()
							it.Next()
						}
						return nil
					}))
				}
				perEntry(b, benchBatch)
			})
		}
		check(b, db.Close())
	}
}

func BenchmarkTable(b *testing.B) {
	type entry struct{ key, value []byte }
	entries := make([]entry, benchBatch)
	for i := range entries {
		entries[i] = entry{y.KeyWithTs(benchKey(uint64(i)), 1), benchValue(uint64(i), 128)}
	}
	build := func(opts table.Options) []byte {
		builder := table.NewTableBuilder(opts)
		defer builder.Close()
		for _, e := range entries {
			builder.Add(e.key, y.ValueStruct{Value: e.value}, 0)
		}
		return builder.Finish()
	}
	for _, c := range []struct {
		name string
		kind options.CompressionType
	}{{"none", options.None}, {"snappy", options.Snappy}, {"zstd", options.ZSTD}} {
		opts := table.Options{
			TableSize:            64 << 20,
			BlockSize:            4096,
			BloomFalsePositive:   0.01,
			Compression:          c.kind,
			ZSTDCompressionLevel: 1,
		}
		b.Run("build/"+c.name, func(b *testing.B) {
			for n := 0; n < b.N; n++ {
				build(opts)
			}
			perEntry(b, benchBatch)
		})
		t, err := table.OpenInMemoryTable(build(opts), 1, &opts)
		check(b, err)
		b.Run("scan/"+c.name, func(b *testing.B) {
			for n := 0; n < b.N; n++ {
				it := t.NewIterator(table.NOCACHE)
				count := 0
				for it.Rewind(); it.Valid(); it.Next() {
					_ = it.Value()
					count++
				}
				check(b, it.Close())
				if count != benchBatch {
					b.Fatal(count)
				}
			}
			perEntry(b, benchBatch)
		})
		r := benchRng(7)
		b.Run("seek/"+c.name, func(b *testing.B) {
			for n := 0; n < b.N; n++ {
				it := t.NewIterator(table.NOCACHE)
				it.Seek(entries[r.next()%benchBatch].key)
				if !it.Valid() {
					b.Fatal("not found")
				}
				check(b, it.Close())
			}
			perEntry(b, 1)
		})
	}
}
