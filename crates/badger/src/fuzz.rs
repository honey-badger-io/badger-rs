//! Fuzzing entry points for the on-disk decoders, one per `cargo-fuzz`
//! target in `fuzz/`. Only compiled for fuzzing and tests.
//!
//! Each takes arbitrary bytes and must return: corrupt input has to be
//! reported as an error, never a panic or an allocation out of proportion to
//! the input. Where the format has checksums, the harness recomputes them
//! (unless a flag in the first byte says not to); otherwise the fuzzer would
//! never get past them.
//!
//! The tests at the bottom run the committed seeds (`fuzz/seeds`, cut from
//! the Go fixtures) and many mutations of them through the same functions,
//! so `cargo test` covers the decoders without `cargo-fuzz`.

use std::sync::Arc;

use bytes::Bytes;
use prost::Message;

use crate::key_registry::KeyRegistry;
use crate::log_file::{LogFile, VLOG_HEADER_SIZE};
use crate::manifest::replay_manifest;
use crate::options::CompressionType;
use crate::pb::{self, checksum::Algorithm};
use crate::structs::{Header, ValuePointer};
use crate::table::{Block, BlockIterator, IterError, Table, TableOptions};
use crate::util::KvIterator;
use crate::util::bloom;
use crate::util::checksum::checksum_of;
use crate::util::keys::{TS_SIZE, key_with_ts, parse_key};
use crate::vlog::read_value;

/// Leave the checksums of the input alone.
const RAW: u8 = 0x80;
/// `table`: decrypt with [`data_key`]. The low two bits are the compression.
const ENCRYPTED: u8 = 4;

/// Most entries to visit per pass: a tiny table can name the same block
/// thousands of times.
const MAX_STEPS: usize = 5_000;

fn data_key() -> pb::DataKey {
    pb::DataKey {
        key_id: 1,
        data: vec![7; 16],
        ..Default::default()
    }
}

/// A data block, as it is after decryption and decompression.
pub fn block(data: &[u8]) {
    let Ok(block) = Block::parse(0, Bytes::copy_from_slice(data)) else {
        return;
    };
    let _ = block.verify_checksum();
    let block = Arc::new(block);
    let mut it = BlockIterator::default();
    it.set_block(Arc::clone(&block));

    let mut keys = Vec::new();
    it.seek_to_first();
    let mut n = 0;
    while it.err.is_none() && n < MAX_STEPS {
        let _ = it.value();
        if n.is_power_of_two() {
            keys.push(it.key.clone());
        }
        n += 1;
        it.next();
    }
    if matches!(it.err, Some(IterError::Eof)) {
        assert_eq!(n, block.num_entries(), "iteration skipped entries");
    }
    it.seek_to_last();
    n = 0;
    while it.err.is_none() && n < MAX_STEPS {
        n += 1;
        it.prev();
    }
    keys.push(key_with_ts(&data[..data.len().min(16)], 1));
    for k in &keys {
        it.seek(k, false);
        it.seek(k, true);
    }
}

/// A table: flags, then the file without its footer, then the length of the
/// index at its end (u32 LE). With [`RAW`]: flags, then the whole file.
pub fn table(data: &[u8]) {
    let Some((&flags, body)) = data.split_first() else {
        return;
    };
    let file = if flags & RAW != 0 {
        body.to_vec()
    } else {
        let Some((body, len)) = body.split_last_chunk::<4>() else {
            return;
        };
        let index_len = u32::from_le_bytes(*len) as usize % (body.len() + 1);
        let sum = checksum_of(&body[body.len() - index_len..], Algorithm::Crc32c).encode_to_vec();
        let mut file = body.to_vec();
        file.extend_from_slice(&(index_len as u32).to_be_bytes());
        file.extend_from_slice(&sum);
        file.extend_from_slice(&(sum.len() as u32).to_be_bytes());
        file
    };
    let opts = TableOptions {
        compression: CompressionType::try_from((flags & 3) as u32).unwrap_or_default(),
        data_key: (flags & ENCRYPTED != 0).then(|| Arc::new(data_key())),
        ..Default::default()
    };
    let Ok(t) = Table::open_in_memory(file, 1, opts) else {
        return;
    };
    let _ = t.key_splits(3, b"k");
    let _ = t.does_not_have(bloom::hash(parse_key(t.smallest())));
    let mut keys = vec![t.smallest().to_vec(), t.biggest().to_vec()];
    for reversed in [false, true] {
        let mut it = t.iter(reversed, false);
        it.rewind();
        let mut n = 0;
        while it.valid() && n < MAX_STEPS {
            let _ = it.value();
            if n == 10 {
                keys.push(it.key().to_vec());
            }
            n += 1;
            it.next();
        }
        for k in &keys {
            it.seek(k);
        }
    }
    if t.num_blocks() <= MAX_STEPS {
        let _ = t.verify_checksum();
    }
}

/// The start and end (without the CRC) of every entry of a log file that its
/// headers describe.
fn log_entries(file: &[u8]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut start = VLOG_HEADER_SIZE as usize;
    while let Some(Ok((h, hlen))) = file.get(start..).map(Header::decode) {
        let end = start + hlen + h.klen as usize + h.vlen as usize;
        if h.klen == 0 || end + 4 > file.len() {
            break;
        }
        out.push((start, end));
        start = end + 4;
    }
    out
}

/// A value log file or memtable WAL: flags, then the file. Its last 12 bytes
/// are also tried as a value pointer into it.
pub fn vlog(data: &[u8]) {
    let Some((&flags, body)) = data.split_first() else {
        return;
    };
    let mut file = body.to_vec();
    if flags & RAW == 0 {
        for (start, end) in log_entries(body) {
            let crc = crc32c::crc32c(&file[start..end]);
            file[end..end + 4].copy_from_slice(&crc.to_be_bytes());
        }
    }
    let Ok(lf) = LogFile::from_bytes(&file, &KeyRegistry::with_key(data_key())) else {
        return;
    };
    let end = lf.iterate(0, |e, vp| {
        // What replay and GC rely on.
        assert!(e.key.len() >= TS_SIZE, "key without a version: {:?}", e.key);
        assert!(
            e.key.len() <= u16::MAX as usize,
            "the skiplist cannot hold it"
        );
        let value = read_value(&lf, vp, true, <[u8]>::to_vec)?;
        assert_eq!(value, e.value, "the pointer leads elsewhere");
        let again = lf.decode_entry(lf.read(vp)?, vp.offset)?;
        assert_eq!((&again.key, &again.value), (&e.key, &e.value));
        Ok(())
    });
    if let Ok(end) = end {
        assert!(end <= lf.size().max(VLOG_HEADER_SIZE), "end past the file");
        assert!(lf.data_end().0 >= end, "valid entries would be cut off");
        if let Some(at) = lf.committed_after(end) {
            assert!(at >= end && at < lf.size(), "not after the end");
        }
    }
    assert!(lf.data_end().0 <= lf.size().max(VLOG_HEADER_SIZE));
    if let Some((_, tail)) = file.split_last_chunk::<12>() {
        let mut vp = ValuePointer::decode(tail).unwrap();
        for _ in 0..2 {
            let _ = read_value(&lf, vp, false, <[u8]>::len);
            // Again, somewhere inside the file.
            vp.offset %= lf.size();
            vp.len %= lf.size() - vp.offset + 1;
        }
    }
}

/// A MANIFEST: flags, then the file.
pub fn manifest(data: &[u8]) {
    let Some((&flags, body)) = data.split_first() else {
        return;
    };
    let mut file = body.to_vec();
    let mut at = 8;
    while flags & RAW == 0
        && let Some(len) = file.get(at..at + 4)
    {
        let len = u32::from_be_bytes(len.try_into().unwrap()) as usize;
        let Some(set) = file.get(at + 8..at + 8 + len) else {
            break;
        };
        let crc = crc32c::crc32c(set);
        file[at + 4..at + 8].copy_from_slice(&crc.to_be_bytes());
        at += 8 + len;
    }
    let Ok((m, end)) = replay_manifest(&file, 0) else {
        return;
    };
    assert!(end <= file.len() as u64);
    let ids: usize = m.levels.iter().map(|l| l.len()).sum();
    assert_eq!(ids, m.tables.len(), "levels and tables disagree");
    for (id, t) in &m.tables {
        assert!(m.levels[t.level as usize].contains(id));
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use badger_fixtures::{Fixtures, Kind};

    use super::*;
    use crate::table::TableBuilder;
    use crate::util::ValueStruct;

    type Target = fn(&[u8]);
    const TARGETS: [(&str, Target); 4] = [
        ("block", block),
        ("table", table),
        ("vlog", vlog),
        ("manifest", manifest),
    ];

    fn seeds_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/seeds")
    }

    fn seeds(target: &str) -> Vec<(String, Vec<u8>)> {
        let mut out: Vec<_> = fs::read_dir(seeds_dir().join(target))
            .unwrap()
            .map(|e| e.unwrap())
            .map(|e| {
                let name = e.file_name().into_string().unwrap();
                (name, fs::read(e.path()).unwrap())
            })
            .collect();
        out.sort();
        assert!(!out.is_empty(), "no seeds for {target}");
        out
    }

    /// Every seed, every prefix of the small ones, and random mutations.
    #[test]
    fn decoders_survive_seeds_and_mutations() {
        let mut x = 0x5eed_u64;
        let mut rand = |n: usize| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x % n as u64) as usize
        };
        for (target, run) in TARGETS {
            for (name, seed) in seeds(target) {
                // Shown if this panics.
                println!("{target}/{name}");
                run(&seed);
                for n in 0..seed.len().min(300) {
                    run(&seed[..n]);
                }
                for _ in 0..300 {
                    let mut data = seed.clone();
                    for _ in 0..1 + rand(4) {
                        let i = rand(data.len());
                        match rand(4) {
                            0 => data[i] ^= 1 << rand(8),
                            1 => data[i] = rand(256) as u8,
                            2 => data[i] = [0, 0x7f, 0x80, 0xff][rand(4)],
                            _ => {
                                data.remove(i);
                                data.push(0);
                            }
                        }
                    }
                    run(&data);
                }
            }
        }
    }

    /// Seeds must be accepted by the decoders, or they would only ever
    /// exercise the first check. (Except `crash-*`: inputs that once crashed.)
    #[test]
    fn seeds_are_valid() {
        let seeds = |target| {
            let all = seeds(target).into_iter();
            all.filter(|(name, _)| !name.starts_with("crash-"))
        };
        for (name, s) in seeds("block") {
            let b = Block::parse(0, Bytes::from(s)).unwrap();
            b.verify_checksum().unwrap();
            assert!(b.num_entries() > 0, "{name}");
        }
        for (name, s) in seeds("vlog") {
            assert!(!log_entries(&s[1..]).is_empty(), "{name}");
        }
        for (name, s) in seeds("manifest") {
            replay_manifest(&s[1..], 0).unwrap_or_else(|e| panic!("{name}: {e}"));
        }
    }

    /// Rewrites `fuzz/seeds` from the Go fixtures (`make fuzz-seeds`).
    #[test]
    #[ignore = "rewrites fuzz/seeds"]
    fn write_seeds() {
        // Files that are no longer written stay: delete them by hand.
        let dir = seeds_dir();
        for (target, _) in TARGETS {
            fs::create_dir_all(dir.join(target)).unwrap();
        }
        let save = |target: &str, name: &str, data: &[u8]| {
            fs::write(dir.join(target).join(name), data).unwrap();
        };
        let fx = Fixtures::load().unwrap();
        let of_kind = |k| fx.index.fixtures.iter().filter(move |e| e.kind == k);

        for e in of_kind(Kind::Sst) {
            let exp = fx.sst_expected(e).unwrap();
            let compression = CompressionType::parse(&exp.compression).unwrap().0;
            let opts = TableOptions {
                compression,
                data_key: exp.data_key.as_ref().map(|k| {
                    Arc::new(pb::DataKey {
                        key_id: k.key_id,
                        data: k.data.clone(),
                        ..Default::default()
                    })
                }),
                ..Default::default()
            };
            let t = Table::open(fx.path(e), opts).unwrap();
            for i in [0, t.num_blocks() / 2, t.num_blocks() - 1] {
                let raw = t.block(i, false).unwrap().raw();
                if raw.len() <= 8 << 10 {
                    save("block", &format!("go-{}-{i}", e.name), &raw);
                }
            }

            // Go's tables are too big to fuzz: keep the first entries, in a
            // table with small blocks.
            let encrypted = exp.data_key.is_some();
            let opts = TableOptions {
                compression,
                data_key: encrypted.then(|| Arc::new(data_key())),
                block_size: 256,
                bloom_false_positive: 0.01,
                zstd_compression_level: 1,
                ..Default::default()
            };
            let mut b = TableBuilder::new(opts);
            let mut it = t.iter(false, false);
            it.rewind();
            let mut size = 0;
            while it.valid() && size < 1500 {
                let vs = it.value();
                let value = &vs.value[..vs.value.len().min(100)];
                size += it.key().len() + value.len();
                b.add(it.key(), ValueStruct { value, ..vs }, 0);
                it.next();
            }
            let file = b.finish().unwrap();
            let flags = compression as u8 | if encrypted { ENCRYPTED } else { 0 };
            save(
                "table",
                &format!("{}-raw", e.name),
                &[&[flags | RAW], &file[..]].concat(),
            );
            let sum_len = u32::from_be_bytes(*file.last_chunk().unwrap()) as usize;
            let body = &file[..file.len() - 4 - sum_len];
            let (body, index_len) = body.split_last_chunk::<4>().unwrap();
            let index_len = u32::from_be_bytes(*index_len).to_le_bytes();
            save("table", &e.name, &[&[flags], body, &index_len[..]].concat());
        }

        for e in of_kind(Kind::Db) {
            let path = fx.path(e);
            let m = fs::read(path.join("MANIFEST")).unwrap();
            save("manifest", &e.name, &[&[0], &m[..]].concat());
            for file in ["000001.vlog", "00001.mem"] {
                let Ok(data) = fs::read(path.join(file)) else {
                    continue;
                };
                // The first entries, and room for the next header.
                let cut = log_entries(&data)
                    .iter()
                    .map(|&(_, end)| end + 4)
                    .take_while(|&end| end <= 3000)
                    .last();
                if let Some(cut) = cut {
                    let seed = [&[0], &data[..cut], &[0; 30][..]].concat();
                    save("vlog", &format!("{}-{file}", e.name), &seed);
                }
            }
        }
    }
}
