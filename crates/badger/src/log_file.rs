//! [`LogFile`]: the append-only file format shared by the memtable WAL
//! (`*.mem`) and the value log (`*.vlog`). Port of Go's `logFile` from
//! `memtable.go`, plus `safeRead` from `value.go`.
//!
//! ```text
//! +----------------+------------------+------------------+-----
//! | keyID (8, BE)  | baseIV (12)      | entry            | entry ...
//! +----------------+------------------+------------------+-----
//! entry = header | key | value | crc32c (4, BE)
//! ```
//!
//! The header is [`Header`] (meta, user meta, varint lengths and expiry). The
//! CRC covers the header and the key and value as stored. With encryption
//! (`keyID != 0`), key and value are encrypted with AES-CTR using the data
//! key and an IV of `baseIV || entry offset (u32 BE)`.
//!
//! Files are preallocated and mapped; after each write the next header's
//! worth of bytes is zeroed, so replay stops at the first empty or corrupt
//! entry. Transactions are written as entries with `BIT_TXN` followed by a
//! `BIT_FIN_TXN` entry whose value is the commit timestamp in decimal; replay
//! drops a transaction without its finish marker.
//!
//! Differences from Go: no internal `RWMutex` (callers that share a file
//! between threads wrap it); writing past the end of the mapping is an error
//! instead of a panic; `iterate` parses the mapping directly instead of
//! through a buffered reader.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::error::{Error, Result, ResultExt};
use crate::key_registry::KeyRegistry;
use crate::pb;
use crate::structs::{
    BIT_DELETE, BIT_DISCARD_EARLIER_VERSIONS, BIT_FIN_TXN, BIT_MERGE_ENTRY, BIT_TXN,
    BIT_VALUE_POINTER, Entry, Header, ValuePointer,
};
use crate::util::MmapFile;
use crate::util::encrypt::{BLOCK_SIZE, xor_block_alloc, xor_block_stream};
use crate::util::keys::{TS_SIZE, parse_ts};
use crate::util::range_crc::RangeCrc;
use crate::util::varint::MAX_VARINT_LEN64;

/// Size of the file header: key id (8) and base IV (12). Go's `vlogHeaderSize`.
pub const VLOG_HEADER_SIZE: u32 = 20;

/// Size of the CRC after each entry.
pub(crate) const CRC_SIZE: usize = 4;

/// Keys end in an 8-byte version and must fit in a `u16`. Replay treats
/// anything else as corruption, so the log ends there.
const KEY_LEN: std::ops::RangeInclusive<u32> = TS_SIZE as u32..=u16::MAX as u32;

/// The meta bits of value log entries. WAL entries can also have `BIT_TXN` or
/// `BIT_FIN_TXN`.
const VLOG_META: u8 =
    BIT_DELETE | BIT_VALUE_POINTER | BIT_DISCARD_EARLIER_VERSIONS | BIT_MERGE_ENTRY;

/// See the module docs.
pub struct LogFile {
    mmap: MmapFile,
    pub fid: u32,
    /// Logical size: the mapping's length, or less after truncation.
    size: u32,
    data_key: Option<Arc<pb::DataKey>>,
    base_iv: [u8; 12],
    /// Where the next entry goes.
    pub write_at: u32,
    /// Damage was found in the file: always verify what is read from it.
    pub damaged: bool,
}

impl LogFile {
    /// Opens (or, with `create`, creates) a log file. A new file is extended
    /// to `max_size` and gets a header with the registry's latest data key and
    /// a random base IV. Returns whether the file is new.
    pub fn open(
        path: &Path,
        fid: u32,
        create: bool,
        read_only: bool,
        max_size: u64,
        registry: &KeyRegistry,
    ) -> Result<(LogFile, bool)> {
        let (mmap, new) = MmapFile::open(path, create, read_only, max_size)
            .with_context(|| format!("while opening file: {}", path.display()))?;
        let mut lf = LogFile {
            fid,
            size: mmap.data().len() as u32,
            mmap,
            data_key: None,
            base_iv: [0; 12],
            write_at: VLOG_HEADER_SIZE,
            damaged: false,
        };
        if new {
            if let Err(e) = lf.bootstrap(registry) {
                let _ = std::fs::remove_file(path);
                return Err(e);
            }
            return Ok((lf, true));
        }
        lf.read_file_header(registry)?;
        Ok((lf, false))
    }

    /// Reads the key id and base IV at the start of an existing file.
    fn read_file_header(&mut self, registry: &KeyRegistry) -> Result<()> {
        if self.size < VLOG_HEADER_SIZE {
            // Corrupt or empty; replay truncates and the caller rebuilds it.
            return Ok(());
        }
        let data = self.mmap.data();
        let key_id = u64::from_be_bytes(data[..8].try_into().unwrap());
        self.base_iv.copy_from_slice(&data[8..20]);
        self.data_key = registry
            .data_key(key_id)
            .with_context(|| format!("While opening vlog file {}", self.fid))?;
        Ok(())
    }

    /// Opens a private copy of a log file's bytes (see [`crate::fuzz`]).
    #[cfg(any(all(test, not(miri)), fuzzing))]
    pub(crate) fn from_bytes(data: &[u8], registry: &KeyRegistry) -> Result<LogFile> {
        let mut lf = LogFile {
            mmap: MmapFile::in_memory(data)?,
            fid: 1,
            size: data.len() as u32,
            data_key: None,
            base_iv: [0; 12],
            write_at: VLOG_HEADER_SIZE,
            damaged: false,
        };
        lf.read_file_header(registry)?;
        Ok(lf)
    }

    /// Writes the file header (Go's `bootstrap`).
    fn bootstrap(&mut self, registry: &KeyRegistry) -> Result<()> {
        self.data_key = registry
            .latest_data_key()
            .context("Error while retrieving datakey in logFile.bootstrap")?;
        getrandom::fill(&mut self.base_iv).map_err(|e| Error::Io(std::io::Error::other(e)))?;
        let key_id = self.key_id();
        let data = self.mmap.data_mut();
        data[..8].copy_from_slice(&key_id.to_be_bytes());
        data[8..20].copy_from_slice(&self.base_iv);
        self.zero_next_entry();
        Ok(())
    }

    pub fn path(&self) -> &Path {
        self.mmap.path()
    }

    pub fn path_buf(&self) -> PathBuf {
        self.mmap.path().to_path_buf()
    }

    /// The mapped bytes.
    pub fn data(&self) -> &[u8] {
        self.mmap.data()
    }

    /// Logical size of the file.
    pub fn size(&self) -> u32 {
        self.size
    }

    /// The data key id, 0 when not encrypted.
    pub fn key_id(&self) -> u64 {
        self.data_key.as_ref().map_or(0, |k| k.key_id)
    }

    pub fn encryption_enabled(&self) -> bool {
        self.data_key.is_some()
    }

    /// IV for the entry at `offset`: the base IV followed by the offset.
    fn iv(&self, offset: u32) -> [u8; BLOCK_SIZE] {
        let mut iv = [0u8; BLOCK_SIZE];
        iv[..12].copy_from_slice(&self.base_iv);
        iv[12..].copy_from_slice(&offset.to_be_bytes());
        iv
    }

    pub(crate) fn decrypt_kv(&self, buf: &[u8], offset: u32) -> Result<Vec<u8>> {
        let dk = self.data_key.as_ref().expect("encryption enabled");
        xor_block_alloc(buf, &dk.data, &self.iv(offset))
    }

    /// Appends the encoding of `e`, as written at `offset`, to `buf`.
    /// Returns its length.
    pub fn encode_entry(&self, buf: &mut Vec<u8>, e: &Entry, offset: u32) -> Result<usize> {
        let start = buf.len();
        let h = Header {
            klen: e.key.len() as u32,
            vlen: e.value.len() as u32,
            expires_at: e.expires_at,
            meta: e.meta,
            user_meta: e.user_meta,
        };
        let mut enc = [0u8; Header::MAX_SIZE];
        let n = h.encode(&mut enc);
        buf.extend_from_slice(&enc[..n]);
        match &self.data_key {
            Some(dk) => {
                // Key and value are encrypted as one CTR stream.
                let mut kv = Vec::with_capacity(e.key.len() + e.value.len());
                kv.extend_from_slice(&e.key);
                kv.extend_from_slice(&e.value);
                xor_block_stream(buf, &kv, &dk.data, &self.iv(offset))
                    .context("Error while encoding entry for vlog.")?;
            }
            None => {
                buf.extend_from_slice(&e.key);
                buf.extend_from_slice(&e.value);
            }
        }
        let crc = crc32c::crc32c(&buf[start..]);
        buf.extend_from_slice(&crc.to_be_bytes());
        Ok(buf.len() - start)
    }

    /// Writes `e` at [`LogFile::write_at`] and advances it. `buf` is scratch space.
    pub fn write_entry(&mut self, buf: &mut Vec<u8>, e: &Entry) -> Result<()> {
        buf.clear();
        let n = self.encode_entry(buf, e, self.write_at)?;
        let at = self.write_at as usize;
        let data = self.mmap.data_mut();
        let Some(dst) = data.get_mut(at..at + n) else {
            return Err(Error::corruption(format!(
                "log file {} full: entry of {n} bytes at {at}, size {}",
                self.fid,
                data.len()
            )));
        };
        dst.copy_from_slice(buf);
        self.write_at += n as u32;
        self.zero_next_entry();
        Ok(())
    }

    /// Appends already-encoded bytes at [`LogFile::write_at`], growing the
    /// file if they do not fit (the value log's write; Go does this inline in
    /// `valueLog.write`). Returns the offset they were written at.
    pub fn append(&mut self, buf: &[u8]) -> Result<u32> {
        let start = self.write_at;
        let end = start as u64 + buf.len() as u64;
        if end > u32::MAX as u64 {
            return Err(Error::corruption(format!(
                "log file {} would exceed 4 GiB",
                self.fid
            )));
        }
        if end >= self.mmap.data().len() as u64 {
            self.truncate(end)?;
        }
        self.mmap.data_mut()[start as usize..end as usize].copy_from_slice(buf);
        self.write_at = end as u32;
        self.size = end as u32;
        Ok(start)
    }

    /// Decodes the entry at the start of `buf`, which was read at `offset`.
    /// The CRC is not checked.
    pub fn decode_entry(&self, buf: &[u8], offset: u32) -> Result<Entry> {
        let (h, hlen) = Header::decode(buf)?;
        let kv_len = h.klen as usize + h.vlen as usize;
        let kv = buf
            .get(hlen..hlen + kv_len)
            .ok_or_else(|| Error::corruption("entry shorter than its header says"))?;
        let kv = if self.encryption_enabled() {
            self.decrypt_kv(kv, offset)?
        } else {
            kv.to_vec()
        };
        Ok(entry_from(h, hlen, offset, kv))
    }

    /// The bytes `p` points at, which must lie within the file.
    pub fn read(&self, p: ValuePointer) -> Result<&[u8]> {
        let data = self.mmap.data();
        let (start, end) = (p.offset as u64, p.offset as u64 + p.len as u64);
        // The logical size can be below the mapping after truncation.
        if start >= data.len() as u64 || end > data.len() as u64 || end > self.size as u64 {
            return Err(Error::Eof);
        }
        Ok(&data[start as usize..end as usize])
    }

    /// Zeroes the header-sized region after the last entry, so a replay after
    /// a crash stops there.
    fn zero_next_entry(&mut self) {
        let at = self.write_at as usize;
        let data = self.mmap.data_mut();
        if at < data.len() {
            let end = (at + Header::MAX_SIZE).min(data.len());
            data[at..end].fill(0);
        }
    }

    /// Flushes the mapping to disk.
    pub fn sync(&self) -> Result<()> {
        self.mmap.sync()
    }

    /// Resizes the file to `end` bytes, if it is not that size already.
    pub fn truncate(&mut self, end: u64) -> Result<()> {
        let actual = self
            .mmap
            .file()
            .metadata()
            .with_context(|| format!("while file.stat on file: {}", self.path().display()))?
            .len();
        if actual == end {
            return Ok(());
        }
        if self.mmap.is_read_only() {
            return Err(Error::TruncateNeeded)
                .with_context(|| format!("{} is read-only", self.path().display()));
        }
        self.size = end as u32;
        self.mmap.truncate(end)
    }

    /// Syncs (if `sync_writes`) and truncates the file to `offset` once it is
    /// fully written (Go's `doneWriting`).
    pub fn done_writing(&mut self, offset: u32, sync_writes: bool) -> Result<()> {
        if sync_writes {
            self.sync()
                .with_context(|| format!("Unable to sync value log: {}", self.path().display()))?;
        }
        self.truncate(offset as u64)
            .with_context(|| format!("Unable to truncate file: {}", self.path().display()))
    }

    /// Unmaps and removes the file.
    pub fn delete(self) -> Result<()> {
        self.mmap.delete()
    }

    /// Removes the file while other threads may still hold this `LogFile`
    /// (behind a lock): later reads find no data.
    pub fn delete_in_place(&mut self) -> Result<()> {
        self.size = 0;
        self.write_at = 0;
        self.mmap.delete_in_place()
    }

    /// Syncs, unmaps and closes the file, optionally resizing it first.
    pub fn close(self, max_size: Option<u64>) -> Result<()> {
        self.mmap.close(max_size)
    }

    /// Replays the entries from `offset` (0 = just after the header), calling
    /// `f` for each complete entry: every plain entry, and the entries of each
    /// transaction once its finish marker is seen (the marker itself is not
    /// passed). Stops at the end of the file, at a zeroed, truncated or
    /// corrupt entry, or at an incomplete transaction.
    ///
    /// Returns the offset just past the last entry that was passed to `f`
    /// (or the last finish marker): everything after it can be truncated.
    pub fn iterate(
        &self,
        offset: u32,
        mut f: impl FnMut(&Entry, ValuePointer) -> Result<()>,
    ) -> Result<u32> {
        let offset = if offset == 0 {
            VLOG_HEADER_SIZE
        } else {
            offset
        };
        let data = self.mmap.data();
        let mut record_offset = offset;
        let mut last_commit = 0u64;
        let mut valid_end = offset;
        let mut txn: Vec<(Entry, ValuePointer)> = Vec::new();

        // Ends at the end of the file, or at a truncated, corrupt or zeroed
        // entry.
        while let Some(e) = self.read_entry(data, record_offset)? {
            let vp = ValuePointer {
                fid: self.fid,
                len: (e.hlen + e.key.len() + e.value.len() + CRC_SIZE) as u32,
                offset: e.offset,
            };
            record_offset += vp.len;

            if e.meta & BIT_TXN != 0 {
                let txn_ts = parse_ts(&e.key);
                if last_commit == 0 {
                    last_commit = txn_ts;
                }
                if last_commit != txn_ts {
                    break;
                }
                txn.push((e, vp));
            } else if e.meta & BIT_FIN_TXN != 0 {
                let ts = std::str::from_utf8(&e.value)
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok());
                if ts != Some(last_commit) {
                    break;
                }
                // The transaction is complete: hand over its entries.
                last_commit = 0;
                valid_end = record_offset;
                for (e, vp) in txn.drain(..) {
                    f(&e, vp).with_context(|| {
                        format!("{}: Iteration function", self.path().display())
                    })?;
                }
            } else {
                if last_commit != 0 {
                    // A plain entry inside a transaction (most likely moved by
                    // GC): the transaction is incomplete.
                    break;
                }
                valid_end = record_offset;
                f(&e, vp)
                    .with_context(|| format!("{}: Iteration function", self.path().display()))?;
            }
        }
        Ok(valid_end)
    }

    /// Where the entries of a value log file end, and the offset of the first
    /// damaged part before that, if any. What follows the end is empty, or an
    /// entry that a crash left unfinished.
    ///
    /// Unlike [`LogFile::iterate`], this goes on after a damaged entry: it
    /// looks for the next valid one at every offset. That can also find an
    /// encoded entry inside the value of an unfinished one, which then counts
    /// as damaged: the two cannot be told apart.
    pub fn data_end(&self) -> (u32, Option<u32>) {
        let data = &self.mmap.data()[..self.size as usize];
        let mut end = VLOG_HEADER_SIZE as usize;
        while let Some((kv_end, crc)) = data.get(end..).and_then(entry_bounds)
            && crc == crc32c::crc32c(&data[end..end + kv_end])
        {
            end += kv_end + CRC_SIZE;
        }
        let written = written_len(data);
        if end >= written {
            return (end as u32, None);
        }

        // The last CRC may end in zeros. (If it is 0, and the value ends in
        // zeros too, the entry is missed: a chance of 1 in 2^32.)
        let data = &data[..(written + CRC_SIZE).min(data.len())];
        // From here on, garbage can claim any length, any number of times.
        let entry_len = entry_finder(data);
        let mut damaged = None;
        while let Some(next) =
            (end + 1..written).find(|&at| data[at] & !VLOG_META == 0 && entry_len(at).is_some())
        {
            damaged.get_or_insert(end as u32);
            end = next;
            while let Some(len) = entry_len(end) {
                end += len;
            }
        }
        (end as u32, damaged)
    }

    /// For a memtable WAL whose replay ended at `end`: the offset of a
    /// committed entry after that, if there is one. A crash leaves at most a
    /// transaction without its finish marker and a partial entry there, so
    /// this means that the WAL is damaged (or that a power loss kept later
    /// pages of it but not earlier ones).
    ///
    /// Committed are finish markers and entries outside of transactions.
    /// Like [`LogFile::data_end`], this can mistake an encoded entry inside
    /// the value of an unfinished one for a real one.
    pub fn committed_after(&self, end: u32) -> Option<u32> {
        let data = &self.mmap.data()[..self.size as usize];
        let written = written_len(data);
        let mut at = end as usize;
        if at >= written {
            return None;
        }
        // The last CRC may end in zeros, as in `data_end`.
        let data = &data[..(written + CRC_SIZE).min(data.len())];
        let entry_len = entry_finder(data);
        while at < written {
            let meta = data[at];
            let known = meta & !(VLOG_META | BIT_TXN | BIT_FIN_TXN) == 0;
            match known.then(|| entry_len(at)).flatten() {
                Some(_) if meta & BIT_TXN == 0 => return Some(at as u32),
                Some(len) => at += len,
                None => at += 1,
            }
        }
        None
    }

    /// Whether anything but zeros follows `end`.
    pub fn written_after(&self, end: u32) -> bool {
        written_len(&self.mmap.data()[..self.size as usize]) > end as usize
    }

    /// Reads and checks the entry at `offset` (Go's `safeRead.Entry`).
    /// `Ok(None)` means the end of the valid log: end of file, a truncated
    /// entry, a malformed header or a CRC mismatch. (In Go, a varint that
    /// overflows is an error.)
    fn read_entry(&self, data: &[u8], offset: u32) -> Result<Option<Entry>> {
        let Some(buf) = data.get(offset as usize..) else {
            return Ok(None);
        };
        let Ok(Some((h, hlen))) = read_header(buf) else {
            return Ok(None);
        };
        if !KEY_LEN.contains(&h.klen) {
            return Ok(None);
        }
        let kv_end = hlen + h.klen as usize + h.vlen as usize;
        let Some(crc_bytes) = buf.get(kv_end..kv_end + CRC_SIZE) else {
            return Ok(None);
        };
        let crc = u32::from_be_bytes(crc_bytes.try_into().unwrap());
        if crc != crc32c::crc32c(&buf[..kv_end]) {
            return Ok(None);
        }
        let kv = &buf[hlen..kv_end];
        let kv = if self.encryption_enabled() {
            self.decrypt_kv(kv, offset)?
        } else {
            kv.to_vec()
        };
        Ok(Some(entry_from(h, hlen, offset, kv)))
    }
}

/// For the entry at the start of `buf`: the length of what its CRC covers, and
/// that CRC, not checked. `None` if there cannot be an entry.
fn entry_bounds(buf: &[u8]) -> Option<(usize, u32)> {
    let (h, hlen) = read_header(buf).ok()??;
    if !KEY_LEN.contains(&h.klen) {
        return None;
    }
    let kv_end = hlen + h.klen as usize + h.vlen as usize;
    let crc = buf.get(kv_end..kv_end + CRC_SIZE)?;
    Some((kv_end, u32::from_be_bytes(crc.try_into().unwrap())))
}

/// A function that returns the length of the entry at an offset in `data`, if
/// there is a valid one. It stays fast when garbage claims to be the start of
/// huge entries, at any number of offsets.
fn entry_finder(data: &[u8]) -> impl Fn(usize) -> Option<usize> {
    let crcs = RangeCrc::new(data);
    move |at| {
        let (kv_end, crc) = entry_bounds(data.get(at..)?)?;
        (crc == crcs.crc(at, at + kv_end)).then_some(kv_end + CRC_SIZE)
    }
}

/// The length of `data` without the zeros at its end.
fn written_len(data: &[u8]) -> usize {
    // Files are preallocated, so there can be gigabytes of them.
    static ZEROS: [u8; 1 << 16] = [0; 1 << 16];
    let mut len = data.len();
    for chunk in data.rchunks(ZEROS.len()) {
        if *chunk != ZEROS[..chunk.len()] {
            return len - chunk.iter().rev().take_while(|&&b| b == 0).count();
        }
        len -= chunk.len();
    }
    0
}

fn entry_from(h: Header, hlen: usize, offset: u32, mut kv: Vec<u8>) -> Entry {
    let value = kv.split_off(h.klen as usize);
    Entry {
        key: kv,
        value,
        expires_at: h.expires_at,
        user_meta: h.user_meta,
        meta: h.meta,
        offset,
        hlen,
        ..Default::default()
    }
}

/// Decodes a header like Go's `header.DecodeFrom` over a reader: `Ok(None)` if
/// the input ends first, an error if a varint overflows.
fn read_header(buf: &[u8]) -> Result<Option<(Header, usize)>> {
    if buf.len() < 2 {
        return Ok(None);
    }
    let mut i = 2;
    let mut next = || -> Result<Option<u64>> {
        let mut x = 0u64;
        for (j, &b) in buf[i..].iter().enumerate() {
            if j == MAX_VARINT_LEN64 || (j == MAX_VARINT_LEN64 - 1 && b > 1) {
                return Err(Error::corruption(
                    "binary: varint overflows a 64-bit integer",
                ));
            }
            if b < 0x80 {
                i += j + 1;
                return Ok(Some(x | (b as u64) << (7 * j)));
            }
            x |= ((b & 0x7f) as u64) << (7 * j);
        }
        Ok(None)
    };
    let (Some(klen), Some(vlen), Some(expires_at)) = (next()?, next()?, next()?) else {
        return Ok(None);
    };
    Ok(Some((
        Header {
            // Truncated to u32 like Go.
            klen: klen as u32,
            vlen: vlen as u32,
            expires_at,
            meta: buf[0],
            user_meta: buf[1],
        },
        i,
    )))
}

#[cfg(all(test, not(miri)))]
mod tests {
    use super::*;

    fn registry() -> KeyRegistry {
        KeyRegistry::with_key(pb::DataKey {
            key_id: 1,
            data: vec![7; 16],
            ..Default::default()
        })
    }

    /// [`LogFile::data_end`] the simple and slow way.
    fn naive_data_end(data: &[u8]) -> (u32, Option<u32>) {
        let entry_len = |at: usize| {
            let (kv_end, crc) = entry_bounds(data.get(at..)?)?;
            (crc == crc32c::crc32c(&data[at..at + kv_end])).then_some(kv_end + 4)
        };
        let (mut at, mut end, mut damaged) = (20, 20, None);
        while at < data.len() {
            // Bits 4 to 7 are never set in the value log, but the search only
            // relies on that where it has to guess.
            if let Some(len) = entry_len(at)
                && (at == end || data[at] < 16)
            {
                if at > end {
                    damaged.get_or_insert(end as u32);
                }
                at += len;
                end = at;
            } else {
                at += 1;
            }
        }
        (end as u32, damaged)
    }

    #[test]
    fn data_end_matches_a_naive_search() {
        let registry = registry();
        let lf = LogFile::from_bytes(&[0; 20], &registry).unwrap();
        let mut x = 88_172_645_463_325_252u64;
        let mut below = move |n: usize| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 20) as usize % n
        };
        let mut found = [0; 2];
        for round in 0..3000 {
            let mut file = vec![0; 20];
            let mut starts = vec![];
            for _ in 0..1 + below(7) {
                let mut value: Vec<u8> = (0..below(60)).map(|_| below(256) as u8).collect();
                match below(8) {
                    0 => value.extend([0; 10]),
                    // Encoded entries.
                    1 => value.extend_from_slice(&file[20..]),
                    // Past the step of `RangeCrc`.
                    2 if round % 20 == 0 => value.resize(8000 + below(1000), 5),
                    _ => {}
                }
                let mut e = Entry::new(vec![1; 8 + below(4)], value);
                e.meta = if below(10) == 0 { 16 } else { below(16) as u8 };
                // Often a CRC that ends in a zero.
                let zero_end = below(3) == 0;
                let start = file.len();
                for expires_at in 1.. {
                    e.expires_at = expires_at;
                    file.truncate(start);
                    lf.encode_entry(&mut file, &e, start as u32).unwrap();
                    if !zero_end || file.ends_with(&[0]) {
                        break;
                    }
                }
                starts.push(start);
            }
            for _ in 0..below(3) {
                let at = starts[below(starts.len())];
                let at = (at + below(30)).min(file.len() - 1);
                match below(4) {
                    0 => file[at] ^= 1 << below(8),
                    1 => file[at] = 0xff,
                    2 => {
                        let to = (at + below(50)).min(file.len());
                        file[at..to].fill(0);
                    }
                    _ => file.truncate((at + below(100)).clamp(20, file.len())),
                }
                starts.retain(|&s| s < file.len());
                if starts.is_empty() {
                    break;
                }
            }
            if below(2) == 0 {
                file.resize(file.len() + below(200), 0);
            }
            let want = naive_data_end(&file);
            let got = LogFile::from_bytes(&file, &registry).unwrap().data_end();
            assert_eq!(got, want, "round {round}: {file:?}");
            found[want.1.is_some() as usize] += 1;
        }
        assert!(found.iter().all(|&n| n > 300), "{found:?}");
    }
}
