//! Block compression: Snappy (raw block format) and Zstandard (frames).
//!
//! Go Badger compresses with klauspost's `s2.EncodeSnappy` and `zstd`. The
//! compressed bytes from Rust's `snap` / `zstd` crates differ, but the formats
//! are standard, so each side reads the other's blocks.

use std::io::Read;

use crate::error::{Error, Result};
use crate::options::CompressionType;

/// Compresses `data`. `None` returns a copy.
pub fn compress(ctype: CompressionType, data: &[u8], zstd_level: i32) -> Result<Vec<u8>> {
    match ctype {
        CompressionType::None => Ok(data.to_vec()),
        CompressionType::Snappy => snap::raw::Encoder::new()
            .compress_vec(data)
            .map_err(|e| Error::corruption(format!("snappy compress: {e}"))),
        CompressionType::Zstd => Ok(zstd::bulk::compress(data, zstd_level)?),
    }
}

/// No real block is bigger than this when decompressed: a block is cut at
/// `block_size`, and on disk the entry that crosses it has at most a 1 MiB
/// value.
const MAX_DECOMPRESSED: usize = 256 << 20;

/// Decompresses a block. Output over 256 MiB is an error, so corrupt input
/// cannot make this allocate without bound. (The index's `uncompressed_size`
/// would be a tighter limit, but it wraps at 4 GiB.)
pub fn decompress(ctype: CompressionType, data: &[u8]) -> Result<Vec<u8>> {
    decompress_up_to(ctype, data, MAX_DECOMPRESSED)
}

fn decompress_up_to(ctype: CompressionType, data: &[u8], max_len: usize) -> Result<Vec<u8>> {
    let too_long = || Error::corruption(format!("block decompresses to over {max_len} bytes"));
    match ctype {
        CompressionType::None => Ok(data.to_vec()),
        CompressionType::Snappy => {
            let bad = |e| Error::corruption(format!("failed to decompress (snappy): {e}"));
            // The decoder allocates what the header claims. A 3-byte copy
            // gives at most 64 bytes, so a much bigger claim is a lie.
            let len = snap::raw::decompress_len(data).map_err(bad)?;
            if len > max_len || len / 22 > data.len() {
                return Err(too_long());
            }
            snap::raw::Decoder::new().decompress_vec(data).map_err(bad)
        }
        CompressionType::Zstd => {
            let bad = |e| Error::corruption(format!("failed to decompress (zstd): {e}"));
            let mut out = Vec::new();
            zstd::stream::Decoder::with_buffer(data)
                .map_err(bad)?
                .take(max_len as u64 + 1)
                .read_to_end(&mut out)
                .map_err(bad)?;
            if out.len() > max_len {
                return Err(too_long());
            }
            Ok(out)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore)] // zstd is C code
    fn round_trip() {
        let data: Vec<u8> = b"badger ".iter().copied().cycle().take(10_000).collect();
        for ctype in [
            CompressionType::None,
            CompressionType::Snappy,
            CompressionType::Zstd,
        ] {
            let c = compress(ctype, &data, 1).unwrap();
            if ctype != CompressionType::None {
                assert!(
                    c.len() < data.len() / 10,
                    "{ctype:?} should compress repetitive data"
                );
            }
            assert_eq!(decompress(ctype, &c).unwrap(), data);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)] // zstd is C code
    fn wrong_algorithm_is_an_error() {
        let zstd = compress(CompressionType::Zstd, b"hello hello hello", 1).unwrap();
        assert!(decompress(CompressionType::Snappy, &zstd).is_err());
        assert!(decompress(CompressionType::Zstd, b"not zstd").is_err());
    }

    /// Found by the `table` fuzz target: a few bytes asked for gigabytes.
    #[test]
    #[cfg_attr(miri, ignore)] // zstd is C code
    fn output_is_bounded() {
        // A snappy header claiming 4 GiB - 1.
        let bomb = [0xff, 0xff, 0xff, 0xff, 0x0f, 0, 0];
        assert!(decompress(CompressionType::Snappy, &bomb).is_err());
        let zeros = vec![0u8; 8 << 20];
        for ctype in [CompressionType::Snappy, CompressionType::Zstd] {
            let c = compress(ctype, &zeros, 1).unwrap();
            assert!(decompress_up_to(ctype, &c, zeros.len() - 1).is_err());
            // Even the most compressible data passes the snappy ratio check.
            assert_eq!(decompress_up_to(ctype, &c, zeros.len()).unwrap(), zeros);
        }
    }
}
