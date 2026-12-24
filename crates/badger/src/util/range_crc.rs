//! [`RangeCrc`]: the CRC32C of any part of a buffer, without reading all of
//! that part. For finding entries in a damaged log, where garbage can look
//! like the start of a gigabyte-long entry, at every byte.

use std::sync::LazyLock;

/// Distance between the stored CRCs.
const STEP: usize = 4096;

/// `ZEROS[k]` is what appending `2^k` zero bytes does to a CRC: a linear map,
/// as its values for the 32 single bits.
static ZEROS: LazyLock<[[u32; 32]; 32]> = LazyLock::new(|| {
    std::array::from_fn(|k| std::array::from_fn(|bit| crc32c::crc32c_combine(1 << bit, 0, 1 << k)))
});

pub struct RangeCrc<'a> {
    data: &'a [u8],
    /// The CRC of the first `i * STEP` bytes.
    prefixes: Vec<u32>,
}

impl<'a> RangeCrc<'a> {
    /// Reads `data` (less than 4 GiB) once.
    pub fn new(data: &'a [u8]) -> Self {
        let mut prefixes = vec![0];
        let mut crc = 0;
        for chunk in data.as_chunks::<STEP>().0 {
            crc = crc32c::crc32c_append(crc, chunk);
            prefixes.push(crc);
        }
        RangeCrc { data, prefixes }
    }

    /// The CRC of `data[start..end]`.
    pub fn crc(&self, start: usize, end: usize) -> u32 {
        if end - start <= 2 * STEP {
            return crc32c::crc32c(&self.data[start..end]);
        }
        let mut crc = self.prefix(start);
        for (k, zeros) in ZEROS.iter().enumerate() {
            if (end - start) >> k & 1 == 1 {
                crc = (0..32)
                    .filter(|bit| crc >> bit & 1 == 1)
                    .fold(0, |sum, bit| sum ^ zeros[bit]);
            }
        }
        crc ^ self.prefix(end)
    }

    fn prefix(&self, end: usize) -> u32 {
        let i = end / STEP;
        crc32c::crc32c_append(self.prefixes[i], &self.data[i * STEP..end])
    }
}

#[cfg(all(test, not(miri)))]
mod tests {
    use super::*;

    #[test]
    fn matches_crc32c() {
        let mut x = 1u32;
        let data: Vec<u8> = (0..100_000)
            .map(|_| {
                x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (x >> 24) as u8
            })
            .collect();
        let crcs = RangeCrc::new(&data);
        for i in 0..2000 {
            let (a, b) = (i * 7919 % 100_001, i * 104_729 % 100_001);
            let (a, b) = (a.min(b), a.max(b));
            assert_eq!(crcs.crc(a, b), crc32c::crc32c(&data[a..b]), "{a}..{b}");
        }
        assert_eq!(crcs.crc(0, data.len()), crc32c::crc32c(&data));
    }
}
