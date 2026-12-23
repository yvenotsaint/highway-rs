#![forbid(unsafe_code)]

//! Pure-Rust IEEE 802.3 CRC32 and OKX v5 / BitGet v3 orderbook checksum helper.

const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut rest: &mut [u32] = &mut table;
    let mut byte = 0u32;
    while let Some((entry, tail)) = rest.split_first_mut() {
        let mut c = byte;
        let mut k = 0;
        while k < 8 {
            if c & 1 != 0 {
                c = 0xEDB8_8320 ^ (c >> 1);
            } else {
                c >>= 1;
            }
            k += 1;
        }
        *entry = c;
        rest = tail;
        byte += 1;
    }
    table
};

/// Compute standard IEEE 802.3 CRC32 checksum.
#[inline]
pub fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in bytes {
        let [low, ..] = crc.to_le_bytes();
        // A `u8` is always inside the table.
        let entry = CRC32_TABLE.get(usize::from(low ^ b)).copied();
        crc = entry.unwrap_or_default() ^ (crc >> 8);
    }
    !crc
}

/// Compute OKX v5 / BitGet v3 signed 32-bit CRC32 orderbook checksum over top-25 levels.
///
/// Format: `"bid0_px:bid0_sz:ask0_px:ask0_sz:bid1_px:bid1_sz:..."` (up to 25 per side;
/// if one side has fewer than 25 levels, remaining levels from the other side are appended).
pub fn okx_bitget_book_checksum<'a>(
    bids: impl IntoIterator<Item = (&'a str, &'a str)>,
    asks: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> i32 {
    let mut b_iter = bids.into_iter().take(25);
    let mut a_iter = asks.into_iter().take(25);
    let mut buf = String::with_capacity(512);
    for _ in 0..25 {
        for (px, sz) in [b_iter.next(), a_iter.next()].into_iter().flatten() {
            if !buf.is_empty() {
                buf.push(':');
            }
            buf.push_str(px);
            buf.push(':');
            buf.push_str(sz);
        }
    }
    crc32_ieee(buf.as_bytes()).cast_signed()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_matches_standard_check_vector() {
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn okx_checksum_matches_official_doc_example() {
        // OKX v5 docs example: bids [["3366.1","7"],["3366","6"]], asks [["3366.8","9"],["3368","8"]]
        // String: "3366.1:7:3366.8:9:3366:6:3368:8"
        let expected = crc32_ieee(b"3366.1:7:3366.8:9:3366:6:3368:8") as i32;
        let got = okx_bitget_book_checksum(
            [("3366.1", "7"), ("3366", "6")],
            [("3366.8", "9"), ("3368", "8")],
        );
        assert_eq!(got, expected);
    }
}
