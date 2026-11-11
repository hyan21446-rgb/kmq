//! Minimal gzip (RFC 1952) + deflate (RFC 1951) support for record-batch
//! compression attribute 1 — the only codec xkafka implements (no compression
//! crates are vendored, so this is self-contained).
//!
//! Decompression is a full inflate (stored, fixed and dynamic Huffman blocks),
//! so batches from real Kafka clients compress with real deflate read fine.
//! Compression emits stored blocks: the format is a legal gzip stream every
//! standard client can read, trading ratio for implementation size.

use crate::codec::{self, Result};

/// CRC-32 (IEEE 802.3, the gzip polynomial) — distinct from the CRC-32C used
/// by the record-batch header, so this has its own table.
fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// Wraps a raw deflate stream into a gzip member (header, CRC-32, ISIZE).
fn gzip_frame(deflated: &[u8], original: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(deflated.len() + 18);
    out.extend_from_slice(&[0x1f, 0x8b, 0x08, 0x00]); // magic, deflate, no flags
    out.extend_from_slice(&[0, 0, 0, 0]); // mtime
    out.extend_from_slice(&[0x00, 0xff]); // no OS convention
    out.extend_from_slice(deflated);
    out.extend_from_slice(&crc32_ieee(original).to_le_bytes());
    out.extend_from_slice(&(original.len() as u32).to_le_bytes());
    out
}

/// Deflate using stored blocks only: legal, incompressible, trivial.
fn deflate_stored(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + 5 * (data.len() / 65_536 + 1));
    if data.is_empty() {
        out.extend_from_slice(&[0x01, 0x00, 0x00, 0xff, 0xff]);
        return out;
    }
    let mut chunks = data.chunks(65_535).peekable();
    while let Some(chunk) = chunks.next() {
        let final_block = chunks.peek().is_none();
        out.push(if final_block { 0x01 } else { 0x00 });
        let len = chunk.len() as u16;
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&(!len).to_le_bytes());
        out.extend_from_slice(chunk);
    }
    out
}

/// Compresses into a gzip member (stored blocks, so no size reduction — the
/// value is emitting a stream any standard gzip reader accepts).
pub fn gzip_compress(data: &[u8]) -> Vec<u8> {
    gzip_frame(&deflate_stored(data), data)
}

struct BitReader<'a> {
    data: &'a [u8],
    pos: usize,
    /// LSB-first bit accumulator; `bits` holds how many low bits are live.
    acc: u32,
    live: u32,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0, acc: 0, live: 0 }
    }

    fn need(&mut self, n: u32) -> Result<()> {
        while self.live < n {
            let byte = *self
                .data
                .get(self.pos)
                .ok_or_else(|| codec::ProtocolError("deflate stream truncated".into()))?;
            self.pos += 1;
            self.acc |= u32::from(byte) << self.live;
            self.live += 8;
        }
        Ok(())
    }

    fn bits(&mut self, n: u32) -> Result<u32> {
        if n == 0 {
            return Ok(0);
        }
        self.need(n)?;
        let value = self.acc & ((1u32 << n) - 1);
        self.acc >>= n;
        self.live -= n;
        Ok(value)
    }

    fn align_to_byte(&mut self) {
        self.acc = 0;
        self.live = 0;
    }
}

/// Canonical Huffman decoder: per-length counts plus symbols sorted by (length,
/// symbol), the encoding every RFC 1951 code length table implies.
struct Huffman {
    counts: [u16; 16],
    symbols: Vec<u16>,
}

impl Huffman {
    fn build(lengths: &[u8]) -> Result<Self> {
        let mut counts = [0u16; 16];
        for &len in lengths {
            if len as usize >= counts.len() {
                return Err(codec::ProtocolError("code length too long".into()));
            }
            counts[len as usize] += 1;
        }
        counts[0] = 0;
        // Over-subscribed or incomplete codes would produce ambiguous or
        // missing symbols; reject them instead of risking an infinite loop.
        let mut left = 1i32;
        for len in 1..16 {
            left <<= 1;
            left -= i32::from(counts[len]);
            if left < 0 {
                return Err(codec::ProtocolError("over-subscribed huffman code".into()));
            }
        }
        let mut offsets = [0u16; 16];
        for len in 1..15 {
            offsets[len + 1] = offsets[len] + counts[len];
        }
        let mut symbols = vec![0u16; lengths.len()];
        for (symbol, &len) in lengths.iter().enumerate() {
            if len != 0 {
                symbols[offsets[len as usize] as usize] = symbol as u16;
                offsets[len as usize] += 1;
            }
        }
        Ok(Self { counts, symbols })
    }

    fn decode(&self, reader: &mut BitReader<'_>) -> Result<u16> {
        let mut code = 0i32;
        let mut first = 0i32;
        let mut index = 0i32;
        for len in 1..16 {
            code |= reader.bits(1)? as i32;
            let count = i32::from(self.counts[len]);
            if code - first < count {
                return Ok(self.symbols[(index + (code - first)) as usize]);
            }
            index += count;
            first = (first + count) << 1;
            code <<= 1;
        }
        Err(codec::ProtocolError("invalid huffman code".into()))
    }
}

/// Length base/extra tables for literal/length symbols 257..285.
const LEN_BASE: [u16; 29] = [
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
    163, 195, 227, 258,
];
const LEN_EXTRA: [u8; 29] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];
/// Distance base/extra tables for symbols 0..29.
const DIST_BASE: [u16; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537,
    2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577,
];
const DIST_EXTRA: [u8; 30] = [
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13, 13,
];
/// Order the code-length alphabet is transmitted in (RFC 1951 §3.2.7).
const CL_ORDER: [usize; 19] = [16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15];

/// Inflates one deflate stream (the body of a gzip member).
fn inflate(data: &[u8]) -> Result<Vec<u8>> {
    let mut reader = BitReader::new(data);
    let mut out = Vec::new();
    loop {
        let final_block = reader.bits(1)? == 1;
        match reader.bits(2)? {
            0 => {
                // Stored: realign, LEN/NLEN, raw copy.
                reader.align_to_byte();
                let len = reader.bits(16)? as usize;
                let nlen = reader.bits(16)? as usize;
                if len != (!nlen & 0xFFFF) {
                    return Err(codec::ProtocolError("stored block length mismatch".into()));
                }
                for _ in 0..len {
                    out.push(reader.bits(8)? as u8);
                }
            }
            1 => {
                // Fixed Huffman tables (RFC 1951 §3.2.6).
                let mut lengths = [0u8; 288];
                for (symbol, len) in lengths.iter_mut().enumerate() {
                    *len = match symbol {
                        0..=143 => 8,
                        144..=255 => 9,
                        256..=279 => 7,
                        _ => 8,
                    };
                }
                inflate_block(&mut reader, &Huffman::build(&lengths)?, &Huffman::build(&[5u8; 30])?, &mut out)?;
            }
            2 => {
                // Dynamic tables: code-length alphabet decodes the two tables.
                let hlit = reader.bits(5)? as usize + 257;
                let hdist = reader.bits(5)? as usize + 1;
                let hclen = reader.bits(4)? as usize + 4;
                if hlit > 286 || hdist > 30 {
                    return Err(codec::ProtocolError("dynamic table too large".into()));
                }
                let mut cl_lengths = [0u8; 19];
                for &slot in CL_ORDER.iter().take(hclen) {
                    cl_lengths[slot] = reader.bits(3)? as u8;
                }
                let cl_tree = Huffman::build(&cl_lengths)?;
                let mut lengths = vec![0u8; hlit + hdist];
                let mut index = 0;
                while index < lengths.len() {
                    let symbol = cl_tree.decode(&mut reader)?;
                    match symbol {
                        0..=15 => {
                            lengths[index] = symbol as u8;
                            index += 1;
                        }
                        16 => {
                            if index == 0 {
                                return Err(codec::ProtocolError("repeat with no previous length".into()));
                            }
                            let previous = lengths[index - 1];
                            let repeat = 3 + reader.bits(2)? as usize;
                            for _ in 0..repeat {
                                if index >= lengths.len() {
                                    return Err(codec::ProtocolError("length repeat overflow".into()));
                                }
                                lengths[index] = previous;
                                index += 1;
                            }
                        }
                        17 => {
                            let repeat = 3 + reader.bits(3)? as usize;
                            index += repeat;
                        }
                        18 => {
                            let repeat = 11 + reader.bits(7)? as usize;
                            index += repeat;
                        }
                        _ => return Err(codec::ProtocolError("invalid code length symbol".into())),
                    }
                }
                if index > lengths.len() {
                    return Err(codec::ProtocolError("length table overflow".into()));
                }
                let lit_tree = Huffman::build(&lengths[..hlit])?;
                let dist_tree = Huffman::build(&lengths[hlit..])?;
                inflate_block(&mut reader, &lit_tree, &dist_tree, &mut out)?;
            }
            _ => return Err(codec::ProtocolError("invalid block type".into())),
        }
        if final_block {
            return Ok(out);
        }
    }
}

fn inflate_block(
    reader: &mut BitReader<'_>,
    lit: &Huffman,
    dist: &Huffman,
    out: &mut Vec<u8>,
) -> Result<()> {
    loop {
        let symbol = lit.decode(reader)?;
        match symbol {
            0..=255 => out.push(symbol as u8),
            256 => return Ok(()),
            257..=285 => {
                let slot = (symbol - 257) as usize;
                let length = LEN_BASE[slot] as usize + reader.bits(u32::from(LEN_EXTRA[slot]))? as usize;
                let dist_symbol = dist.decode(reader)? as usize;
                if dist_symbol >= DIST_BASE.len() {
                    return Err(codec::ProtocolError("invalid distance symbol".into()));
                }
                let distance = DIST_BASE[dist_symbol] as usize
                    + reader.bits(u32::from(DIST_EXTRA[dist_symbol]))? as usize;
                if distance > out.len() {
                    return Err(codec::ProtocolError("distance before start".into()));
                }
                let start = out.len() - distance;
                for offset in 0..length {
                    let byte = out[start + offset];
                    out.push(byte);
                }
            }
            _ => return Err(codec::ProtocolError("invalid literal/length symbol".into())),
        }
    }
}

/// Decompresses a gzip member, verifying the CRC-32 and ISIZE trailers.
pub fn gzip_decompress(input: &[u8]) -> Result<Vec<u8>> {
    if input.len() < 18 || input[0] != 0x1f || input[1] != 0x8b {
        return Err(codec::ProtocolError("not a gzip member".into()));
    }
    if input[2] != 0x08 {
        return Err(codec::ProtocolError("unsupported compression method".into()));
    }
    let flags = input[3];
    if flags & 0xE0 != 0 {
        return Err(codec::ProtocolError("reserved gzip flags".into()));
    }
    let mut pos = 10; // magic + method + flags + mtime + xfl + os
    if flags & 0x04 != 0 {
        // FEXTRA
        if input.len() < pos + 2 {
            return Err(codec::ProtocolError("truncated gzip extra".into()));
        }
        let xlen = u16::from_le_bytes([input[pos], input[pos + 1]]) as usize;
        pos += 2 + xlen;
    }
    for mask in [0x08u8, 0x10] {
        // FNAME, FCOMMENT: zero-terminated
        if flags & mask != 0 {
            while input.get(pos).is_some_and(|byte| *byte != 0) {
                pos += 1;
            }
            pos += 1;
        }
    }
    if flags & 0x02 != 0 {
        pos += 2; // FHCRC
    }
    if pos + 8 >= input.len() {
        return Err(codec::ProtocolError("truncated gzip member".into()));
    }
    let deflated = &input[pos..input.len() - 8];
    let output = inflate(deflated)?;
    let trailer = &input[input.len() - 8..];
    let expect_crc = u32::from_le_bytes(trailer[0..4].try_into().unwrap());
    let expect_len = u32::from_le_bytes(trailer[4..8].try_into().unwrap());
    if crc32_ieee(&output) != expect_crc {
        return Err(codec::ProtocolError("gzip crc mismatch".into()));
    }
    if output.len() as u32 != expect_len {
        return Err(codec::ProtocolError("gzip length mismatch".into()));
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_gzip_roundtrips_across_block_boundaries() {
        for size in [0usize, 1, 100, 65_535, 65_536, 200_000] {
            let data: Vec<u8> = (0..size).map(|index| (index % 251) as u8).collect();
            let compressed = gzip_compress(&data);
            let decompressed = gzip_decompress(&compressed).expect("decompress");
            assert_eq!(decompressed, data, "round trip at {size} bytes");
        }
    }

    /// Vectors produced by the system gzip (real deflate, dynamic Huffman):
    /// reading what real Kafka clients send is the point of the decompressor.
    #[test]
    fn real_deflate_streams_decompress() {
        let vector = hex("1f8b08002512f36a0003cb48cdc9c95748cecf2d284a2d2e4e4d5128cf2fca490100a12d945316000000");
        assert_eq!(
            gzip_decompress(&vector).expect("fixed/dynamic vector decodes"),
            b"hello compressed world".to_vec()
        );
        let vector = hex("1f8b08002512f36a0203abc84e4ccb4e040005ac2dcb06000000");
        assert_eq!(gzip_decompress(&vector).expect("second vector decodes"), b"xkafka".to_vec());
    }

    #[test]
    fn corrupt_trailers_and_truncation_are_rejected() {
        let compressed = gzip_compress(b"payload");
        let mut bad_crc = compressed.clone();
        let last = bad_crc.len() - 6;
        bad_crc[last] ^= 0xFF;
        assert!(gzip_decompress(&bad_crc).is_err(), "bad crc rejected");
        assert!(gzip_decompress(&compressed[..compressed.len() - 4]).is_err(), "truncated rejected");
        assert!(gzip_decompress(b"not gzip at all").is_err(), "magic rejected");
    }

    #[test]
    fn crc32_ieee_matches_the_known_vector() {
        // CRC-32 of "123456789" — the canonical check value.
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
    }

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).expect("hex digit"))
            .collect()
    }
}
