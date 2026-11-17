use std::fmt;

use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolError(pub String);

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ProtocolError {}

pub type Result<T> = std::result::Result<T, ProtocolError>;

fn err(msg: impl Into<String>) -> ProtocolError {
    ProtocolError(msg.into())
}

pub struct Decoder<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Decoder<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub fn rest(&self) -> &'a [u8] {
        &self.buf[self.pos..]
    }

    fn need(&self, n: usize) -> Result<()> {
        if self.remaining() < n {
            Err(err("truncated"))
        } else {
            Ok(())
        }
    }

    pub fn read_u8(&mut self) -> Result<u8> {
        self.need(1)?;
        let v = self.buf[self.pos];
        self.pos += 1;
        Ok(v)
    }

    pub fn read_i8(&mut self) -> Result<i8> {
        Ok(self.read_u8()? as i8)
    }

    /// Look at the next byte without consuming it.
    pub fn peek_u8(&self) -> Option<u8> {
        self.buf.get(self.pos).copied()
    }

    pub fn read_bool(&mut self) -> Result<bool> {
        Ok(self.read_u8()? != 0)
    }

    pub fn read_i16(&mut self) -> Result<i16> {
        self.need(2)?;
        let v = i16::from_be_bytes(self.buf[self.pos..self.pos + 2].try_into().unwrap());
        self.pos += 2;
        Ok(v)
    }

    pub fn read_i32(&mut self) -> Result<i32> {
        self.need(4)?;
        let v = i32::from_be_bytes(self.buf[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        Ok(v)
    }

    pub fn read_u32(&mut self) -> Result<u32> {
        Ok(self.read_i32()? as u32)
    }

    pub fn read_i64(&mut self) -> Result<i64> {
        self.need(8)?;
        let v = i64::from_be_bytes(self.buf[self.pos..self.pos + 8].try_into().unwrap());
        self.pos += 8;
        Ok(v)
    }

    pub fn read_uuid(&mut self) -> Result<Uuid> {
        self.need(16)?;
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(&self.buf[self.pos..self.pos + 16]);
        self.pos += 16;
        Ok(Uuid::from_bytes(bytes))
    }

    pub fn read_exact(&mut self, n: usize) -> Result<&'a [u8]> {
        self.need(n)?;
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    pub fn read_unsigned_varint(&mut self) -> Result<u64> {
        let mut value = 0u64;
        let mut shift = 0;
        for _ in 0..10 {
            let b = self.read_u8()?;
            value |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(value);
            }
            shift += 7;
        }
        Err(err("varint too long"))
    }

    pub fn read_signed_varint(&mut self) -> Result<i32> {
        let n = self.read_unsigned_varint()?;
        Ok(((n >> 1) as i32) ^ -((n & 1) as i32))
    }

    pub fn read_signed_varlong(&mut self) -> Result<i64> {
        let n = self.read_unsigned_varint()?;
        Ok(((n >> 1) as i64) ^ -((n & 1) as i64))
    }

    pub fn read_nullable_string(&mut self) -> Result<Option<String>> {
        let len = self.read_i16()?;
        if len < 0 {
            return Ok(None);
        }
        let bytes = self.read_exact(len as usize)?;
        String::from_utf8(bytes.to_vec()).map(Some).map_err(|_| err("utf8"))
    }

    pub fn read_string(&mut self) -> Result<String> {
        self.read_nullable_string()?
            .ok_or_else(|| err("null string"))
    }

    pub fn read_nullable_bytes(&mut self) -> Result<Option<Vec<u8>>> {
        let len = self.read_i32()?;
        if len < 0 {
            return Ok(None);
        }
        Ok(Some(self.read_exact(len as usize)?.to_vec()))
    }

    pub fn read_bytes(&mut self) -> Result<Vec<u8>> {
        self.read_nullable_bytes()?
            .ok_or_else(|| err("null bytes"))
    }

    pub fn read_compact_string(&mut self) -> Result<String> {
        self.read_compact_nullable_string()?
            .ok_or_else(|| err("null compact string"))
    }

    pub fn read_compact_nullable_string(&mut self) -> Result<Option<String>> {
        let n = self.read_unsigned_varint()?;
        if n == 0 {
            return Ok(None);
        }
        let bytes = self.read_exact((n - 1) as usize)?;
        String::from_utf8(bytes.to_vec()).map(Some).map_err(|_| err("utf8"))
    }

    pub fn read_compact_bytes(&mut self) -> Result<Vec<u8>> {
        self.read_compact_nullable_bytes()?
            .ok_or_else(|| err("null compact bytes"))
    }

    pub fn read_compact_nullable_bytes(&mut self) -> Result<Option<Vec<u8>>> {
        let n = self.read_unsigned_varint()?;
        if n == 0 {
            return Ok(None);
        }
        Ok(Some(self.read_exact((n - 1) as usize)?.to_vec()))
    }

    pub fn read_compact_array_len(&mut self) -> Result<usize> {
        let n = self.read_unsigned_varint()?;
        if n == 0 {
            return Err(err("unexpected null array"));
        }
        Ok((n - 1) as usize)
    }

    pub fn read_compact_nullable_array_len(&mut self) -> Result<Option<usize>> {
        let n = self.read_unsigned_varint()?;
        if n == 0 {
            Ok(None)
        } else {
            Ok(Some((n - 1) as usize))
        }
    }

    pub fn read_array_len(&mut self) -> Result<usize> {
        let n = self.read_i32()?;
        if n < 0 {
            return Err(err("unexpected null array"));
        }
        Ok(n as usize)
    }

    pub fn read_tagged_fields(&mut self) -> Result<()> {
        let n = self.read_unsigned_varint()?;
        for _ in 0..n {
            let _tag = self.read_unsigned_varint()?;
            let len = self.read_unsigned_varint()? as usize;
            self.read_exact(len)?;
        }
        Ok(())
    }
}

pub fn write_unsigned_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let mut b = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            b |= 0x80;
            out.push(b);
        } else {
            out.push(b);
            break;
        }
    }
}

pub fn write_signed_varint(out: &mut Vec<u8>, n: i32) {
    let zz = ((n << 1) ^ (n >> 31)) as u32 as u64;
    write_unsigned_varint(out, zz);
}

pub fn write_signed_varlong(out: &mut Vec<u8>, n: i64) {
    let zz = ((n << 1) ^ (n >> 63)) as u64;
    write_unsigned_varint(out, zz);
}

pub fn write_i8(out: &mut Vec<u8>, v: i8) {
    out.push(v as u8);
}

pub fn write_u8(out: &mut Vec<u8>, v: u8) {
    out.push(v);
}

pub fn write_bool(out: &mut Vec<u8>, v: bool) {
    out.push(u8::from(v));
}

pub fn write_i16(out: &mut Vec<u8>, v: i16) {
    out.extend_from_slice(&v.to_be_bytes());
}

pub fn write_i32(out: &mut Vec<u8>, v: i32) {
    out.extend_from_slice(&v.to_be_bytes());
}

pub fn write_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_be_bytes());
}

pub fn write_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_be_bytes());
}

pub fn write_uuid(out: &mut Vec<u8>, id: Uuid) {
    out.extend_from_slice(id.as_bytes());
}

pub fn write_nullable_string(out: &mut Vec<u8>, s: Option<&str>) {
    match s {
        None => write_i16(out, -1),
        Some(s) => {
            write_i16(out, s.len() as i16);
            out.extend_from_slice(s.as_bytes());
        }
    }
}

pub fn write_string(out: &mut Vec<u8>, s: &str) {
    write_nullable_string(out, Some(s));
}

pub fn write_nullable_bytes(out: &mut Vec<u8>, b: Option<&[u8]>) {
    match b {
        None => write_i32(out, -1),
        Some(b) => {
            write_i32(out, b.len() as i32);
            out.extend_from_slice(b);
        }
    }
}

pub fn write_bytes(out: &mut Vec<u8>, b: &[u8]) {
    write_nullable_bytes(out, Some(b));
}

pub fn write_compact_nullable_string(out: &mut Vec<u8>, s: Option<&str>) {
    match s {
        None => write_unsigned_varint(out, 0),
        Some(s) => {
            write_unsigned_varint(out, s.len() as u64 + 1);
            out.extend_from_slice(s.as_bytes());
        }
    }
}

pub fn write_compact_string(out: &mut Vec<u8>, s: &str) {
    write_compact_nullable_string(out, Some(s));
}

pub fn write_compact_nullable_bytes(out: &mut Vec<u8>, b: Option<&[u8]>) {
    match b {
        None => write_unsigned_varint(out, 0),
        Some(b) => {
            write_unsigned_varint(out, b.len() as u64 + 1);
            out.extend_from_slice(b);
        }
    }
}

pub fn write_compact_bytes(out: &mut Vec<u8>, b: &[u8]) {
    write_compact_nullable_bytes(out, Some(b));
}

pub fn write_compact_array_len(out: &mut Vec<u8>, n: usize) {
    write_unsigned_varint(out, n as u64 + 1);
}

pub fn write_compact_nullable_array_len(out: &mut Vec<u8>, n: Option<usize>) {
    match n {
        None => write_unsigned_varint(out, 0),
        Some(n) => write_compact_array_len(out, n),
    }
}

pub fn write_array_len(out: &mut Vec<u8>, n: usize) {
    write_i32(out, n as i32);
}

pub fn write_tags(out: &mut Vec<u8>) {
    out.push(0);
}

pub fn frame(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + payload.len());
    write_i32(&mut out, payload.len() as i32);
    out.extend_from_slice(payload);
    out
}
