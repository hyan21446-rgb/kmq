use crate::codec::{
    self, write_i16, write_i32, write_i64, write_i8, write_signed_varint, write_signed_varlong,
    write_u32, Decoder, Result,
};

pub const MAGIC_V2: i8 = 2;
pub const NO_PRODUCER_ID: i64 = -1;
pub const NO_PRODUCER_EPOCH: i16 = -1;
pub const NO_SEQUENCE: i32 = -1;

const ATTR_COMPRESSION: i16 = 0x07;
const ATTR_TRANSACTIONAL: i16 = 0x10;
const ATTR_CONTROL: i16 = 0x20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    pub key: String,
    pub value: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub timestamp_delta: i64,
    pub offset_delta: i32,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<Header>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordBatch {
    pub base_offset: i64,
    pub partition_leader_epoch: i32,
    pub attributes: i16,
    pub last_offset_delta: i32,
    pub base_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub records: Vec<Record>,
}

impl RecordBatch {
    pub fn new(records: Vec<Record>) -> Self {
        let last = records.last().map(|r| r.offset_delta).unwrap_or(0);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        Self {
            base_offset: 0,
            partition_leader_epoch: -1,
            attributes: 0,
            last_offset_delta: last,
            base_timestamp: now,
            max_timestamp: now,
            producer_id: NO_PRODUCER_ID,
            producer_epoch: NO_PRODUCER_EPOCH,
            base_sequence: NO_SEQUENCE,
            records,
        }
    }

    pub fn is_transactional(&self) -> bool {
        self.attributes & ATTR_TRANSACTIONAL != 0
    }

    pub fn is_control(&self) -> bool {
        self.attributes & ATTR_CONTROL != 0
    }

    pub fn compression(&self) -> i16 {
        self.attributes & ATTR_COMPRESSION
    }

    pub fn next_offset(&self) -> i64 {
        self.base_offset + i64::from(self.last_offset_delta) + 1
    }

    pub fn control_marker(producer_id: i64, producer_epoch: i16, commit: bool) -> Self {
        let kind: i16 = if commit { 0 } else { 1 };
        let mut key = Vec::new();
        write_i16(&mut key, 0);
        write_i16(&mut key, kind);
        let mut value = Vec::new();
        write_i16(&mut value, 0);
        write_i32(&mut value, 0);
        let mut batch = Self::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: Some(key),
            value: Some(value),
            headers: Vec::new(),
        }]);
        batch.attributes = ATTR_CONTROL | ATTR_TRANSACTIONAL;
        batch.producer_id = producer_id;
        batch.producer_epoch = producer_epoch;
        batch.base_sequence = 0;
        batch.last_offset_delta = 0;
        batch
    }

    /// End-transaction marker type: `Some(true)` commit, `Some(false)` abort.
    pub fn control_kind(&self) -> Option<bool> {
        if !self.is_control() {
            return None;
        }
        let key = self.records.first()?.key.as_ref()?;
        if key.len() < 4 {
            return None;
        }
        let kind = i16::from_be_bytes([key[2], key[3]]);
        Some(kind == 0)
    }
}

pub fn encode_batch(batch: &RecordBatch) -> Result<Vec<u8>> {
    // Attribute bits 0-2 name the codec; gzip (1) is the only one defined
    // here, every other value is rejected rather than written unreadable.
    if batch.compression() > 1 {
        return Err(codec::ProtocolError("unsupported compression codec".into()));
    }
    let mut records = Vec::new();
    for record in &batch.records {
        encode_record(&mut records, record);
    }
    let records = if batch.compression() == 1 {
        crate::gzip::gzip_compress(&records)
    } else {
        records
    };
    let mut after_crc = Vec::new();
    write_i16(&mut after_crc, batch.attributes);
    write_i32(&mut after_crc, batch.last_offset_delta);
    write_i64(&mut after_crc, batch.base_timestamp);
    write_i64(&mut after_crc, batch.max_timestamp);
    write_i64(&mut after_crc, batch.producer_id);
    write_i16(&mut after_crc, batch.producer_epoch);
    write_i32(&mut after_crc, batch.base_sequence);
    write_i32(&mut after_crc, batch.records.len() as i32);
    after_crc.extend_from_slice(&records);
    let crc = crc32c::crc32c(&after_crc);
    let mut out = Vec::new();
    write_i64(&mut out, batch.base_offset);
    let batch_length = 4 + 1 + 4 + after_crc.len();
    write_i32(&mut out, batch_length as i32);
    write_i32(&mut out, batch.partition_leader_epoch);
    write_i8(&mut out, MAGIC_V2);
    write_u32(&mut out, crc);
    out.extend_from_slice(&after_crc);
    Ok(out)
}

fn encode_record(out: &mut Vec<u8>, record: &Record) {
    let mut body = Vec::new();
    write_i8(&mut body, 0);
    write_signed_varlong(&mut body, record.timestamp_delta);
    write_signed_varint(&mut body, record.offset_delta);
    write_var_bytes(&mut body, record.key.as_deref());
    write_var_bytes(&mut body, record.value.as_deref());
    write_signed_varint(&mut body, record.headers.len() as i32);
    for header in &record.headers {
        let key = header.key.as_bytes();
        write_signed_varint(&mut body, key.len() as i32);
        body.extend_from_slice(key);
        write_var_bytes(&mut body, header.value.as_deref());
    }
    write_signed_varint(out, body.len() as i32);
    out.extend_from_slice(&body);
}

fn write_var_bytes(out: &mut Vec<u8>, bytes: Option<&[u8]>) {
    match bytes {
        None => write_signed_varint(out, -1),
        Some(b) => {
            write_signed_varint(out, b.len() as i32);
            out.extend_from_slice(b);
        }
    }
}

pub fn encode_batches(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for batch in batches {
        out.extend_from_slice(&encode_batch(batch)?);
    }
    Ok(out)
}

pub fn decode_batches(buf: &[u8]) -> Result<Vec<RecordBatch>> {
    let mut dec = Decoder::new(buf);
    let mut batches = Vec::new();
    while dec.remaining() > 0 {
        batches.push(decode_batch(&mut dec)?);
    }
    Ok(batches)
}

pub fn batch_frame_len(buf: &[u8]) -> Result<usize> {
    if buf.len() < 12 {
        return Err(codec::ProtocolError("short batch".into()));
    }
    let len = i32::from_be_bytes(buf[8..12].try_into().unwrap());
    if len < 0 {
        return Err(codec::ProtocolError("negative batch length".into()));
    }
    Ok(12 + len as usize)
}

fn decode_batch(dec: &mut Decoder<'_>) -> Result<RecordBatch> {
    let start = dec.rest().len();
    let base_offset = dec.read_i64()?;
    let batch_length = dec.read_i32()?;
    if batch_length < 17 {
        return Err(codec::ProtocolError("batch too small".into()));
    }
    let partition_leader_epoch = dec.read_i32()?;
    let magic = dec.read_i8()?;
    if magic != MAGIC_V2 {
        return Err(codec::ProtocolError(format!("unsupported magic {magic}")));
    }
    let crc = dec.read_u32()?;
    let after = dec.rest();
    let crc_len = batch_length as usize - 4 - 1 - 4;
    if after.len() < crc_len {
        return Err(codec::ProtocolError("truncated batch".into()));
    }
    let expect = crc32c::crc32c(&after[..crc_len]);
    if expect != crc {
        return Err(codec::ProtocolError("record batch crc mismatch".into()));
    }
    let attributes = dec.read_i16()?;
    if attributes & ATTR_COMPRESSION > 1 {
        return Err(codec::ProtocolError("unsupported compression codec".into()));
    }
    let last_offset_delta = dec.read_i32()?;
    let base_timestamp = dec.read_i64()?;
    let max_timestamp = dec.read_i64()?;
    let producer_id = dec.read_i64()?;
    let producer_epoch = dec.read_i16()?;
    let base_sequence = dec.read_i32()?;
    let count = dec.read_i32()?;
    if count < 0 {
        return Err(codec::ProtocolError("negative record count".into()));
    }
    // Fixed post-CRC header: attributes..record count, 40 bytes. Everything
    // after it (up to the batch end) is the record stream — for a compressed
    // batch that stream is one gzip member holding the `count` records.
    const HEADER_AFTER_CRC: usize = 2 + 4 + 8 + 8 + 8 + 2 + 4 + 4;
    if crc_len < HEADER_AFTER_CRC {
        return Err(codec::ProtocolError("batch header truncated".into()));
    }
    let payload_len = crc_len - HEADER_AFTER_CRC;
    let mut records = Vec::with_capacity(count as usize);
    if attributes & ATTR_COMPRESSION == 1 {
        let member = dec.read_exact(payload_len)?;
        let inflated = crate::gzip::gzip_decompress(member)?;
        let mut scoped = Decoder::new(&inflated);
        for _ in 0..count {
            records.push(decode_record(&mut scoped)?);
        }
    } else {
        for _ in 0..count {
            records.push(decode_record(dec)?);
        }
    }
    let consumed = start - dec.rest().len();
    let expected = 12 + batch_length as usize;
    if consumed != expected {
        return Err(codec::ProtocolError("batch length mismatch".into()));
    }
    Ok(RecordBatch {
        base_offset,
        partition_leader_epoch,
        attributes,
        last_offset_delta,
        base_timestamp,
        max_timestamp,
        producer_id,
        producer_epoch,
        base_sequence,
        records,
    })
}

fn decode_record(dec: &mut Decoder<'_>) -> Result<Record> {
    let len = dec.read_signed_varint()?;
    if len < 0 {
        return Err(codec::ProtocolError("negative record length".into()));
    }
    let bytes = dec.read_exact(len as usize)?;
    let mut rec = Decoder::new(bytes);
    let _attributes = rec.read_i8()?;
    let timestamp_delta = rec.read_signed_varlong()?;
    let offset_delta = rec.read_signed_varint()?;
    let key = read_var_bytes(&mut rec)?;
    let value = read_var_bytes(&mut rec)?;
    let header_count = rec.read_signed_varint()?;
    if header_count < 0 {
        return Err(codec::ProtocolError("negative header count".into()));
    }
    let mut headers = Vec::with_capacity(header_count as usize);
    for _ in 0..header_count {
        let key_len = rec.read_signed_varint()?;
        if key_len < 0 {
            return Err(codec::ProtocolError("null header key".into()));
        }
        let key_bytes = rec.read_exact(key_len as usize)?;
        let key = String::from_utf8(key_bytes.to_vec())
            .map_err(|_| codec::ProtocolError("header key utf8".into()))?;
        let value = read_var_bytes(&mut rec)?;
        headers.push(Header { key, value });
    }
    Ok(Record {
        timestamp_delta,
        offset_delta,
        key,
        value,
        headers,
    })
}

fn read_var_bytes(dec: &mut Decoder<'_>) -> Result<Option<Vec<u8>>> {
    let len = dec.read_signed_varint()?;
    if len < 0 {
        return Ok(None);
    }
    Ok(Some(dec.read_exact(len as usize)?.to_vec()))
}

/// Rewrite leader-assigned fields. Both sit outside the CRC input.
pub fn assign_batch_offset(raw: &mut [u8], base_offset: i64, leader_epoch: i32) -> Result<()> {
    if raw.len() < 21 {
        return Err(codec::ProtocolError("short batch".into()));
    }
    raw[0..8].copy_from_slice(&base_offset.to_be_bytes());
    raw[12..16].copy_from_slice(&leader_epoch.to_be_bytes());
    Ok(())
}

pub fn read_batch_base_offset(raw: &[u8]) -> Result<i64> {
    if raw.len() < 8 {
        return Err(codec::ProtocolError("short batch".into()));
    }
    Ok(i64::from_be_bytes(raw[0..8].try_into().unwrap()))
}

pub fn read_batch_last_offset_delta(raw: &[u8]) -> Result<i32> {
    // attributes start at byte 21; lastOffsetDelta is the next 4 bytes.
    if raw.len() < 25 {
        return Err(codec::ProtocolError("short batch".into()));
    }
    Ok(i32::from_be_bytes(raw[23..27].try_into().unwrap()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_roundtrip_and_offset_patch() {
        let batch = RecordBatch::new(vec![
            Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: Some(b"a".to_vec()),
                value: Some(b"one".to_vec()),
                headers: vec![Header {
                    key: "h".into(),
                    value: Some(b"v".to_vec()),
                }],
            },
            Record {
                timestamp_delta: 5,
                offset_delta: 1,
                key: None,
                value: None,
                headers: Vec::new(),
            },
        ]);
        let mut raw = encode_batch(&batch).unwrap();
        assign_batch_offset(&mut raw, 40, 3).unwrap();
        let decoded = decode_batches(&raw).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].base_offset, 40);
        assert_eq!(decoded[0].partition_leader_epoch, 3);
        assert_eq!(decoded[0].records.len(), 2);
        assert_eq!(decoded[0].records[0].value.as_deref(), Some(b"one".as_slice()));
        assert_eq!(decoded[0].records[0].headers[0].key, "h");
        assert_eq!(decoded[0].records[1].key, None);
        assert_eq!(decoded[0].next_offset(), 42);
    }

    #[test]
    fn control_marker_kind() {
        let batch = RecordBatch::control_marker(7, 1, false);
        let raw = encode_batch(&batch).unwrap();
        let decoded = decode_batches(&raw).unwrap();
        assert!(decoded[0].is_control());
        assert!(decoded[0].is_transactional());
        assert_eq!(decoded[0].control_kind(), Some(false));
    }

    #[test]
    fn gzip_batch_roundtrips_alongside_plain_batches() {
        let mut batch = RecordBatch::new(vec![
            Record {
                timestamp_delta: 0,
                offset_delta: 0,
                key: Some(b"gz".to_vec()),
                value: Some(vec![0xAB; 5_000]),
                headers: Vec::new(),
            },
            Record {
                timestamp_delta: 1,
                offset_delta: 1,
                key: None,
                value: Some(b"tail".to_vec()),
                headers: vec![Header { key: "k".into(), value: None }],
            },
        ]);
        batch.attributes = 1; // gzip
        let plain = RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(b"plain".to_vec()),
            headers: Vec::new(),
        }]);
        let mut raw = encode_batches(&[batch.clone(), plain]).unwrap();
        assign_batch_offset(&mut raw, 0, 1).unwrap();
        // Decoding a mixed stream must not let the compressed member swallow
        // the following batch: the payload is bounded by the batch length.
        let decoded = decode_batches(&raw).unwrap();
        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].compression(), 1);
        assert_eq!(decoded[0].records.len(), 2);
        assert_eq!(decoded[0].records[0].value.as_deref(), Some(vec![0xAB; 5_000].as_slice()));
        assert_eq!(decoded[0].records[1].headers[0].key, "k");
        assert_eq!(decoded[1].records[0].value.as_deref(), Some(b"plain".as_slice()));
    }

    #[test]
    fn unsupported_codecs_are_rejected() {
        let mut batch = RecordBatch::new(vec![Record {
            timestamp_delta: 0,
            offset_delta: 0,
            key: None,
            value: Some(b"x".to_vec()),
            headers: Vec::new(),
        }]);
        batch.attributes = 2; // snappy: defined by the wire format, not by us
        assert!(encode_batch(&batch).is_err());
    }
}
