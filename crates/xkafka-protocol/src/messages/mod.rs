mod data;
mod group;
mod quorum;
mod txn;

pub use data::*;
pub use group::*;
pub use quorum::*;
pub use txn::*;

use crate::api::{request_header_flexible, response_header_flexible};
use crate::codec::{
    self, write_compact_array_len, write_i16, write_i32, write_nullable_string, write_tags, Decoder,
    Result,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestHeader {
    pub api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: Option<String>,
}

pub fn encode_request_header(header: &RequestHeader) -> Vec<u8> {
    let mut out = Vec::new();
    write_i16(&mut out, header.api_key);
    write_i16(&mut out, header.api_version);
    write_i32(&mut out, header.correlation_id);
    write_nullable_string(&mut out, header.client_id.as_deref());
    if request_header_flexible(header.api_key, header.api_version) {
        write_tags(&mut out);
    }
    out
}

pub fn decode_request_header(buf: &[u8]) -> Result<(RequestHeader, usize)> {
    let mut dec = Decoder::new(buf);
    let api_key = dec.read_i16()?;
    let api_version = dec.read_i16()?;
    let correlation_id = dec.read_i32()?;
    let client_id = dec.read_nullable_string()?;
    if request_header_flexible(api_key, api_version) {
        dec.read_tagged_fields()?;
    }
    let consumed = buf.len() - dec.remaining();
    Ok((
        RequestHeader {
            api_key,
            api_version,
            correlation_id,
            client_id,
        },
        consumed,
    ))
}

pub fn encode_response(api_key: i16, version: i16, correlation_id: i32, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    write_i32(&mut out, correlation_id);
    if response_header_flexible(api_key, version) {
        write_tags(&mut out);
    }
    out.extend_from_slice(body);
    codec::frame(&out)
}

pub fn decode_response_body<'a>(
    api_key: i16,
    version: i16,
    buf: &'a [u8],
) -> Result<(i32, &'a [u8])> {
    let mut dec = Decoder::new(buf);
    let correlation_id = dec.read_i32()?;
    if response_header_flexible(api_key, version) {
        dec.read_tagged_fields()?;
    }
    let consumed = buf.len() - dec.remaining();
    Ok((correlation_id, &buf[consumed..]))
}

pub(crate) fn finish(dec: &Decoder<'_>) -> Result<()> {
    if dec.remaining() == 0 {
        Ok(())
    } else {
        Err(codec::ProtocolError(format!(
            "{} trailing bytes",
            dec.remaining()
        )))
    }
}

pub(crate) fn write_compact_i32s(out: &mut Vec<u8>, values: &[i32]) {
    write_compact_array_len(out, values.len());
    for value in values {
        write_i32(out, *value);
    }
}

pub(crate) fn read_compact_i32s(dec: &mut Decoder<'_>) -> Result<Vec<i32>> {
    let n = dec.read_compact_array_len()?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(dec.read_i32()?);
    }
    Ok(out)
}

pub(crate) fn unsupported(version: i16) -> codec::ProtocolError {
    codec::ProtocolError(format!("unsupported version {version}"))
}
