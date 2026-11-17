//! Classic consumer protocol subscription and assignment (legacy, not flexible).

use crate::codec::{
    write_array_len, write_i16, write_i32, write_nullable_bytes, write_string, Decoder, Result,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscription {
    pub topics: Vec<String>,
    pub generation_id: i32,
    pub owned: Vec<(String, Vec<i32>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    pub partitions: Vec<(String, Vec<i32>)>,
}

pub fn encode_subscription(sub: &Subscription) -> Vec<u8> {
    let mut out = Vec::new();
    write_i16(&mut out, 2);
    write_string_array(&mut out, &sub.topics);
    write_nullable_bytes(&mut out, None);
    write_topic_partitions(&mut out, &sub.owned);
    write_i32(&mut out, sub.generation_id);
    out
}

pub fn decode_subscription(buf: &[u8]) -> Result<Subscription> {
    let mut dec = Decoder::new(buf);
    let version = dec.read_i16()?;
    let topics = read_string_array(&mut dec)?;
    let _user = dec.read_nullable_bytes()?;
    let owned = if version >= 1 {
        read_topic_partitions(&mut dec)?
    } else {
        Vec::new()
    };
    let generation_id = if version >= 2 { dec.read_i32()? } else { -1 };
    if version >= 3 {
        let _rack = dec.read_nullable_string()?;
    }
    Ok(Subscription {
        topics,
        generation_id,
        owned,
    })
}

pub fn encode_assignment(assignment: &Assignment) -> Vec<u8> {
    let mut out = Vec::new();
    write_i16(&mut out, 2);
    write_topic_partitions(&mut out, &assignment.partitions);
    write_nullable_bytes(&mut out, None);
    out
}

pub fn decode_assignment(buf: &[u8]) -> Result<Assignment> {
    let mut dec = Decoder::new(buf);
    let _version = dec.read_i16()?;
    let partitions = read_topic_partitions(&mut dec)?;
    let _user = dec.read_nullable_bytes()?;
    Ok(Assignment { partitions })
}

fn write_string_array(out: &mut Vec<u8>, values: &[String]) {
    write_array_len(out, values.len());
    for value in values {
        write_string(out, value);
    }
}

fn write_topic_partitions(out: &mut Vec<u8>, topics: &[(String, Vec<i32>)]) {
    write_array_len(out, topics.len());
    for (topic, partitions) in topics {
        write_string(out, topic);
        write_array_len(out, partitions.len());
        for partition in partitions {
            write_i32(out, *partition);
        }
    }
}

fn read_string_array(dec: &mut Decoder<'_>) -> Result<Vec<String>> {
    let n = dec.read_array_len()?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(dec.read_string()?);
    }
    Ok(out)
}

fn read_topic_partitions(dec: &mut Decoder<'_>) -> Result<Vec<(String, Vec<i32>)>> {
    let n = dec.read_array_len()?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let topic = dec.read_string()?;
        let p = dec.read_array_len()?;
        let mut partitions = Vec::with_capacity(p);
        for _ in 0..p {
            partitions.push(dec.read_i32()?);
        }
        out.push((topic, partitions));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_and_assignment_roundtrip() {
        let sub = Subscription {
            topics: vec!["orders".into()],
            generation_id: 3,
            owned: vec![("orders".into(), vec![0, 1])],
        };
        let decoded = decode_subscription(&encode_subscription(&sub)).unwrap();
        assert_eq!(decoded, sub);
        let assignment = Assignment {
            partitions: vec![("orders".into(), vec![1])],
        };
        assert_eq!(
            decode_assignment(&encode_assignment(&assignment)).unwrap(),
            assignment
        );
    }
}
