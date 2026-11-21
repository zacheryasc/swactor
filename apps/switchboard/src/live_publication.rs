//! Bounded live-record serialization. Producers never wait for consumer capacity.

use serde::Serialize;
use serde_json::{Value, json};
use std::io::{self, Write};

const RECORD_BYTES: usize = 64 * 1024;
const SNAPSHOT_BYTES: usize = 1024 * 1024;
const CHUNK_BYTES: usize = 8192;

struct BoundedBuffer(Vec<u8>);
impl Write for BoundedBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let len = self.0.len() + bytes.len();
        if len > SNAPSHOT_BYTES {
            return Err(io::Error::other("snapshot exceeds publication budget"));
        }
        if len > self.0.capacity() {
            self.0.reserve_exact(len.next_power_of_two() - self.0.len());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Serialize)]
struct Chunk<'a> {
    chunk_count: usize,
    chunk_data: &'a str,
    chunk_index: usize,
    sample_mono_ns: u64,
    sample_seq: u64,
    schema_version: u8,
    snapshot_id: u64,
}

fn chunks(mut text: &str) -> impl Iterator<Item = &str> {
    std::iter::from_fn(move || {
        if text.is_empty() {
            return None;
        }
        let end = text.floor_char_boundary(text.len().min(CHUNK_BYTES));
        let (part, rest) = text.split_at(end);
        text = rest;
        Some(part)
    })
}

/// Return true only if every part was admitted; next complete snapshot repairs loss.
pub(crate) fn publish(
    mut record: Value,
    drops: &mut u64,
    mut submit: impl FnMut(Vec<u8>) -> bool,
) -> bool {
    record["publication_drops"] = (*drops).into();
    let mut buffer = BoundedBuffer(Vec::with_capacity(1024));
    let encoded = serde_json::to_writer(&mut buffer, &record).is_ok();
    let accepted = if encoded && buffer.0.len() <= RECORD_BYTES {
        submit(buffer.0)
    } else {
        let seq = record["sample_seq"].as_u64().unwrap_or(0);
        let mono = record["sample_mono_ns"].as_u64().unwrap_or(0);
        if !encoded {
            *drops = drops.saturating_add(1);
            let error = json!({"schema_version":1,"sample_seq":seq,"sample_mono_ns":mono,
                "available":false,"error":"snapshot exceeds publication budget",
                "publication_drops":*drops});
            let _ = submit(serde_json::to_vec(&error).expect("bounded scalar record"));
            return false;
        }
        let text = std::str::from_utf8(&buffer.0).expect("JSON is UTF-8");
        let count = chunks(text).count();
        chunks(text).enumerate().all(|(index, part)| {
            let chunk = Chunk {
                chunk_count: count,
                chunk_data: part,
                chunk_index: index,
                sample_mono_ns: mono,
                sample_seq: seq,
                schema_version: 1,
                snapshot_id: seq,
            };
            let bytes = serde_json::to_vec(&chunk).expect("bounded JSON string record");
            debug_assert!(bytes.len() <= RECORD_BYTES);
            submit(bytes)
        })
    };
    if !accepted {
        *drops = drops.saturating_add(1);
    }
    accepted
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unicode_chunks_reassemble_with_record_bound() {
        let value = json!({"sample_seq":3,"sample_mono_ns":9,"payload":"界\"\\".repeat(20_000)});
        let mut chunks = Vec::new();
        assert!(publish(value.clone(), &mut 0, |bytes| {
            chunks.push(bytes);
            true
        }));
        let mut text = String::new();
        for bytes in chunks {
            assert!(bytes.len() <= RECORD_BYTES);
            let chunk: Value = serde_json::from_slice(&bytes).unwrap();
            text.push_str(chunk["chunk_data"].as_str().unwrap());
        }
        let restored: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(restored["payload"], value["payload"]);
        assert_eq!(restored["sample_seq"], 3);
    }

    #[test]
    fn queue_loss_stops_partial_snapshot_and_counts_drop() {
        let mut drops = 4;
        let mut submitted = 0;
        assert!(!publish(
            json!({"payload":"x".repeat(100_000)}),
            &mut drops,
            |_| {
                submitted += 1;
                false
            }
        ));
        assert_eq!(submitted, 1);
        assert_eq!(drops, 5);
    }

    #[test]
    fn oversize_snapshot_reports_unavailable_without_large_frame() {
        let mut drops = 0;
        let mut output = Vec::new();
        assert!(!publish(
            json!({"sample_seq":2,"payload":"x".repeat(SNAPSHOT_BYTES)}),
            &mut drops,
            |bytes| {
                output.push(bytes);
                true
            }
        ));
        assert_eq!(drops, 1);
        let value: Value = serde_json::from_slice(&output[0]).unwrap();
        assert_eq!(value["available"], false);
        assert_eq!(value["sample_seq"], 2);
    }
}
