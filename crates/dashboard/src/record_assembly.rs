//! Bounded assembly for catalog JSON snapshot publications.
use serde_json::Value;
use std::time::{Duration, Instant};

const SNAPSHOT_BYTES: usize = 1024 * 1024;
const CHUNK_BYTES: usize = 8192;
const MAX_CHUNKS: usize = 129;

/// Retains at most one 1 MiB snapshot for three seconds. Out-of-order chunks are
/// accepted; conflicting duplicates or envelope metadata discard the assembly.
#[derive(Default)]
pub struct RecordAssembly {
    pending: Option<Pending>,
    incomplete: bool,
    completed_seq: Option<u64>,
}
struct Pending {
    id: u64,
    seq: u64,
    mono: u64,
    started: Instant,
    chunks: Vec<Option<String>>,
    remaining: usize,
    bytes: usize,
}
impl RecordAssembly {
    pub fn ingest(&mut self, mut value: Value, now: Instant) -> Option<Value> {
        self.expire(now);
        let seq = value["sample_seq"].as_u64()?;
        if value["schema_version"] != 1
            || self.completed_seq.is_some_and(|completed| seq <= completed)
            || self
                .pending
                .as_ref()
                .is_some_and(|pending| seq < pending.seq)
        {
            return None;
        }
        let mono = value["sample_mono_ns"].as_u64();
        if value.get("chunk_index").is_none() {
            mono?;
            self.pending = None;
            self.incomplete = false;
            self.completed_seq = Some(seq);
            return Some(value);
        }
        self.incomplete = true;
        let id = value["snapshot_id"].as_u64()?;
        let mono = mono?;
        let index = usize::try_from(value["chunk_index"].as_u64()?).ok()?;
        let count = usize::try_from(value["chunk_count"].as_u64()?).ok()?;
        let Value::String(mut data) = value["chunk_data"].take() else {
            return None;
        };
        if count > MAX_CHUNKS || index >= count || data.len() > CHUNK_BYTES {
            return None;
        }
        if self
            .pending
            .as_ref()
            .is_none_or(|pending| seq > pending.seq)
        {
            self.pending = Some(Pending {
                id,
                seq,
                mono,
                started: now,
                chunks: vec![None; count],
                remaining: count,
                bytes: 0,
            });
        }
        let pending = self.pending.as_mut()?;
        if pending.id != id || pending.chunks.len() != count || pending.mono != mono {
            self.pending = None;
            return None;
        }
        if let Some(old) = &pending.chunks[index] {
            if *old != data {
                self.pending = None;
            }
            return None;
        }
        pending.bytes += data.len();
        if pending.bytes > SNAPSHOT_BYTES {
            self.pending = None;
            return None;
        }
        data.shrink_to_fit();
        pending.chunks[index] = Some(data);
        pending.remaining -= 1;
        if pending.remaining != 0 {
            return None;
        }
        let pending = self.pending.take()?;
        let mut chunks = pending.chunks.into_iter().flatten();
        let mut joined = chunks.next()?;
        joined.reserve_exact(pending.bytes - joined.len());
        for chunk in chunks {
            joined.push_str(&chunk);
        }
        let result: Value = serde_json::from_str(&joined).ok()?;
        if result["schema_version"] != 1
            || result["sample_seq"].as_u64() != Some(seq)
            || result["sample_mono_ns"].as_u64() != Some(mono)
        {
            return None;
        }
        self.incomplete = false;
        self.completed_seq = Some(seq);
        Some(result)
    }
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.pending
            .as_ref()
            .map(|p| p.started + Duration::from_secs(3))
    }

    pub fn expire(&mut self, now: Instant) {
        if self.deadline().is_some_and(|at| at < now) {
            self.pending = None;
        }
    }
    pub fn incomplete(&self) -> bool {
        self.incomplete
    }
    /// Conservative retained capacity estimate for a view's shared memory budget.
    pub fn retained_bytes(&self) -> usize {
        self.pending
            .as_ref()
            .map_or(0, |pending| pending.bytes + pending.chunks.capacity() * 32)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn reordered_chunks_assemble_atomically_and_timeout_stays_visible() {
        let now = Instant::now();
        let mut fold = RecordAssembly::default();
        let chunk = |index, data| json!({"schema_version":1,"snapshot_id":2,"sample_seq":2,"sample_mono_ns":20,"chunk_index":index,"chunk_count":2,"chunk_data":data});
        assert!(
            fold.ingest(chunk(1, "\"schema_version\":1,\"sample_mono_ns\":20}"), now)
                .is_none()
        );
        assert!(fold.incomplete());
        assert_eq!(
            fold.ingest(chunk(0, "{\"sample_seq\":2,"), now).unwrap()["sample_seq"],
            2
        );
        assert!(!fold.incomplete());
        assert!(fold.ingest(chunk(0, "{\"sample_seq\":2,"), now).is_none());
        assert!(!fold.incomplete());
        let mut fold = RecordAssembly::default();
        fold.ingest(chunk(0, "{\"sample_seq\":2,"), now);
        fold.expire(now + Duration::from_secs(4));
        assert!(fold.incomplete());
        assert!(
            fold.ingest(
                chunk(1, "\"schema_version\":1,\"sample_mono_ns\":20}"),
                now + Duration::from_secs(4)
            )
            .is_none()
        );
    }

    #[test]
    fn conflicting_id_discards_partial_snapshot() {
        let now = Instant::now();
        let mut fold = RecordAssembly::default();
        let chunk = |id, index, data| json!({"schema_version":1,"snapshot_id":id,"sample_seq":2,"sample_mono_ns":20,"chunk_index":index,"chunk_count":2,"chunk_data":data});
        let first = "{\"schema_version\":1,\"sample_seq\":2,";
        let last = "\"sample_mono_ns\":20}";
        assert!(fold.ingest(chunk(2, 0, first), now).is_none());
        assert!(fold.ingest(chunk(3, 1, last), now).is_none());
        assert!(fold.ingest(chunk(3, 0, first), now).is_none());
        assert!(fold.incomplete());
        assert!(fold.ingest(chunk(3, 1, last), now).is_some());
    }

    #[test]
    fn invalid_snapshot_cannot_consume_sequence() {
        let now = Instant::now();
        let mut fold = RecordAssembly::default();
        let valid = json!({"schema_version":1,"sample_seq":2,"sample_mono_ns":20});
        let chunk = json!({"schema_version":1,"sample_seq":2,"sample_mono_ns":20,
            "snapshot_id":2,"chunk_index":0,"chunk_count":1,
            "chunk_data":"{\"schema_version\":2,\"sample_seq\":2,\"sample_mono_ns\":20}"});
        assert!(fold.ingest(chunk, now).is_none());
        let missing_mono = json!({"schema_version":1,"sample_seq":2});
        assert!(fold.ingest(missing_mono, now).is_none());
        assert!(fold.incomplete());
        assert_eq!(fold.ingest(valid.clone(), now), Some(valid));
        assert!(!fold.incomplete());
    }
}
