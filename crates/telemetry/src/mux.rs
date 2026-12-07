//! The per-stream mux: the single ordering authority (spec §4.4).
//!
//! Producers submit bytes tagged with a stream-local channel id. The mux accepts
//! payloads into a bounded queue first, then assigns a single monotonic position
//! sequence while draining accepted payloads.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::frame::{ChannelId, Frame, Position, StreamId};

/// A node's single position authority and outgoing telemetry queue.
pub struct Mux {
    stream: StreamId,
    next: AtomicU64,
    dropped: AtomicU64,
    capacity: usize,
    pending: Mutex<Vec<Frame>>,
}

impl Mux {
    /// Create a mux for `stream` with a bounded outgoing queue.
    pub fn new(stream: StreamId, capacity: usize) -> Self {
        let capacity = capacity.clamp(1, 1_048_576);
        Mux {
            stream,
            next: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            capacity,
            pending: Mutex::new(Vec::new()),
        }
    }

    /// Create a mux whose queue is large enough for tests that drain promptly.
    pub fn unbounded(stream: StreamId) -> Self {
        Mux::new(stream, usize::MAX)
    }

    /// The stream this mux produces (spec §2.2, §7.1 ingest key).
    pub fn stream_id(&self) -> &StreamId {
        &self.stream
    }

    /// Submit opaque bytes on a registered channel id.
    pub fn submit(&self, channel: ChannelId, payload: Vec<u8>) -> bool {
        let mut pending = self.pending.lock().expect("telemetry mux poisoned");
        if pending.len() == self.capacity {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        pending.push(Frame {
            channel,
            position: Position(0),
            payload,
        });
        true
    }

    /// Pull all currently queued frames in mux queue order.
    pub fn drain(&self) -> Vec<Frame> {
        let (mut frames, start) = {
            let mut pending = self.pending.lock().expect("telemetry mux poisoned");
            if pending.is_empty() {
                return Vec::new();
            }
            let frames = std::mem::take(&mut *pending);
            let start = self.next.fetch_add(frames.len() as u64, Ordering::Relaxed);
            (frames, start)
        };
        for (offset, frame) in frames.iter_mut().enumerate() {
            frame.position = Position(start + offset as u64);
        }
        frames
    }

    /// How many positions have been assigned while draining accepted frames.
    pub fn assigned(&self) -> u64 {
        self.next.load(Ordering::Relaxed)
    }

    /// How many submissions have been dropped before entering the mux.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}
