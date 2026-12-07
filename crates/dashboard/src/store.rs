use std::collections::VecDeque;
use std::sync::Arc;

use parking_lot::Mutex;
use telemetry::frame::{Frame, StreamId};

use crate::FrameEvent;
use crate::view::ViewRegistry;

pub(crate) struct RecentFrames(Vec<Arc<FrameEvent>>);

impl serde::Serialize for RecentFrames {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(Arc::as_ref))
    }
}

pub(crate) struct DashboardStore {
    recent: Mutex<VecDeque<Arc<FrameEvent>>>,
    recent_cap: usize,
    views: Arc<ViewRegistry>,
}

impl DashboardStore {
    pub fn new(recent_cap: usize, views: Arc<ViewRegistry>) -> Self {
        Self {
            recent: Mutex::new(VecDeque::new()),
            recent_cap: recent_cap.max(1),
            views,
        }
    }

    pub fn ingest(&self, stream: &StreamId, frame: &Frame) -> Arc<FrameEvent> {
        let event = Arc::new(FrameEvent::new(stream, frame));
        self.record(Arc::clone(&event));
        self.views.dispatch(stream, frame, &event);
        event
    }

    pub fn publish(&self, event: Arc<FrameEvent>) {
        if let Some((stream, frame)) = event.to_telemetry_parts() {
            self.views.dispatch(&stream, &frame, &event);
        }
        self.record(event);
    }

    pub fn recent_frames(&self) -> RecentFrames {
        RecentFrames(self.recent.lock().iter().cloned().collect())
    }

    fn record(&self, event: Arc<FrameEvent>) {
        let mut recent = self.recent.lock();
        if recent.len() == self.recent_cap {
            recent.pop_front();
        }
        recent.push_back(event);
    }
}
