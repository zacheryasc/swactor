use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::watch;

/// Whether any consumer currently wants live hardware samples.
#[derive(Clone)]
pub struct SamplingDemand(Arc<Audience>);

struct Audience {
    watchers: Mutex<usize>,
    active: watch::Sender<bool>,
}

impl Default for SamplingDemand {
    fn default() -> Self {
        Self::new()
    }
}

impl SamplingDemand {
    pub fn new() -> Self {
        Self(Arc::new(Audience {
            watchers: Mutex::new(0),
            active: watch::channel(false).0,
        }))
    }

    /// Keep sampling active until the returned guard is dropped.
    pub fn acquire(&self) -> SamplingWatcher {
        let mut watchers = self.0.watchers.lock();
        *watchers += 1;
        if *watchers == 1 {
            self.0.active.send_replace(true);
        }
        SamplingWatcher(self.clone())
    }

    /// Observe the current demand and transitions between idle and watched.
    pub fn subscribe(&self) -> watch::Receiver<bool> {
        self.0.active.subscribe()
    }
}

#[must_use = "dropping the watcher releases its sampling demand"]
pub struct SamplingWatcher(SamplingDemand);

impl Drop for SamplingWatcher {
    fn drop(&mut self) {
        let audience = &self.0.0;
        let mut watchers = audience.watchers.lock();
        *watchers -= 1;
        if *watchers == 0 {
            audience.active.send_replace(false);
        }
    }
}
