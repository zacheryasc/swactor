use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use atomic_waker::AtomicWaker;
use crossbeam_queue::{ArrayQueue, SegQueue};

pub struct HybridChannel<T> {
    ring: ArrayQueue<T>,
    overflow: SegQueue<T>,
}

impl<T> HybridChannel<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            ring: ArrayQueue::new(capacity),
            overflow: SegQueue::new(),
        }
    }

    pub fn push(&self, value: T) {
        if !self.overflow.is_empty() {
            self.overflow.push(value);
            return;
        }
        if let Err(v) = self.ring.push(value) {
            self.overflow.push(v);
        }
    }

    pub fn pop(&self) -> Option<T> {
        self.ring.pop().or_else(|| self.overflow.pop())
    }

    pub fn len(&self) -> usize {
        self.ring.len() + self.overflow.len()
    }

    pub fn overflow_len(&self) -> usize {
        self.overflow.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ring.is_empty() && self.overflow.is_empty()
    }
}

struct Queue<T> {
    buffer: HybridChannel<T>,
    waker: AtomicWaker,
}

impl<T> Queue<T> {
    fn new(capacity: usize) -> Self {
        Self {
            buffer: HybridChannel::new(capacity),
            waker: AtomicWaker::new(),
        }
    }

    fn push(&self, value: T) {
        self.buffer.push(value);
        self.waker.wake();
    }

    fn try_pop(&self) -> Option<T> {
        self.buffer.pop()
    }

    fn poll_pop(&self, cx: &mut Context<'_>) -> Poll<T> {
        if let Some(value) = self.try_pop() {
            return Poll::Ready(value);
        }

        self.waker.register(cx.waker());

        match self.try_pop() {
            Some(value) => Poll::Ready(value),
            None => Poll::Pending,
        }
    }
}

pub(crate) struct Receiver<T> {
    queue: Arc<Queue<T>>,
}

impl<T> Receiver<T> {
    pub fn new(capacity: usize) -> Self {
        let queue = Arc::new(Queue::new(capacity));

        Self { queue }
    }
    pub fn try_recv(&self) -> Option<T> {
        self.queue.try_pop()
    }

    pub fn poll_recv(&self, cx: &mut Context<'_>) -> Poll<T> {
        self.queue.poll_pop(cx)
    }

    pub fn register(&self, waker: &Waker) {
        self.queue.waker.register(waker);
    }

    pub fn is_empty(&self) -> bool {
        self.queue.buffer.is_empty()
    }

    pub fn len(&self) -> usize {
        self.queue.buffer.len()
    }

    pub fn overflow_len(&self) -> usize {
        self.queue.buffer.overflow_len()
    }

    pub fn new_sender(&self) -> Sender<T> {
        Sender {
            queue: self.queue.clone(),
        }
    }
}

pub(crate) struct Sender<T> {
    queue: Arc<Queue<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
        }
    }
}

impl<T> Sender<T> {
    pub fn send(&self, value: T) {
        self.queue.push(value)
    }
}
