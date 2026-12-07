use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use swactor::actor::{ActorInterface, Ctx};
use swactor::runtime::{RuntimeConfig, RuntimeParts, SingleThreadRuntime};

struct CountingAllocator;

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

thread_local! {
    static ALLOCATIONS: Cell<Option<usize>> = const { Cell::new(None) };
}

fn record_allocation() {
    if let Some(count) = ALLOCATIONS.get() {
        ALLOCATIONS.set(Some(count + 1));
    }
}

// SAFETY: all requests are forwarded unchanged to the same allocator; the
// counter uses only const-initialized, non-allocating thread-local storage.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_allocation();
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_allocation();
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record_allocation();
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

struct WarmActor;

impl ActorInterface for WarmActor {
    type Incoming = ();
    type Response = ();

    fn on_start(&mut self, ctx: &Ctx) {
        ctx.send(ctx.self_addr(), ()).unwrap();
    }

    fn handle(&mut self, _ctx: &Ctx, (): ()) {}
}

fn one_hot_tick(population: usize) -> usize {
    let parts = RuntimeParts::new(RuntimeConfig::default());
    let runtime = parts.runtime().clone();
    let mut host = SingleThreadRuntime::new(parts);
    let hot = runtime.spawn(WarmActor).unwrap();
    for _ in 1..population {
        runtime.spawn(WarmActor).unwrap();
    }
    host.tick(); // Start with empty mailboxes; on_start schedules one message each.
    host.tick(); // Populate every actor's per-type counters.
    let before = &runtime.metrics().workers[0];
    assert_eq!(before.messages_processed, population as u64);

    runtime.send_to(hot, ()).unwrap();
    ALLOCATIONS.set(Some(0));
    host.tick();
    let allocations = ALLOCATIONS.replace(None).unwrap();

    let after = &runtime.metrics().workers[0];
    assert_eq!(after.messages_processed - before.messages_processed, 1);
    assert_eq!(after.actors_active - before.actors_active, 1);
    assert_eq!(
        after.actors_visited - before.actors_visited,
        population as u64
    );
    allocations
}

#[test]
fn idle_neighbors_do_not_add_tick_allocations() {
    let alone = one_hot_tick(1);
    let among_idle = one_hot_tick(256);
    eprintln!("one hot tick: {alone} allocation(s) alone, {among_idle} among 256 warmed actors");
    assert_eq!(among_idle, alone);
}
