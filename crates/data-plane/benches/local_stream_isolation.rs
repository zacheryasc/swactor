//! `cargo bench -p data-plane --bench local_stream_isolation`
//! Measures one trickle publish → receive per prefilled bulk batch. A rendezvous
//! releases both progress callers together (also used for the idle control);
//! this measures collision latency, not an assumed production arrival rate.

use std::sync::{Arc, Barrier};
use std::time::Instant;

use data_plane::arena::{ArenaConfig, ArenaManager, NodeId};
use data_plane::byte_ring::{ByteRingSpec, Endpoint, RecordKind, Role, attach, install};
use data_plane::namespace::StreamIncarnation;
use data_plane::stream_transport::{
    LocalStreamTransport, StreamSinkRequest, StreamSourceRequest, StreamTransport,
    StreamTransportEvent, StreamTransportNotifier,
};

const BATCH: usize = 1024;
const PAYLOAD: [u8; 256] = [0x5a; 256];
const SAMPLES: usize = 2048;
const WARMUP: usize = 128;

struct IgnoreEvents;

impl StreamTransportNotifier for IgnoreEvents {
    fn notify(&self, _: StreamTransportEvent) {}
}

fn stream(
    arena: &mut ArenaManager,
    transport: &LocalStreamTransport,
    revision: u64,
    capacity: u64,
) -> (StreamIncarnation, Endpoint, Endpoint) {
    let mut ring = |request_id| {
        install(
            arena,
            ByteRingSpec {
                capacity,
                generation: 1,
                alignment: 64,
                request_id,
            },
        )
        .unwrap()
    };
    let source = ring(2 * revision);
    let sink = ring(2 * revision + 1);
    let incarnation = StreamIncarnation {
        authority_epoch: 1,
        revision,
    };
    transport
        .install_sink(StreamSinkRequest {
            incarnation,
            endpoint: attach(arena, sink, Role::Producer).unwrap(),
            notifier: Arc::new(IgnoreEvents),
        })
        .unwrap();
    transport
        .install_source(StreamSourceRequest {
            incarnation,
            peer: transport.descriptor().unwrap(),
            endpoint: attach(arena, source, Role::Consumer).unwrap(),
            notifier: Arc::new(IgnoreEvents),
        })
        .unwrap();
    (
        incarnation,
        attach(arena, source, Role::Producer).unwrap(),
        attach(arena, sink, Role::Consumer).unwrap(),
    )
}

fn arena(node: u64) -> ArenaManager {
    ArenaManager::boot(ArenaConfig {
        node_id: NodeId(node),
        reservation_ceiling: 2 << 20,
        base_alignment: 64,
    })
    .unwrap()
}

fn measure(blocking: &swactor_engine::BlockingWorkSender, with_bulk: bool) {
    let mut trickle_memory = arena(91);
    let mut bulk_memory = arena(92);
    let transport = Arc::new(LocalStreamTransport::new());
    let (id, mut writer, mut reader) = stream(&mut trickle_memory, &transport, 1, 4096);
    let (bulk_id, mut producer, mut consumer) = stream(
        &mut bulk_memory,
        &transport,
        2,
        (BATCH * (PAYLOAD.len() + 5)) as u64,
    );
    let mut latencies = Vec::with_capacity(SAMPLES);
    let ready = Arc::new(Barrier::new(2));
    let start = ready.clone();
    let bulk_transport = transport.clone();
    let worker = blocking
        .submit_joinable(move || {
            let _memory = bulk_memory;
            for _ in 0..SAMPLES + WARMUP {
                if with_bulk {
                    for _ in 0..BATCH {
                        producer.send_record(RecordKind::Data, &PAYLOAD).unwrap();
                    }
                }
                start.wait();
                if with_bulk {
                    bulk_transport.source_progress(bulk_id);
                    for _ in 0..BATCH {
                        consumer.peek_record().unwrap().unwrap().release().unwrap();
                    }
                }
            }
            bulk_transport.terminate(bulk_id);
        })
        .unwrap();
    for i in 0..SAMPLES + WARMUP {
        ready.wait();
        let now = Instant::now();
        writer
            .send_record(RecordKind::Data, &i.to_le_bytes())
            .unwrap();
        transport.source_progress(id);
        reader.peek_record().unwrap().unwrap().release().unwrap();
        if i >= WARMUP {
            latencies.push(now.elapsed().as_nanos());
        }
    }
    worker.join().unwrap();
    transport.terminate(id);
    latencies.sort_unstable();
    let quantile = |percent: usize| latencies[(SAMPLES * percent).div_ceil(100) - 1];
    println!(
        "bulk={with_bulk} samples={SAMPLES} p50_ns={} p99_ns={}",
        quantile(50),
        quantile(99)
    );
}

fn main() {
    let engine = swactor_engine::Engine::new(
        swactor::runtime::RuntimeParts::new(swactor::config::RuntimeConfig::default()),
        swactor_engine::TokioBackend::new(swactor_engine::TokioConfig::default()).unwrap(),
    )
    .unwrap();
    let blocking = engine.handle().blocking_work_sender();
    for with_bulk in [false, true, true, false, false, true] {
        measure(&blocking, with_bulk);
    }
}
