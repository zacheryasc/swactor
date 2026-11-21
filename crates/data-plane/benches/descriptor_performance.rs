#![cfg(target_os = "linux")]

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use data_plane::arena::{ArenaConfig, ArenaManager, NodeId};
use data_plane::byte_ring::{ByteRingSpec, Endpoint, RecordKind, Role, attach, install};

const PAYLOAD_SIZES: [usize; 3] = [4 * 1024, 64 * 1024, 1024 * 1024];

fn endpoints(payload_len: usize) -> (ArenaManager, Endpoint, Endpoint) {
    let mut arena = ArenaManager::boot(ArenaConfig {
        node_id: NodeId(91),
        reservation_ceiling: 2 << 20,
        base_alignment: 64,
    })
    .expect("benchmark arena");
    let handle = install(
        &mut arena,
        ByteRingSpec {
            capacity: (payload_len + 5) as u64,
            generation: 1,
            alignment: 64,
            request_id: 1,
        },
    )
    .expect("benchmark ring");
    let producer = attach(&arena, handle, Role::Producer).expect("benchmark producer");
    let consumer = attach(&arena, handle, Role::Consumer).expect("benchmark consumer");
    (arena, producer, consumer)
}

fn bench_payload_size(criterion: &mut Criterion, payload_len: usize) {
    let payload = vec![0x5a_u8; payload_len];
    let mut destination = vec![0_u8; payload_len];
    let (_arena, mut producer, mut consumer) = endpoints(payload_len);
    let mut group = criterion.benchmark_group("descriptor_stream_read");
    group.throughput(Throughput::Bytes(payload_len as u64));

    group.bench_with_input(
        BenchmarkId::new("partial_allocation_free", payload_len),
        &payload_len,
        |bencher, _| {
            bencher.iter(|| {
                producer
                    .send_record(RecordKind::Data, &payload)
                    .expect("publish payload");
                let cursor = consumer
                    .record_cursor()
                    .expect("read cursor")
                    .expect("committed record");
                let count = consumer
                    .copy_record_range(cursor, 0, &mut destination)
                    .expect("copy payload");
                consumer
                    .release_record_cursor(cursor)
                    .expect("release payload");
                criterion::black_box(count)
            });
        },
    );

    group.bench_with_input(
        BenchmarkId::new("zero_copy_pinned", payload_len),
        &payload_len,
        |bencher, _| {
            bencher.iter(|| {
                producer
                    .send_record(RecordKind::Data, &payload)
                    .expect("publish payload");
                let record = consumer
                    .peek_record()
                    .expect("peek payload")
                    .expect("committed record");
                let (first, second) = record.spans();
                let visible = first.len() + second.len();
                record.release().expect("release payload");
                criterion::black_box(visible)
            });
        },
    );

    group.bench_with_input(
        BenchmarkId::new("legacy_allocating_record", payload_len),
        &payload_len,
        |bencher, _| {
            bencher.iter(|| {
                producer
                    .send_record(RecordKind::Data, &payload)
                    .expect("publish payload");
                let (_, bytes) = consumer
                    .recv_record()
                    .expect("receive payload")
                    .expect("committed record");
                criterion::black_box(bytes)
            });
        },
    );
    group.finish();
}

fn descriptor_stream_throughput(criterion: &mut Criterion) {
    for payload_len in PAYLOAD_SIZES {
        bench_payload_size(criterion, payload_len);
    }
}

criterion_group!(benches, descriptor_stream_throughput);
criterion_main!(benches);
