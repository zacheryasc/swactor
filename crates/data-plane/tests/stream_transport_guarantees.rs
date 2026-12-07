#![cfg(target_os = "linux")]

use std::sync::Arc;

use data_plane::arena::{ArenaConfig, ArenaManager, NodeId};
use data_plane::byte_ring::{ByteRingSpec, Endpoint, RecordKind, Role, attach, install};
use data_plane::namespace::StreamIncarnation;
use data_plane::stream_transport::{
    LocalStreamTransport, StreamSinkRequest, StreamSourceRequest, StreamTransport,
    StreamTransportEvent, StreamTransportNotifier,
};
use parking_lot::Mutex;
use proptest::prelude::*;

#[derive(Default)]
struct Events(Mutex<Vec<StreamTransportEvent>>);

impl StreamTransportNotifier for Events {
    fn notify(&self, event: StreamTransportEvent) {
        self.0.lock().push(event);
    }
}

fn arena(node: u64) -> ArenaManager {
    ArenaManager::boot(ArenaConfig {
        node_id: NodeId(node),
        reservation_ceiling: 1 << 20,
        base_alignment: 64,
    })
    .expect("arena")
}

#[test]
fn local_transport_preserves_order_backpressure_and_eof() {
    let mut source_arena = arena(1);
    let source_handle = install(
        &mut source_arena,
        ByteRingSpec {
            capacity: 32,
            generation: 1,
            alignment: 64,
            request_id: 1,
        },
    )
    .expect("source ring");
    let mut destination_arena = arena(2);
    let destination_handle = install(
        &mut destination_arena,
        ByteRingSpec {
            capacity: 16,
            generation: 2,
            alignment: 64,
            request_id: 2,
        },
    )
    .expect("destination ring");

    let mut writer = attach(&source_arena, source_handle, Role::Producer).expect("writer");
    let source_pump = attach(&source_arena, source_handle, Role::Consumer).expect("source pump");
    let destination_pump =
        attach(&destination_arena, destination_handle, Role::Producer).expect("destination pump");
    let mut reader =
        attach(&destination_arena, destination_handle, Role::Consumer).expect("reader");

    let transport = LocalStreamTransport::new();
    let incarnation = StreamIncarnation {
        authority_epoch: 7,
        revision: 11,
    };
    let source_events = Arc::new(Events::default());
    let sink_events = Arc::new(Events::default());
    transport
        .install_sink(StreamSinkRequest {
            incarnation,
            endpoint: destination_pump,
            notifier: sink_events.clone(),
        })
        .expect("install sink");
    transport
        .install_source(StreamSourceRequest {
            incarnation,
            peer: transport.descriptor().expect("descriptor"),
            endpoint: source_pump,
            notifier: source_events.clone(),
        })
        .expect("install source");
    assert!(
        source_events
            .0
            .lock()
            .contains(&StreamTransportEvent::Ready)
    );
    assert!(sink_events.0.lock().contains(&StreamTransportEvent::Ready));

    writer
        .send_record(RecordKind::Data, b"first")
        .expect("write first");
    transport.source_progress(incarnation);
    writer
        .send_record(RecordKind::Data, b"next!")
        .expect("write second");
    transport.source_progress(incarnation);

    assert_eq!(
        reader.recv_record().expect("read first"),
        Some((RecordKind::Data, b"first".to_vec()))
    );
    assert_eq!(reader.recv_record().expect("second remains upstream"), None);
    transport.sink_progress(incarnation);
    assert_eq!(
        reader.recv_record().expect("read second"),
        Some((RecordKind::Data, b"next!".to_vec()))
    );

    writer.send_record(RecordKind::Eof, b"").expect("write eof");
    transport.source_progress(incarnation);
    assert_eq!(
        reader.recv_record().expect("read eof"),
        Some((RecordKind::Eof, Vec::new()))
    );
    transport.terminate(incarnation);
    transport.sink_progress(incarnation);
    for events in [&source_events, &sink_events] {
        let events = events.0.lock();
        assert_eq!(events.last(), Some(&StreamTransportEvent::Quiesced));
        assert_eq!(
            events
                .iter()
                .filter(|event| **event == StreamTransportEvent::Quiesced)
                .count(),
            1
        );
    }
}

#[test]
fn local_transport_fault_reports_quiescence_once_and_releases_endpoints() {
    let mut memory = arena(3);
    let source = install(
        &mut memory,
        ByteRingSpec {
            capacity: 32,
            generation: 1,
            alignment: 64,
            request_id: 1,
        },
    )
    .unwrap();
    let sink = install(
        &mut memory,
        ByteRingSpec {
            capacity: 32,
            generation: 1,
            alignment: 64,
            request_id: 2,
        },
    )
    .unwrap();
    let mut writer = attach(&memory, source, Role::Producer).unwrap();
    writer.send_record(RecordKind::Data, b"payload").unwrap();
    let transport = LocalStreamTransport::new();
    let incarnation = StreamIncarnation {
        authority_epoch: 1,
        revision: 1,
    };
    let source_events = Arc::new(Events::default());
    let sink_events = Arc::new(Events::default());
    // A wrongly supplied sink endpoint makes the actual transfer fail.
    transport
        .install_sink(StreamSinkRequest {
            incarnation,
            endpoint: attach(&memory, sink, Role::Consumer).unwrap(),
            notifier: sink_events.clone(),
        })
        .unwrap();
    transport
        .install_source(StreamSourceRequest {
            incarnation,
            peer: transport.descriptor().unwrap(),
            endpoint: attach(&memory, source, Role::Consumer).unwrap(),
            notifier: source_events.clone(),
        })
        .unwrap();
    transport.terminate(incarnation);
    transport.source_progress(incarnation);
    transport.sink_progress(incarnation);
    for events in [&source_events, &sink_events] {
        assert!(matches!(
            events.0.lock().as_slice(),
            [
                StreamTransportEvent::Ready,
                StreamTransportEvent::Fault(_),
                StreamTransportEvent::Quiesced,
            ]
        ));
    }
    // Reusing the identity can acquire both endpoints: the failed transfer
    // retained neither registration and cannot consume later progress.
    transport
        .install_sink(StreamSinkRequest {
            incarnation,
            endpoint: attach(&memory, sink, Role::Producer).unwrap(),
            notifier: sink_events,
        })
        .unwrap();
    transport
        .install_source(StreamSourceRequest {
            incarnation,
            peer: transport.descriptor().unwrap(),
            endpoint: attach(&memory, source, Role::Consumer).unwrap(),
            notifier: source_events,
        })
        .unwrap();
    let mut reader = attach(&memory, sink, Role::Consumer).unwrap();
    assert_eq!(
        reader.recv_record().unwrap(),
        Some((RecordKind::Data, b"payload".to_vec()))
    );
    transport.terminate(incarnation);
}

fn pair(arena: &mut ArenaManager, request_id: u64) -> (Endpoint, Endpoint) {
    let ring = install(
        arena,
        ByteRingSpec {
            capacity: 64,
            generation: 1,
            alignment: 64,
            request_id,
        },
    )
    .unwrap();
    (
        attach(arena, ring, Role::Producer).unwrap(),
        attach(arena, ring, Role::Consumer).unwrap(),
    )
}

struct Callback<F>(F);

impl<F: Fn(StreamTransportEvent) + Send + Sync + 'static> StreamTransportNotifier for Callback<F> {
    fn notify(&self, event: StreamTransportEvent) {
        self.0(event);
    }
}

#[test]
fn reentrant_terminate_cannot_overtake_committed_notifications() {
    use StreamTransportEvent::{CapacityAvailable, DataAvailable, Quiesced, Ready};

    let mut memory = arena(4);
    let (mut writer, source) = pair(&mut memory, 1);
    let (sink, mut reader) = pair(&mut memory, 2);
    writer.send_record(RecordKind::Data, b"published").unwrap();
    let incarnation = StreamIncarnation {
        authority_epoch: 1,
        revision: 1,
    };
    let transport = Arc::new(LocalStreamTransport::new());
    let from_callback = Arc::downgrade(&transport);
    let source_events = Arc::new(Events::default());
    let observed = source_events.clone();
    let sink_events = Arc::new(Events::default());
    transport
        .install_sink(StreamSinkRequest {
            incarnation,
            endpoint: sink,
            notifier: sink_events.clone(),
        })
        .unwrap();
    transport
        .install_source(StreamSourceRequest {
            incarnation,
            peer: transport.descriptor().unwrap(),
            endpoint: source,
            notifier: Arc::new(Callback(move |event| {
                let ready = event == Ready;
                observed.notify(event);
                if ready {
                    from_callback.upgrade().unwrap().terminate(incarnation);
                }
            })),
        })
        .unwrap();
    assert_eq!(
        reader.recv_record().unwrap(),
        Some((RecordKind::Data, b"published".to_vec()))
    );
    assert_eq!(
        *source_events.0.lock(),
        [Ready, CapacityAvailable, Quiesced]
    );
    assert_eq!(*sink_events.0.lock(), [Ready, DataAvailable, Quiesced]);
}

#[test]
fn reinstall_while_old_termination_is_delivering_quiescence() {
    use StreamTransportEvent::{CapacityAvailable, DataAvailable, Quiesced, Ready};

    let engine = swactor_engine::Engine::new(
        swactor::runtime::RuntimeParts::new(swactor::config::RuntimeConfig::default()),
        swactor_engine::TokioBackend::new(swactor_engine::TokioConfig::default()).unwrap(),
    )
    .unwrap();
    let mut old_memory = arena(5);
    let (_, old_source) = pair(&mut old_memory, 1);
    let (old_sink, _) = pair(&mut old_memory, 2);
    let incarnation = StreamIncarnation {
        authority_epoch: 1,
        revision: 1,
    };
    let transport = Arc::new(LocalStreamTransport::new());
    let old_sink_events = Arc::new(Events::default());
    transport
        .install_sink(StreamSinkRequest {
            incarnation,
            endpoint: old_sink,
            notifier: old_sink_events.clone(),
        })
        .unwrap();
    let (entered, quiesced) = std::sync::mpsc::sync_channel(0);
    let (resume, paused) = std::sync::mpsc::sync_channel(0);
    let paused = Mutex::new(paused);
    let old_source_events = Arc::new(Events::default());
    let observed = old_source_events.clone();
    transport
        .install_source(StreamSourceRequest {
            incarnation,
            peer: transport.descriptor().unwrap(),
            endpoint: old_source,
            notifier: Arc::new(Callback(move |event| {
                let terminal = event == Quiesced;
                observed.notify(event);
                if terminal {
                    entered.send(()).unwrap();
                    paused.lock().recv().unwrap();
                }
            })),
        })
        .unwrap();
    let terminating = transport.clone();
    let worker = engine
        .handle()
        .blocking_work_sender()
        .submit_joinable(move || terminating.terminate(incarnation))
        .unwrap();
    quiesced.recv().unwrap();
    assert!(!transport.source_has_capacity(incarnation));
    assert!(!transport.sink_has_data(incarnation));
    // The first Quiesced already permits reclaiming the old mapping even
    // though the old termination call is still inside user code.
    drop(old_memory);
    let mut replacement = arena(6);
    let (mut writer, source) = pair(&mut replacement, 1);
    let (sink, mut reader) = pair(&mut replacement, 2);
    let source_events = Arc::new(Events::default());
    let sink_events = Arc::new(Events::default());
    transport
        .install_source(StreamSourceRequest {
            incarnation,
            peer: transport.descriptor().unwrap(),
            endpoint: source,
            notifier: source_events.clone(),
        })
        .unwrap();
    transport
        .install_sink(StreamSinkRequest {
            incarnation,
            endpoint: sink,
            notifier: sink_events.clone(),
        })
        .unwrap();
    resume.send(()).unwrap();
    worker.join().unwrap();
    writer
        .send_record(RecordKind::Data, b"replacement")
        .unwrap();
    transport.source_progress(incarnation);
    assert_eq!(
        reader.recv_record().unwrap(),
        Some((RecordKind::Data, b"replacement".to_vec()))
    );
    transport.terminate(incarnation);
    transport.terminate(incarnation);
    assert_eq!(*old_source_events.0.lock(), [Ready, Quiesced]);
    assert_eq!(*old_sink_events.0.lock(), [Ready, Quiesced]);
    assert_eq!(
        *source_events.0.lock(),
        [Ready, CapacityAvailable, Quiesced]
    );
    assert_eq!(*sink_events.0.lock(), [Ready, DataAvailable, Quiesced]);
}

#[test]
fn local_transport_rejects_a_descriptor_from_another_backend() {
    let first = LocalStreamTransport::new();
    let second = LocalStreamTransport::new();
    assert_ne!(
        first.descriptor().expect("first descriptor"),
        second.descriptor().expect("second descriptor")
    );
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 32,
        max_shrink_iters: 256,
        ..ProptestConfig::default()
    })]

    #[test]
    fn randomized_payloads_preserve_exact_bytes(
        payload in prop::collection::vec(any::<u8>(), 0..4096),
        raw_capacity in 16_u8..128,
        chunk_seeds in prop::collection::vec(1_u8..=255, 1..32),
    ) {
        let capacity = u64::from(raw_capacity);
        let mut source_arena = arena(21);
        let source_handle = install(
            &mut source_arena,
            ByteRingSpec {
                capacity,
                generation: 1,
                alignment: 64,
                request_id: 1,
            },
        ).expect("source ring");
        let mut destination_arena = arena(22);
        let destination_handle = install(
            &mut destination_arena,
            ByteRingSpec {
                capacity,
                generation: 2,
                alignment: 64,
                request_id: 2,
            },
        ).expect("destination ring");
        let mut writer = attach(&source_arena, source_handle, Role::Producer).expect("writer");
        let source_pump = attach(&source_arena, source_handle, Role::Consumer).expect("source pump");
        let destination_pump =
            attach(&destination_arena, destination_handle, Role::Producer).expect("destination pump");
        let mut reader =
            attach(&destination_arena, destination_handle, Role::Consumer).expect("reader");
        let transport = LocalStreamTransport::new();
        let incarnation = StreamIncarnation {
            authority_epoch: 3,
            revision: 9,
        };
        transport.install_sink(StreamSinkRequest {
            incarnation,
            endpoint: destination_pump,
            notifier: Arc::new(Events::default()),
        }).expect("sink");
        transport.install_source(StreamSourceRequest {
            incarnation,
            peer: transport.descriptor().expect("descriptor"),
            endpoint: source_pump,
            notifier: Arc::new(Events::default()),
        }).expect("source");

        let max_chunk = capacity as usize - 5;
        let mut offset = 0;
        let mut seed_index = 0;
        let mut observed = Vec::new();
        while offset < payload.len() {
            let chunk_len = usize::from(chunk_seeds[seed_index % chunk_seeds.len()])
                .min(max_chunk)
                .min(payload.len() - offset);
            seed_index += 1;
            loop {
                match writer.send_record(
                    RecordKind::Data,
                    &payload[offset..offset + chunk_len],
                ) {
                    Ok(()) => break,
                    Err(data_plane::byte_ring::FlowError::InsufficientSpace { .. }) => {
                        if let Some((RecordKind::Data, bytes)) =
                            reader.recv_record().expect("drain destination")
                        {
                            observed.extend(bytes);
                            transport.sink_progress(incarnation);
                        } else {
                            transport.source_progress(incarnation);
                        }
                    }
                    Err(error) => panic!("unexpected source error: {error:?}"),
                }
            }
            offset += chunk_len;
            transport.source_progress(incarnation);
        }

        loop {
            match writer.send_record(RecordKind::Eof, &[]) {
                Ok(()) => break,
                Err(data_plane::byte_ring::FlowError::InsufficientSpace { .. }) => {
                    if let Some((RecordKind::Data, bytes)) =
                        reader.recv_record().expect("drain for eof")
                    {
                        observed.extend(bytes);
                        transport.sink_progress(incarnation);
                    } else {
                        transport.source_progress(incarnation);
                    }
                }
                Err(error) => panic!("unexpected eof error: {error:?}"),
            }
        }
        transport.source_progress(incarnation);

        let mut steps = 0;
        loop {
            steps += 1;
            prop_assert!(steps < payload.len() + 1024, "transfer made no bounded progress");
            match reader.recv_record().expect("receive") {
                Some((RecordKind::Data, bytes)) => {
                    observed.extend(bytes);
                    transport.sink_progress(incarnation);
                }
                Some((RecordKind::Eof, _)) => break,
                Some((RecordKind::Fault, bytes)) => {
                    return Err(TestCaseError::fail(format!(
                        "unexpected fault record: {bytes:?}"
                    )));
                }
                None => transport.source_progress(incarnation),
            }
        }
        prop_assert_eq!(observed, payload);
    }
}
