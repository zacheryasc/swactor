//! Steady-state throughput through the ordered process stdin path.
//!
//! A single child is spawned outside the measured loop and drains stdin. The
//! benchmark covers chunk validation, the bounded input request channel, the
//! OS write, and the delivery acknowledgment — not process startup.

#[cfg(unix)]
mod unix {
    use std::collections::HashMap;

    use criterion::{Criterion, Throughput};
    use swactor::config::RuntimeConfig;
    use swactor::runtime::RuntimeParts;
    use swactor_engine::{Engine, TokioBackend, TokioConfig};
    use swactor_process::{
        ProcessOutput, ProcessOutputStream, ProcessSpec, ProcessStdin, spawn_process_stream,
    };

    const CHUNK_BYTES: usize = 16 * 1024;
    const CHUNKS: usize = 64;

    fn spawn_stdin_sink(engine: &Engine) -> (ProcessOutputStream, ProcessStdin) {
        let blocking = engine.handle().blocking_work_sender();
        spawn_process_stream(
            &blocking,
            ProcessSpec {
                command: "sh".to_owned(),
                args: vec!["-c".to_owned(), "cat >/dev/null".to_owned()],
                env: HashMap::new(),
                working_dir: None,
                label: None,
            },
        )
        .expect("spawn stdin sink")
    }

    fn await_start(runtime: &tokio::runtime::Runtime, stream: &mut ProcessOutputStream) {
        runtime.block_on(async {
            match stream.recv().await {
                Some(ProcessOutput::Started { .. }) => {}
                Some(other) => panic!("unexpected output before start: {other:?}"),
                None => panic!("process stream ended before reporting start"),
            }
        });
    }

    pub fn stdin_throughput(criterion: &mut Criterion) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("benchmark Tokio runtime");
        let engine = Engine::new(
            RuntimeParts::new(RuntimeConfig::default()),
            TokioBackend::new(TokioConfig::default()).expect("benchmark Tokio backend"),
        )
        .expect("benchmark engine");
        let (mut stream, mut input) = spawn_stdin_sink(&engine);
        await_start(&runtime, &mut stream);

        let mut group = criterion.benchmark_group("process_stdin");
        group.throughput(Throughput::Bytes((CHUNK_BYTES * CHUNKS) as u64));
        group.bench_function("write_all_16k_chunks", |bencher| {
            bencher.iter(|| {
                runtime.block_on(async {
                    for _ in 0..CHUNKS {
                        input
                            .write_all(vec![0x5a; CHUNK_BYTES])
                            .await
                            .expect("write stdin chunk");
                    }
                });
            });
        });
        group.finish();

        runtime
            .block_on(input.close())
            .expect("close stdin after benchmark");
        runtime.block_on(async { while stream.recv().await.is_some() {} });
        drop(stream);
        drop(engine);
        drop(runtime);
    }
}

#[cfg(unix)]
use criterion::{criterion_group, criterion_main};

#[cfg(unix)]
fn stdin_throughput(criterion: &mut criterion::Criterion) {
    unix::stdin_throughput(criterion);
}

#[cfg(unix)]
criterion_group!(benches, stdin_throughput);
#[cfg(unix)]
criterion_main!(benches);

#[cfg(not(unix))]
fn main() {}
