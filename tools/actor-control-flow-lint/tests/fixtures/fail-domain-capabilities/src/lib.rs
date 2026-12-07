
use std::thread::sleep as renamed_sleep;
use std::time::Duration;
use swactor_engine::{EngineHandle, ExecutionBackend};

fn local_sleep_wrapper() {
    renamed_sleep(Duration::from_millis(1));
}

fn forbidden_engine_controls(handle: &EngineHandle, backend: &dyn ExecutionBackend) {
    backend.spawn(Box::pin(async {}));
    handle.timer(Duration::from_millis(1));
}

fn deadline<F: Future>(handle: &EngineHandle, work: F) {
    let _ = EngineHandle::timeout(handle, Duration::from_secs(1), work);
}

fn forbidden_thread_and_receive() {
    std::thread::spawn(|| {});
    local_sleep_wrapper();
    let (_sender, receiver) = std::sync::mpsc::channel::<()>();
    let _ = receiver.recv();
    let _ = std::process::Command::new("true").output();
}

fn forbidden_runtime_driver() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    runtime.block_on(async {});
}

async fn forbidden_tokio_controls() {
    tokio::spawn(async {});
    tokio::task::spawn_blocking(|| {});
    tokio::time::sleep(Duration::from_millis(1)).await;
}
