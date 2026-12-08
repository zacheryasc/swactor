use anyhow::Result;
use swactor::runtime::RuntimeParts;
use swactor_engine::{ActorCompletion, Engine, TaskSpawner, TokioBackend, TokioConfig};

pub fn file_engine() -> Result<Engine> {
    let backend = TokioBackend::new(TokioConfig {
        worker_threads: 1,
        ..Default::default()
    })?;
    Ok(Engine::new(RuntimeParts::new(Default::default()), backend)?)
}

/// Host and JNI entrypoints wait outside the engine; the engine owns all async work.
pub fn run_file_task<T: Send + 'static>(
    tasks: &TaskSpawner,
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let completion = ActorCompletion::new();
    let guard = CompletionGuard(Some(completion.clone()));
    tasks.spawn(async move {
        let result = work.await;
        guard.finish(result);
    });
    completion.wait()
}

struct CompletionGuard<T>(Option<ActorCompletion<Result<T>>>);

impl<T> CompletionGuard<T> {
    fn finish(mut self, result: Result<T>) {
        if let Some(completion) = self.0.take() {
            let _ = completion.complete(result);
        }
    }
}

impl<T> Drop for CompletionGuard<T> {
    fn drop(&mut self) {
        if let Some(completion) = self.0.take() {
            let _ = completion.complete(Err(anyhow::anyhow!("file task stopped unexpectedly")));
        }
    }
}
