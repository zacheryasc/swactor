use swactor::actor::{ActorInterface, Ctx};
use swactor_engine::TaskSpawner;
#[derive(Clone)]
pub struct Message { tasks: TaskSpawner }
pub struct Worker;
impl ActorInterface for Worker {
    type Incoming = Message;
    type Response = ();
    fn handle(&mut self, _: &Ctx, _: Message) {}
}

fn relay(clock: &swactor_engine::EngineHandle, sender: swactor::runtime::ExternalSender,
    target: swactor::actor::ActorAddress, notify: std::sync::Arc<tokio::sync::Notify>) {
    let _ = clock.send_after(std::time::Duration::from_secs(1), sender, target, notify);
}
