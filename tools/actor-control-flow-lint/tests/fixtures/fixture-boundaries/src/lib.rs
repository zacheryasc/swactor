pub fn owned_process_and_supervisor() {
    let _ = std::process::Command::new("fixture").spawn();
    let _ = std::thread::spawn(|| {});
}

pub mod platform {
    pub struct Relay;

    impl Relay {
        pub fn start(engine: &swactor_engine::Engine) {
            engine.task_spawner().spawn(async {});
        }
    }
}

#[cfg(feature = "async-spawn")]
pub fn forbidden_scheduler() {
    tokio::spawn(async {});
}

#[cfg(feature = "mint-outside-boundary")]
pub fn forbidden_mint(engine: &swactor_engine::Engine) {
    let _ = engine.task_spawner();
}

#[cfg(feature = "timer")]
pub async fn forbidden_timer() {
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
}

#[cfg(feature = "actor-processes")]
pub struct ProductActor;

#[cfg(feature = "actor-processes")]
impl swactor::actor::ActorInterface for ProductActor {
    type Incoming = ();
    type Response = ();

    fn handle(&mut self, _: &swactor::actor::Ctx, _: ()) {
        let _ = std::process::Command::new("fixture").spawn();
        let _ = std::thread::spawn(|| {});
    }
}
