//! Private relay for the isolated Linux SSH qualification containers.
#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<()> {
    use swactor_engine::{ActorCompletion, Engine, TokioBackend, TokioConfig};

    let engine = Engine::new(
        swactor::runtime::RuntimeParts::new(Default::default()),
        TokioBackend::new(TokioConfig {
            worker_threads: 2,
            ..Default::default()
        })?,
    )?;
    let completion = ActorCompletion::new();
    let done = completion.clone();
    engine.task_spawner().spawn(async move {
        let _ = done.complete(serve().await);
    });
    completion.wait()
}

#[cfg(target_os = "linux")]
async fn serve() -> anyhow::Result<()> {
    use iroh_relay::server::{RelayConfig, Server, ServerConfig};

    let bind = std::env::var("FIXTURE_BIND").unwrap_or_else(|_| "127.0.0.1:3340".into());
    let mut relay = RelayConfig::new(bind.parse::<std::net::SocketAddr>()?);
    relay.key_cache_capacity = Some(256);
    let mut config = ServerConfig::default();
    config.relay = Some(relay);
    let server = Server::spawn(config).await?;
    println!(
        "relay {}",
        server.http_url().expect("fixture HTTP listener")
    );
    tokio::signal::ctrl_c().await?;
    server.shutdown().await?;
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn main() -> ! {
    panic!("SSH qualification requires Linux")
}
