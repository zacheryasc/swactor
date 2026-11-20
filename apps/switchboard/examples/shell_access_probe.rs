use std::sync::Arc;

use iroh::endpoint::ConnectionError;
use iroh::{EndpointAddr, PublicKey, RelayMode, RelayUrl};
use iroh_driver::{IrohDriver, IrohDriverConfig};
use swactor::runtime::RuntimeParts;
use swactor_engine::{ActorCompletion, Engine, TokioBackend, TokioConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let operator: PublicKey = args.next().ok_or("operator ID required")?.parse()?;
    let relay: RelayUrl = args.next().ok_or("relay URL required")?.parse()?;
    let engine = Engine::new(
        RuntimeParts::new(Default::default()),
        TokioBackend::new(TokioConfig::default())?,
    )?;
    let driver = Arc::new(IrohDriver::with_engine(
        engine.task_spawner(),
        engine.handle(),
        IrohDriverConfig {
            secret_key: None,
            relay_mode: RelayMode::Custom(relay.clone().into()),
            bind_port: None,
            node: Default::default(),
            peer_auth: None,
            additional_alpns: Vec::new(),
        },
    )?);
    let completion = ActorCompletion::new();
    let done = completion.clone();
    engine.task_spawner().spawn(async move {
        let result = async {
            let connection = driver
                .endpoint()
                .connect(
                    EndpointAddr::new(operator).with_relay_url(relay),
                    b"swactor/shell/1",
                )
                .await
                .map_err(|error| error.to_string())?;
            match connection.closed().await {
                ConnectionError::ApplicationClosed(close) if close.error_code.into_inner() == 1 => {
                    println!(
                        "PASS: fresh non-operator identity rejected by the operator shell service"
                    );
                    Ok(())
                }
                error => Err(format!(
                    "expected shell authorization rejection, got {error}"
                )),
            }
        }
        .await;
        driver.close().await;
        let _ = done.complete(result);
    });
    completion.wait().map_err(|error| error.into())
}
