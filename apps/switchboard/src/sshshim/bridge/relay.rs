//! Local bridge clients share the daemon's authenticated endpoint. Binding a
//! new endpoint per invocation displaces the node's other relay connections.

use anyhow::Result;
use iroh::EndpointAddr;
use iroh::endpoint::{ConnectError, ConnectingError, Connection, ConnectionError, Endpoint};
#[cfg(not(test))]
use iroh_driver::IrohDriver;
#[cfg(not(test))]
use swactor_engine::EngineHandle;

use super::wire::{self, InfoReply, InfoRequest};
#[cfg(not(test))]
use super::{ALPN, HANDSHAKE_TIMEOUT, proxy};
use super::{Failure, INFO_ALPN};
#[cfg(not(test))]
use crate::local_control::{self, LocalStream};

/// The driver can reject an unadmitted caller before ALPN dispatch, and
/// the authority can reject one after dispatch. Neither is a failed dial.
fn denied(error: &ConnectionError) -> bool {
    matches!(error, ConnectionError::ApplicationClosed(close)
        if close.reason.as_ref() == b"unauthorized" || u64::from(close.error_code) == 1)
}

fn connect_failure(error: ConnectError) -> Failure {
    match &error {
        ConnectError::Connection { source, .. }
        | ConnectError::Connecting {
            source: ConnectingError::ConnectionError { source, .. },
            ..
        } if denied(source) => Failure::Denied("bridge admission denied".to_owned()),
        _ => Failure::Unavailable(error.to_string()),
    }
}

async fn probe(endpoint: &Endpoint, address: EndpointAddr) -> Result<InfoReply, Failure> {
    let connection = endpoint
        .connect(address, INFO_ALPN)
        .await
        .map_err(connect_failure)?;
    let result = query(&connection).await;
    let denial = result.is_err() && connection.close_reason().as_ref().is_some_and(denied);
    connection.close(0u32.into(), b"inspect complete");
    if denial {
        return Err(Failure::Denied("bridge admission denied".to_owned()));
    }
    result
}

async fn query(connection: &Connection) -> Result<InfoReply, Failure> {
    let (mut send, mut recv) = connection
        .open_bi()
        .await
        .map_err(|error| Failure::Unavailable(error.to_string()))?;
    let request = InfoRequest {
        version: wire::PROTOCOL_VERSION,
    };
    wire::write_info_request(&mut send, &request).await?;
    Ok(wire::read_info_reply(&mut recv).await?)
}

/// Only the same-user control channel may request a bridge. No shell frames
/// are sent after the local open: the proxy speaks the peer's wire directly.
#[cfg(not(test))]
pub async fn relay_local(
    driver: &IrohDriver,
    clock: &EngineHandle,
    address: EndpointAddr,
    inspect: bool,
    local: &mut LocalStream,
) -> Result<()> {
    let endpoint = driver.endpoint();
    if inspect {
        let reply = match clock
            .timeout(HANDSHAKE_TIMEOUT, probe(&endpoint, address))
            .await
        {
            Ok(Ok(reply)) => reply,
            Ok(Err(Failure::Denied(reason))) => InfoReply::Denied { reason },
            Ok(Err(error)) => return Err(error.into()),
            Err(_) => anyhow::bail!("bridge preflight timed out"),
        };
        wire::write_info_reply(local, &reply).await?;
        return Ok(());
    }
    let connection = endpoint
        .connect(address, ALPN)
        .await
        .map_err(connect_failure)?;
    let _registration = driver.transport_observer().register(&connection);
    let (mut send, mut recv) = connection.open_bi().await?;
    let (mut input, mut output) = local_control::split(local);
    let result = proxy::pump(&mut input, &mut output, &mut send, &mut recv).await;
    connection.close(0u32.into(), b"bridge complete");
    Ok(result?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sshshim::plan::{BridgeStatus, classify_bridge_info};

    #[test]
    fn admission_close_before_or_during_probe_never_allows_fallback() {
        engine_test!({
            let builder = || {
                Endpoint::builder(iroh::endpoint::presets::Minimal)
                    .relay_mode(iroh::RelayMode::Disabled)
                    .alpns(vec![INFO_ALPN.to_vec()])
            };
            let server = builder().bind().await.unwrap();
            let client = builder().bind().await.unwrap();
            let address = crate::acl_tests::endpoint_address(&server);
            for after_open in [false, true] {
                let reject = async {
                    let conn = server.accept().await.unwrap().await.unwrap();
                    if after_open {
                        let (_send, _recv) = conn.accept_bi().await.unwrap();
                        conn.close(1u32.into(), b"admission denied");
                    } else {
                        conn.close(0u32.into(), b"unauthorized");
                    }
                };
                let (result, ()) = tokio::join!(probe(&client, address.clone()), reject);
                assert_eq!(
                    classify_bridge_info(server.id(), result).unwrap_err(),
                    BridgeStatus::Denied
                );
            }
            client.close().await;
            server.close().await;
        });
    }
}
