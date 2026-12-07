use super::*;
use tokio::io::AsyncWriteExt;

struct Allowlist(PathBuf);

impl Drop for Allowlist {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn only_the_enrolled_peer_reaches_matrix_and_revocation_closes_live_streams() -> Result<()> {
    let parts = RuntimeParts::new(Default::default());
    let runtime = parts.runtime().clone();
    let engine = Engine::new(parts, TokioBackend::new(TokioConfig::default())?)?;
    let tasks = engine.task_spawner();
    let clock = engine.handle();
    let service_tasks = tasks.clone();
    run_task(tasks, async move {
        clock
            .timeout(
                Duration::from_secs(12),
                scenario(&runtime, &clock, service_tasks),
            )
            .await
            .map_err(|_| anyhow::anyhow!("Matrix revocation scenario timed out"))?
    })
}

async fn scenario(runtime: &Runtime, clock: &EngineHandle, tasks: TaskSpawner) -> Result<()> {
    let server = bind(SecretKey::generate(), RelayMode::Disabled, true).await?;
    let guest = bind(SecretKey::generate(), RelayMode::Disabled, false).await?;
    let stranger = bind(SecretKey::generate(), RelayMode::Disabled, false).await?;
    let address = server.addr();
    let allow = Allowlist(std::env::temp_dir().join(format!(
        "switchboard-matrix-{}.guests",
        rand::random::<u128>()
    )));
    std::fs::write(&allow.0, format!("{}\n", guest.id()))?;
    let guests = read_guests(&allow.0).await?;
    let matrix = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let target = SocketAddrV4::new(Ipv4Addr::LOCALHOST, matrix.local_addr()?.port());
    let serving = serve(
        server,
        target,
        allow.0.clone(),
        guests,
        runtime.clone(),
        clock.clone(),
        tasks.clone(),
    );
    tasks.spawn(async { serving.await.unwrap() });

    let denied = stranger.connect(address.clone(), ALPN).await?;
    assert!(matches!(
        denied.closed().await,
        iroh::endpoint::ConnectionError::ApplicationClosed(close)
            if close.reason.as_ref() == b"Matrix access denied"
    ));
    assert!(
        guest
            .connect(address.clone(), b"swactor/shell/1")
            .await
            .is_err()
    );
    assert!(
        clock
            .timeout(Duration::from_millis(100), matrix.accept())
            .await
            .is_err()
    );

    let proxy = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let proxy_address = proxy.local_addr()?;
    let connecting = connect(
        guest,
        address,
        "matrix.test:443".into(),
        proxy,
        clock.clone(),
        tasks.clone(),
    );
    tasks.spawn(async { connecting.await.unwrap() });
    let mut wrong_host = TcpStream::connect(proxy_address).await?;
    wrong_host
        .write_all(b"CONNECT other.test:443 HTTP/1.1\r\n\r\n")
        .await?;
    let mut rejected = Vec::new();
    wrong_host.read_to_end(&mut rejected).await?;
    assert!(rejected.starts_with(b"HTTP/1.1 403 "));
    let mut browser = TcpStream::connect(proxy_address).await?;
    browser
        .write_all(b"CONNECT matrix.test:443 HTTP/1.1\r\nHost: matrix.test:443\r\n\r\nclient bytes")
        .await?;
    let mut response = Vec::new();
    while !response.ends_with(b"\r\n\r\n") {
        response.push(browser.read_u8().await?);
        ensure!(response.len() < 1024, "missing CONNECT headers");
    }
    assert!(response.starts_with(b"HTTP/1.1 200 "));
    let (mut upstream, _) = matrix.accept().await?;
    let mut from_browser = [0; 12];
    upstream.read_exact(&mut from_browser).await?;
    assert_eq!(&from_browser, b"client bytes");
    upstream.write_all(b"server bytes").await?;
    let mut from_matrix = [0; 12];
    browser.read_exact(&mut from_matrix).await?;
    assert_eq!(&from_matrix, b"server bytes");

    std::fs::write(&allow.0, "")?;
    assert_eq!(upstream.read(&mut [0]).await?, 0);
    assert_eq!(browser.read(&mut [0]).await?, 0);
    Ok(())
}
