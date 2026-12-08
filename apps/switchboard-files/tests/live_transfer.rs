use std::{env, fs, path::PathBuf};

use anyhow::{Context, Result, ensure};
use swactor_engine::EngineHandle;
use switchboard_files::{
    Client, Config, TransferFailure, file_engine, load_or_create_key, run_file_task,
};
use tokio::fs::File;

// Run only against a disposable provisioned host. This claims the install credential and writes a file.
#[test]
#[ignore = "requires a disposable live relay, share, and install credential"]
fn native_relay_round_trip() -> Result<()> {
    let engine = file_engine()?;
    run_file_task(&engine.task_spawner(), round_trip(engine.handle()))
}

async fn round_trip(clock: EngineHandle) -> Result<()> {
    let root = test_dir()?;
    let config = fs::read(root.join("connection.json"))?;
    let key = root.join("phone.key");
    let source = root.join("sample.bin");
    let size = fs::metadata(&source)?.len();
    let client = Client::from_config(
        serde_json::from_slice(&config)?,
        load_or_create_key(&key)?,
        clock.clone(),
    )
    .await?;
    let listed = client.list().await?;
    ensure!(
        listed
            .files
            .iter()
            .any(|file| file.name == "computer sample.bin" && file.size == size),
        "host test file is missing"
    );
    client
        .upload(
            "phone sample.bin",
            size,
            &mut File::open(&source).await?,
            |_, _| {},
        )
        .await?;
    client.close().await;

    // Simulate reopening the app after the host has consumed the install credential.
    let client = Client::from_config(
        serde_json::from_slice(&config)?,
        load_or_create_key(&key)?,
        clock,
    )
    .await?;
    let mut downloaded = Vec::new();
    client
        .download("computer sample.bin", &mut downloaded, |_, _| {})
        .await?;
    client.close().await;
    ensure!(
        fs::read(source)? == downloaded,
        "downloaded bytes differ from the source"
    );
    Ok(())
}

#[test]
#[ignore = "requires a live file host; does not consume its install credential"]
fn rejects_unknown_phone() -> Result<()> {
    let engine = file_engine()?;
    run_file_task(
        &engine.task_spawner(),
        reject_unknown_phone(engine.handle()),
    )
}

async fn reject_unknown_phone(clock: EngineHandle) -> Result<()> {
    let mut config: Config =
        serde_json::from_slice(&fs::read(test_dir()?.join("connection.json"))?)?;
    config.grant = "00".repeat(32);
    let client = Client::from_config(config, iroh::SecretKey::generate(), clock).await?;
    let result = client.list().await;
    client.close().await;
    let error = result
        .err()
        .context("file host admitted an unknown phone")?;
    ensure!(
        matches!(
            error.downcast_ref::<TransferFailure>(),
            Some(TransferFailure::Denied)
        ),
        "file host didn't return a denial: {error:#}"
    );
    Ok(())
}

fn test_dir() -> Result<PathBuf> {
    Ok(PathBuf::from(
        env::var_os("SWACTOR_FILES_TEST_DIR").context("set SWACTOR_FILES_TEST_DIR")?,
    ))
}
