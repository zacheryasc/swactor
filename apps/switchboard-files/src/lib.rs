//! Switchboard's scoped phone-to-computer file service. No shell or remote path API.

#[cfg(target_os = "android")]
mod android;
mod client;
#[cfg(all(test, target_os = "linux"))]
mod fuzz_ir;
#[cfg(target_os = "linux")]
pub mod host;
mod runtime;

pub use client::{Client, TransferFailure, load_or_create_key};
pub use runtime::{file_engine, run_file_task};

use std::{io, time::Duration};

use anyhow::{Result, ensure};
use iroh::{Endpoint, EndpointId, RelayMode, RelayUrl, SecretKey, endpoint::presets};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use swactor_engine::{EngineHandle, EngineInstant, Timer};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const ALPN: &[u8] = b"swactor/files/1";
pub const MAX_FILES: usize = 128;
const MAX_RECORD: usize = 128 * 1024;
const CHUNK: usize = 128 * 1024;
const IDLE: Duration = Duration::from_secs(30);
const DONE: u8 = 0xA5;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub host: EndpointId,
    pub relay: RelayUrl,
    pub grant: String,
}

#[derive(Serialize, Deserialize)]
pub struct Request {
    pub grant: Option<String>,
    pub operation: Operation,
}

#[derive(Serialize, Deserialize)]
pub enum Operation {
    List,
    Upload { name: String, size: u64 },
    Download { name: String },
}

#[derive(Serialize, Deserialize)]
pub enum Response {
    Files { listing: Listing },
    File { size: u64 },
    Ready,
    Published,
    Denied,
    Error { message: String },
}

#[derive(Serialize, Deserialize)]
pub struct Listing {
    pub files: Vec<FileInfo>,
    pub more: bool,
}

#[derive(Serialize, Deserialize)]
pub struct FileInfo {
    pub name: String,
    pub size: u64,
}

pub fn validate_name(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name.len() <= 255
            && !name.starts_with('.')
            && !name
                .chars()
                .any(|c| c == '/' || c == '\\' || c.is_control()),
        "file name must be a visible basename of at most 255 UTF-8 bytes"
    );
    Ok(())
}

pub fn grant_bytes(grant: &str) -> Result<[u8; 32]> {
    ensure!(
        grant.len() == 64 && grant.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid install credential"
    );
    let mut bytes = [0; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&grant[index * 2..index * 2 + 2], 16)?;
    }
    Ok(bytes)
}

pub async fn endpoint(secret: SecretKey, relay: RelayUrl, listen: bool) -> Result<Endpoint> {
    let transport = iroh::endpoint::QuicTransportConfig::builder()
        .max_concurrent_bidi_streams(u32::from(listen).into())
        .max_concurrent_uni_streams(0u32.into())
        .build();
    let builder = Endpoint::builder(presets::Minimal)
        .secret_key(secret)
        .relay_mode(RelayMode::Custom(relay.into()))
        .alpns(if listen { vec![ALPN.to_vec()] } else { vec![] })
        .transport_config(transport);
    #[cfg(target_os = "android")]
    let builder = if android::has_context() {
        builder
    } else {
        // Android CLI qualification has no Java VM. The APK uses system DNS.
        builder.dns_resolver(
            iroh::dns::DnsResolver::builder()
                .with_fallback_mode(iroh::dns::FallbackMode::Eager)
                .build(),
        )
    };
    Ok(builder.bind().await?)
}

pub async fn read_record<T: DeserializeOwned>(
    clock: &EngineHandle,
    reader: &mut (impl AsyncRead + Unpin),
) -> Result<T> {
    let mut idle = StreamIdle::new(clock);
    let length = idle.wait(reader.read_u32()).await? as usize;
    ensure!(length <= MAX_RECORD, "file transfer message is too large");
    let mut bytes = vec![0; length];
    idle.wait(reader.read_exact(&mut bytes)).await?;
    // Serde errors may quote untrusted fields; the request can include a credential.
    serde_json::from_slice(&bytes).map_err(|_| anyhow::anyhow!("invalid file transfer message"))
}

pub async fn write_record<T: Serialize>(
    clock: &EngineHandle,
    writer: &mut (impl AsyncWrite + Unpin),
    record: &T,
) -> Result<()> {
    let bytes = serde_json::to_vec(record)?;
    ensure!(
        bytes.len() <= MAX_RECORD,
        "file transfer message is too large"
    );
    let mut idle = StreamIdle::new(clock);
    idle.wait(writer.write_u32(bytes.len() as u32)).await?;
    idle.wait(writer.write_all(&bytes)).await?;
    Ok(())
}

pub async fn expect_fin(clock: &EngineHandle, reader: &mut (impl AsyncRead + Unpin)) -> Result<()> {
    check_fin(&mut StreamIdle::new(clock), reader).await
}

async fn check_fin(idle: &mut StreamIdle<'_>, reader: &mut (impl AsyncRead + Unpin)) -> Result<()> {
    ensure!(
        idle.wait(reader.read(&mut [0])).await? == 0,
        "unexpected data after end of transfer"
    );
    Ok(())
}

// Progress extends the same I/O watchdog without creating timers for every chunk.
struct StreamIdle<'a> {
    clock: &'a EngineHandle,
    deadline: EngineInstant,
    timer: Timer,
}

impl<'a> StreamIdle<'a> {
    fn new(clock: &'a EngineHandle) -> Self {
        Self {
            clock,
            deadline: clock.now() + IDLE,
            timer: clock.timer(IDLE),
        }
    }

    async fn wait<T>(&mut self, io: impl Future<Output = io::Result<T>>) -> Result<T> {
        tokio::pin!(io);
        loop {
            tokio::select! {
                biased;
                () = &mut self.timer => {
                    let remaining = self.deadline.to_instant().saturating_duration_since(self.clock.now().to_instant());
                    ensure!(!remaining.is_zero(), "file stream stopped making progress");
                    self.timer = self.clock.timer(remaining);
                }
                result = &mut io => {
                    self.deadline = self.clock.now() + IDLE;
                    return result.map_err(Into::into);
                }
            }
        }
    }
}

async fn copy_exact(
    idle: &mut StreamIdle<'_>,
    source: &mut (impl AsyncRead + Unpin),
    destination: &mut (impl AsyncWrite + Unpin),
    size: u64,
    mut progress: impl FnMut(u64, u64),
) -> Result<()> {
    let mut buffer = vec![0; size.min(CHUNK as u64) as usize];
    let mut done = 0;
    progress(done, size);
    while done < size {
        let count = (size - done).min(buffer.len() as u64) as usize;
        // Use read rather than read_exact so a slow but advancing stream keeps its idle budget.
        let n = idle.wait(source.read(&mut buffer[..count])).await?;
        ensure!(n != 0, "file ended before its advertised size");
        let mut offset = 0;
        while offset < n {
            let written = idle.wait(destination.write(&buffer[offset..n])).await?;
            ensure!(written != 0, "destination stopped accepting file bytes");
            offset += written;
        }
        done += n as u64;
        progress(done, size);
    }
    Ok(())
}

pub async fn send_body(
    clock: &EngineHandle,
    reader: &mut (impl AsyncRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
    size: u64,
    progress: impl FnMut(u64, u64),
) -> Result<()> {
    let mut idle = StreamIdle::new(clock);
    copy_exact(&mut idle, reader, writer, size, progress).await?;
    ensure!(
        idle.wait(reader.read(&mut [0])).await? == 0,
        "file grew during transfer"
    );
    idle.wait(writer.write_u8(DONE)).await?;
    Ok(())
}

pub async fn receive_body(
    clock: &EngineHandle,
    reader: &mut (impl AsyncRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
    size: u64,
    progress: impl FnMut(u64, u64),
) -> Result<()> {
    let mut idle = StreamIdle::new(clock);
    copy_exact(&mut idle, reader, writer, size, progress).await?;
    ensure!(
        idle.wait(reader.read_u8()).await? == DONE,
        "file did not carry a completion marker"
    );
    check_fin(&mut idle, reader).await?;
    idle.wait(writer.flush()).await?;
    Ok(())
}
