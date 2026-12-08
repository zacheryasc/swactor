use std::{fmt, fs, io::Write, path::Path, time::Duration};

use anyhow::{Context, Result, bail};
use iroh::{
    Endpoint, EndpointAddr, SecretKey,
    endpoint::{Connection, RecvStream, SendStream},
};
use swactor_engine::EngineHandle;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::{
    ALPN, Config, Listing, Operation, Request, Response, endpoint, expect_fin, grant_bytes,
    read_record, receive_body, send_body, validate_name, write_record,
};

#[derive(Debug)]
pub enum TransferFailure {
    Denied,
    Rejected(String),
    UploadUnknown,
}

impl fmt::Display for TransferFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Denied => "Not authorized.",
            Self::Rejected(message) => message,
            Self::UploadUnknown => {
                "Upload outcome unknown. Check From phone on the computer before retrying."
            }
        })
    }
}

impl std::error::Error for TransferFailure {}

pub struct Client {
    endpoint: Endpoint,
    destination: EndpointAddr,
    grant: String,
    clock: EngineHandle,
}

impl Client {
    pub async fn from_config(
        config: Config,
        secret: SecretKey,
        clock: EngineHandle,
    ) -> Result<Self> {
        grant_bytes(&config.grant)?;
        let client = endpoint(secret, config.relay.clone(), false)
            .await
            .context("start file network")?;
        Ok(Self {
            endpoint: client,
            destination: EndpointAddr::new(config.host).with_relay_url(config.relay),
            grant: config.grant,
            clock,
        })
    }

    pub fn new(
        endpoint: Endpoint,
        destination: EndpointAddr,
        grant: String,
        clock: EngineHandle,
    ) -> Self {
        Self {
            endpoint,
            destination,
            grant,
            clock,
        }
    }

    pub async fn close(&self) {
        self.endpoint.close().await;
    }

    #[cfg(test)]
    pub(crate) fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    #[cfg(test)]
    pub(crate) fn destination(&self) -> &EndpointAddr {
        &self.destination
    }

    async fn open(&self, operation: Operation) -> Result<(Connection, SendStream, RecvStream)> {
        let (connection, mut send, recv) = self
            .clock
            .timeout(Duration::from_secs(15), async {
                let connection = self
                    .endpoint
                    .connect(self.destination.clone(), ALPN)
                    .await?;
                let (send, recv) = connection.open_bi().await?;
                anyhow::Ok((connection, send, recv))
            })
            .await
            .map_err(|_| anyhow::anyhow!("file computer did not answer"))?
            .context("connect to file computer")?;
        write_record(
            &self.clock,
            &mut send,
            &Request {
                grant: Some(self.grant.clone()),
                operation,
            },
        )
        .await?;
        Ok((connection, send, recv))
    }

    pub async fn list(&self) -> Result<Listing> {
        let (_connection, mut send, mut recv) = self.open(Operation::List).await?;
        send.finish()?;
        let reply = reply(&self.clock, &mut recv).await?;
        expect_fin(&self.clock, &mut recv).await?;
        match reply {
            Response::Files { listing } => Ok(listing),
            _ => bail!("unexpected file list response"),
        }
    }

    pub async fn upload(
        &self,
        name: &str,
        size: u64,
        source: &mut (impl AsyncRead + Unpin),
        progress: impl FnMut(u64, u64),
    ) -> Result<()> {
        validate_name(name)?;
        let (_connection, mut send, mut recv) = self
            .open(Operation::Upload {
                name: name.to_owned(),
                size,
            })
            .await?;
        match reply(&self.clock, &mut recv).await? {
            Response::Ready => {}
            _ => bail!("unexpected upload response"),
        }
        send_body(&self.clock, source, &mut send, size, progress).await?;
        send.finish()?;
        // From here the computer may publish even if its acknowledgment cannot reach us.
        let response = read_record(&self.clock, &mut recv)
            .await
            .context(TransferFailure::UploadUnknown)?;
        expect_fin(&self.clock, &mut recv)
            .await
            .context(TransferFailure::UploadUnknown)?;
        match checked_response(response)? {
            Response::Published => Ok(()),
            _ => Err(TransferFailure::UploadUnknown.into()),
        }
    }

    pub async fn download(
        &self,
        name: &str,
        destination: &mut (impl AsyncWrite + Unpin),
        progress: impl FnMut(u64, u64),
    ) -> Result<()> {
        validate_name(name)?;
        let (_connection, mut send, mut recv) = self
            .open(Operation::Download {
                name: name.to_owned(),
            })
            .await?;
        send.finish()?;
        let Response::File { size } = reply(&self.clock, &mut recv).await? else {
            bail!("unexpected download response");
        };
        receive_body(&self.clock, &mut recv, destination, size, progress).await
    }
}

async fn reply(clock: &EngineHandle, recv: &mut RecvStream) -> Result<Response> {
    checked_response(read_record(clock, recv).await?)
}

fn checked_response(response: Response) -> Result<Response> {
    match response {
        Response::Denied => Err(TransferFailure::Denied.into()),
        Response::Error { message } => Err(TransferFailure::Rejected(message).into()),
        other => Ok(other),
    }
}

pub fn load_or_create_key(path: &Path) -> Result<SecretKey> {
    match fs::read(path) {
        Ok(key) => parse_key(key),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let secret = SecretKey::generate();
            let mut temp = tempfile::NamedTempFile::new_in(
                path.parent()
                    .context("identity needs a private state directory")?,
            )?;
            temp.write_all(&secret.to_bytes())?;
            temp.as_file().sync_all()?;
            match temp.persist_noclobber(path) {
                Ok(_) => Ok(secret),
                Err(err) if err.error.kind() == std::io::ErrorKind::AlreadyExists => {
                    parse_key(fs::read(path)?)
                }
                Err(err) => Err(err.error.into()),
            }
        }
        Err(error) => Err(error.into()),
    }
}

fn parse_key(key: Vec<u8>) -> Result<SecretKey> {
    let key = key
        .try_into()
        .map_err(|_| anyhow::anyhow!("invalid file transfer identity"))?;
    Ok(SecretKey::from_bytes(&key))
}
