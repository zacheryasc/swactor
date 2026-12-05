//! Switchboard's machine transport. Peer authority is independent of enrollment and names.

use std::io;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt};

mod client;
mod deadlines;
mod server;
pub mod wire;

pub use client::{Call, Client, Exec};
pub use deadlines::{Deadlines, Expired};
pub use server::Server;

const MAX_BUDGET: Duration = Duration::from_secs(60);
const HEADER_TIMEOUT: Duration = Duration::from_secs(5);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(3);
const UNSUPPORTED: u32 = 3;
const DENIED: u32 = 1;
const BUSY: u32 = 2;

async fn expect_fin(read: &mut (impl AsyncRead + Unpin)) -> io::Result<()> {
    if read.read(&mut [0]).await? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "extra machine stream data",
        ));
    }
    Ok(())
}

fn failure(code: wire::Code, detail: impl Into<String>) -> wire::Failure {
    wire::Failure {
        code,
        detail: detail.into(),
        revision: None,
    }
}
