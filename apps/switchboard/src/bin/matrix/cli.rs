use std::{
    ffi::OsString,
    fs::{File, OpenOptions},
    io::{ErrorKind, Read, Write},
    net::Ipv4Addr,
    path::{Path, PathBuf},
    str::FromStr,
};

#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

use anyhow::{Context, Result, bail, ensure};
use iroh::{PublicKey, RelayUrl, SecretKey};

#[cfg(not(test))]
const HELP: &str = "Usage: switchboard-matrix identity KEY
       switchboard-matrix serve KEY ALLOWLIST MATRIX_IPV4 [RELAY_URL]
       switchboard-matrix connect KEY SERVER_ID RELAY_URL MATRIX_HOST[:443] [LOCAL_PROXY_PORT]

identity creates or loads KEY and prints its public ID.
serve forwards to a private or loopback Matrix IPv4 address on port 443.
connect opens a local HTTP CONNECT proxy for the given Matrix host (default local port 8443).
Use independent keys for switchboard-matrix and Switchboard; do not share their key files.";

pub(super) enum Command {
    Identity {
        key: PathBuf,
    },
    Serve {
        key: PathBuf,
        allow: PathBuf,
        matrix_ip: Ipv4Addr,
        relay: Option<RelayUrl>,
    },
    Connect {
        key: PathBuf,
        server: PublicKey,
        relay: RelayUrl,
        authority: String,
        port: u16,
    },
}

#[cfg(not(test))]
pub(super) fn parse() -> Result<Option<Command>> {
    let command = parse_args(std::env::args_os().skip(1))?;
    if command.is_none() {
        println!("{HELP}");
    }
    Ok(command)
}

fn parse_args(args: impl Iterator<Item = OsString>) -> Result<Option<Command>> {
    let mut args = args.peekable();
    let Some(command) = args.next() else {
        return Ok(None);
    };
    let command = text(command, "command")?;
    if matches!(command.as_str(), "-h" | "--help")
        || args
            .peek()
            .is_some_and(|arg| arg == "-h" || arg == "--help")
    {
        return Ok(None);
    }

    let mut required = |name: &str| {
        args.next()
            .with_context(|| format!("missing {name}; use --help"))
    };
    let parsed = match command.as_str() {
        "identity" => Command::Identity {
            key: required("KEY")?.into(),
        },
        "serve" => {
            let key = required("KEY")?.into();
            let allow = required("ALLOWLIST")?.into();
            let matrix_ip = value::<Ipv4Addr>(required("MATRIX_IPV4")?, "MATRIX_IPV4")?;
            ensure!(
                matrix_ip.is_private() || matrix_ip.is_loopback(),
                "MATRIX_IPV4 must be an RFC 1918 private or loopback IPv4 address"
            );
            let relay = args.next().map(|arg| value(arg, "RELAY_URL")).transpose()?;
            Command::Serve {
                key,
                allow,
                matrix_ip,
                relay,
            }
        }
        "connect" => {
            let key = required("KEY")?.into();
            let server = value(required("SERVER_ID")?, "SERVER_ID")?;
            let relay = value(required("RELAY_URL")?, "RELAY_URL")?;
            let host = text(required("MATRIX_HOST")?, "MATRIX_HOST")?;
            let authority = canonical_authority(&host)?;
            let port = args
                .next()
                .map(|arg| value(arg, "LOCAL_PROXY_PORT"))
                .transpose()?
                .unwrap_or(8443);
            Command::Connect {
                key,
                server,
                relay,
                authority,
                port,
            }
        }
        _ => bail!("unknown command {command:?}; use --help"),
    };
    ensure!(args.next().is_none(), "unexpected argument; use --help");
    Ok(Some(parsed))
}

fn text(arg: OsString, name: &str) -> Result<String> {
    arg.into_string()
        .map_err(|_| anyhow::anyhow!("{name} must be valid UTF-8"))
}

fn value<T>(arg: OsString, name: &str) -> Result<T>
where
    T: FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    text(arg, name)?
        .parse()
        .with_context(|| format!("invalid {name}"))
}

fn canonical_authority(input: &str) -> Result<String> {
    let host = match input.split_once(':') {
        None => input,
        Some((host, "443")) => host,
        Some(_) => bail!("MATRIX_HOST must use port 443"),
    };
    ensure!(
        host.parse::<Ipv4Addr>().is_ok() || is_dns_host(host),
        "MATRIX_HOST must be an ASCII DNS name or IPv4 address, optionally followed by :443"
    );
    let mut authority = String::with_capacity(host.len() + 4);
    authority.push_str(host);
    authority.make_ascii_lowercase();
    authority.push_str(":443");
    Ok(authority)
}

fn is_dns_host(host: &str) -> bool {
    host.len() <= 253
        && !host
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'.')
        && host.split('.').all(|label| {
            let bytes = label.as_bytes();
            bytes.len() <= 63
                && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
                && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
                && bytes
                    .iter()
                    .all(|byte| byte.is_ascii_alphanumeric() || *byte == b'-')
        })
}

pub(super) fn load_key(path: &Path) -> Result<SecretKey> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK); // A non-regular file must not block validation.
    match options.open(path) {
        Ok(file) => read_key(file),
        Err(err) if err.kind() == ErrorKind::NotFound => create_key(path),
        Err(err) => Err(err.into()),
    }
    .with_context(|| format!("load Matrix key {}", path.display()))
}

fn read_key(mut file: File) -> Result<SecretKey> {
    let metadata = file.metadata()?;
    ensure!(metadata.is_file(), "key must be a regular file");
    #[cfg(unix)]
    ensure!(
        metadata.permissions().mode() & 0o077 == 0,
        "key must not be accessible by group or others"
    );
    let mut seed = [0; 32];
    const WRONG_LENGTH: &str = "key must contain exactly 32 bytes";
    if let Err(err) = file.read_exact(&mut seed) {
        if err.kind() == ErrorKind::UnexpectedEof {
            bail!(WRONG_LENGTH);
        }
        return Err(err.into());
    }
    ensure!(file.read(&mut [0])? == 0, WRONG_LENGTH);
    Ok(SecretKey::from_bytes(&seed))
}

fn create_key(path: &Path) -> Result<SecretKey> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = options.open(path)?;
    #[cfg(unix)]
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    let key = SecretKey::generate();
    file.write_all(&key.to_bytes())?;
    Ok(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalizes_dns_and_ipv4_authorities() {
        assert_eq!(
            canonical_authority("Matrix.Example").unwrap(),
            "matrix.example:443"
        );
        assert_eq!(canonical_authority("10.0.0.1:443").unwrap(), "10.0.0.1:443");
    }

    #[test]
    fn rejects_noncanonical_authority_syntax() {
        for input in [
            "",
            "matrix:80",
            "matrix:0443",
            "matrix:",
            "https://matrix",
            "matrix/path",
            "matrix?query",
            "matrix#fragment",
            "name@matrix",
            "*.matrix",
            "matrix%2ehost",
            "[::1]",
            "mâtrix",
            "matrix..example",
            "-matrix",
            "matrix_1",
            "999.0.0.1",
        ] {
            assert!(canonical_authority(input).is_err(), "accepted {input:?}");
        }
    }

    #[test]
    fn serve_accepts_only_private_and_loopback_addresses() {
        for ip in ["10.0.0.1", "172.31.255.254", "192.168.0.1", "127.0.0.1"] {
            match parse_serve(ip).unwrap() {
                Some(Command::Serve {
                    key,
                    allow,
                    matrix_ip,
                    relay,
                }) => {
                    assert_eq!(key, Path::new("key"));
                    assert_eq!(allow, Path::new("allow"));
                    assert_eq!(matrix_ip, ip.parse::<Ipv4Addr>().unwrap());
                    assert_eq!(relay, None);
                }
                _ => panic!("expected a serve command for {ip}"),
            }
        }
        for ip in [
            "0.0.0.0",
            "8.8.8.8",
            "172.32.0.1",
            "169.254.1.1",
            "100.64.0.1",
            "::1",
        ] {
            assert!(parse_serve(ip).is_err(), "accepted {ip}");
        }
    }

    fn parse_serve(ip: &str) -> Result<Option<Command>> {
        parse_args(
            ["serve", "key", "allow", ip]
                .into_iter()
                .map(OsString::from),
        )
    }

    #[test]
    fn connect_defaults_to_port_8443() {
        let server = SecretKey::generate().public().to_string();
        let args = [
            "connect",
            "key",
            &server,
            "https://relay.test",
            "MATRIX.TEST",
        ];
        match parse_args(args.into_iter().map(OsString::from)).unwrap() {
            Some(Command::Connect {
                key,
                server: parsed_server,
                relay,
                authority,
                port,
            }) => {
                assert_eq!(key, Path::new("key"));
                assert_eq!(parsed_server, server.parse::<PublicKey>().unwrap());
                assert_eq!(relay, "https://relay.test".parse::<RelayUrl>().unwrap());
                assert_eq!(authority, "matrix.test:443");
                assert_eq!(port, 8443);
            }
            _ => panic!("expected a connect command"),
        }
    }

    #[test]
    fn identity_takes_the_key_path() {
        match parse_args(["identity", "key"].into_iter().map(OsString::from)).unwrap() {
            Some(Command::Identity { key }) => assert_eq!(key, Path::new("key")),
            _ => panic!("expected an identity command"),
        }
    }

    #[test]
    fn creates_private_key_and_never_replaces_existing_file() {
        struct TestDir(PathBuf);
        impl Drop for TestDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        let dir =
            std::env::temp_dir().join(format!("switchboard-matrix-{:x}", rand::random::<u64>()));
        std::fs::create_dir(&dir).unwrap();
        let dir = TestDir(dir);
        let path = dir.0.join("key");
        let key = load_key(&path).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), key.to_bytes());
        assert!(create_key(&path).is_err());
        assert_eq!(load_key(&path).unwrap().public(), key.public());

        #[cfg(unix)]
        {
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
            for mode in [0o640, 0o604, 0o620, 0o602] {
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
                assert!(load_key(&path).is_err());
            }
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        for len in [31, 33] {
            std::fs::write(&path, &[0; 33][..len]).unwrap();
            assert!(load_key(&path).is_err());
            assert_eq!(std::fs::metadata(&path).unwrap().len(), len as u64);
        }
    }
}
