//! Listener construction. Every forwarding tier binds before it reports
//! success; port zero is resolved here so callers can report the real port.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use anyhow::{Context, Result, bail, ensure};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};

use super::wire::{self, Family, Listener};
use crate::sshshim::Plan;

pub(crate) enum BoundListener {
    Tcp {
        listener: TcpListener,
        address: SocketAddr,
    },
    #[cfg(unix)]
    Unix {
        listener: UnixListener,
        path: std::path::PathBuf,
        owner: UnixOwner,
    },
}

pub(crate) enum Accepted {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(UnixStream),
}

impl BoundListener {
    pub(crate) fn address(&self) -> Option<SocketAddr> {
        match self {
            Self::Tcp { address, .. } => Some(*address),
            #[cfg(unix)]
            Self::Unix { .. } => None,
        }
    }

    pub(crate) fn is_unix(&self) -> bool {
        #[cfg(unix)]
        {
            matches!(self, Self::Unix { .. })
        }
        #[cfg(not(unix))]
        {
            false
        }
    }

    pub(crate) fn display(&self) -> String {
        match self {
            Self::Tcp { address, .. } => address.to_string(),
            #[cfg(unix)]
            Self::Unix { path, .. } => path.display().to_string(),
        }
    }

    pub(crate) async fn accept(&self) -> Result<Accepted> {
        match self {
            Self::Tcp { listener, .. } => Ok(Accepted::Tcp(listener.accept().await?.0)),
            #[cfg(unix)]
            Self::Unix { listener, .. } => Ok(Accepted::Unix(listener.accept().await?.0)),
        }
    }
}

/// Bind a forwarding listener. `host: None` means the loopback address; a
/// wildcard is rejected because gateway ports are not native (§3.3 C10).
pub(crate) async fn bind(spec: &Listener, family: Family) -> Result<BoundListener> {
    match spec {
        Listener::None => bail!("forwarding listener is absent"),
        Listener::Tcp { host, port } => bind_tcp(host.as_deref(), *port, family).await,
        Listener::Unix(path) => bind_unix(path).await,
    }
}

async fn bind_tcp(host: Option<&str>, port: u16, family: Family) -> Result<BoundListener> {
    let host = host.unwrap_or(match family {
        Family::V6 => "::1",
        Family::Any | Family::V4 => "127.0.0.1",
    });
    ensure!(!wire::is_wildcard(host), "wildcard binds are not native");
    let mut addresses: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
        .await
        .with_context(|| format!("resolve forwarding bind host {host:?}"))?
        .filter(|address| family.matches(address))
        .collect();
    if family == Family::Any {
        // Prefer IPv4 loopback for a name that resolves to both families;
        // `-6` is the explicit way to ask for IPv6.
        addresses.sort_by_key(|address| !address.is_ipv4());
    }
    ensure!(
        !addresses.is_empty(),
        "forwarding bind host has no address in the requested family"
    );
    let mut last = None;
    for address in addresses {
        match TcpListener::bind(address).await {
            Ok(listener) => {
                let address = listener.local_addr()?;
                return Ok(BoundListener::Tcp { listener, address });
            }
            Err(error) => last = Some(error),
        }
    }
    Err(last.expect("nonempty bind addresses")).context("bind forwarding listener")
}

#[cfg(unix)]
async fn bind_unix(path: &std::path::Path) -> Result<BoundListener> {
    use std::os::unix::fs::MetadataExt as _;

    ensure!(
        !wire::is_wildcard(&path.to_string_lossy()),
        "invalid socket path"
    );
    let listener = UnixListener::bind(path)
        .with_context(|| format!("bind forwarding socket {}", path.display()))?;
    let metadata = std::fs::symlink_metadata(path)?;
    Ok(BoundListener::Unix {
        listener,
        path: path.to_owned(),
        owner: UnixOwner {
            device: metadata.dev(),
            inode: metadata.ino(),
        },
    })
}

#[cfg(not(unix))]
async fn bind_unix(_path: &std::path::Path) -> Result<BoundListener> {
    bail!("a Unix forwarding listener needs a Unix host")
}

#[cfg(unix)]
pub(crate) struct UnixOwner {
    device: u64,
    inode: u64,
}

#[cfg(unix)]
impl Drop for BoundListener {
    fn drop(&mut self) {
        use std::os::unix::fs::MetadataExt as _;
        let Self::Unix { path, owner, .. } = self else {
            return;
        };
        // Remove only the socket we created; a racing rebind must survive.
        if let Ok(metadata) = std::fs::symlink_metadata(&path)
            && metadata.dev() == owner.device
            && metadata.ino() == owner.inode
        {
            let _ = std::fs::remove_file(&path);
        }
    }
}

/// `-4`/`-6`, and the `AddressFamily` config value, select one family.
pub(crate) fn family(plan: &Plan) -> Family {
    let mut family = Family::Any;
    for (key, value) in &plan.parsed.options {
        match (key.to_ascii_lowercase().as_str(), value.as_deref()) {
            ("4", _) => family = Family::V4,
            ("6", _) => family = Family::V6,
            ("addressfamily", Some(value)) => match value.to_ascii_lowercase().as_str() {
                "inet" => family = Family::V4,
                "inet6" => family = Family::V6,
                "any" => family = Family::Any,
                _ => {}
            },
            _ => {}
        }
    }
    for argument in &plan.parsed.argv {
        match argument.to_str() {
            Some("-4") => family = Family::V4,
            Some("-6") => family = Family::V6,
            Some("AddressFamily=inet") => family = Family::V4,
            Some("AddressFamily=inet6") => family = Family::V6,
            _ => {}
        }
    }
    family
}

/// OpenSSH boolean option lookup. Unknown options simply do not match.
pub(crate) fn option_flag(plan: &Plan, name: &str) -> bool {
    plan.parsed.options.iter().any(|(key, value)| {
        if !key.eq_ignore_ascii_case(name) && !key.eq_ignore_ascii_case(&format!("-o{name}")) {
            return false;
        }
        match value.as_deref() {
            None => true,
            Some(value) => matches!(
                value.to_ascii_lowercase().as_str(),
                "yes" | "true" | "1" | "on"
            ),
        }
    })
}

/// Resolve an unspecified bind address to its loopback equivalent for display
/// and connect tests. A listener must still report the address it bound.
pub(crate) fn loopback(address: SocketAddr) -> SocketAddr {
    match address {
        SocketAddr::V4(address) if address.ip().is_unspecified() => {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), address.port())
        }
        SocketAddr::V6(address) if address.ip().is_unspecified() => {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), address.port())
        }
        address => address,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::ffi::OsString;

    use crate::sshshim::{EffectiveHost, ParsedInvocation, Role, Target, Tier};

    fn plan_with(options: &[(&str, Option<&str>)], argv: &[&str]) -> Plan {
        let mut parsed = ParsedInvocation::empty(
            Role::Ssh,
            argv.iter().map(OsString::from).collect::<Vec<_>>(),
        );
        parsed.options = options
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.map(str::to_owned)))
            .collect();
        Plan {
            role: Role::Ssh,
            tier: Tier::Native,
            argv: parsed.argv.clone(),
            target: Some(Target::Name("laptop".to_owned())),
            host: EffectiveHost::empty("laptop"),
            required: BTreeSet::new(),
            parsed,
            explain: Vec::new(),
        }
    }

    #[test]
    fn family_options_and_argv_are_honored() {
        assert_eq!(family(&plan_with(&[], &[])), Family::Any);
        assert_eq!(family(&plan_with(&[], &["-4"])), Family::V4);
        assert_eq!(family(&plan_with(&[], &["-6"])), Family::V6);
        assert_eq!(
            family(&plan_with(&[("AddressFamily", Some("inet6"))], &[])),
            Family::V6
        );
        assert_eq!(family(&plan_with(&[("4", None)], &[])), Family::V4);
    }

    #[test]
    fn boolean_options_are_case_insensitive_and_explicit() {
        assert!(option_flag(
            &plan_with(&[("ExitOnForwardFailure", Some("yes"))], &[]),
            "exitonforwardfailure"
        ));
        assert!(!option_flag(
            &plan_with(&[("ExitOnForwardFailure", Some("no"))], &[]),
            "ExitOnForwardFailure"
        ));
        assert!(option_flag(
            &plan_with(&[("ClearAllForwardings", None)], &[]),
            "ClearAllForwardings"
        ));
        assert!(!option_flag(&plan_with(&[], &[]), "ClearAllForwardings"));
    }

    #[test]
    fn port_zero_is_reported_as_bound_and_wildcards_fail() {
        engine_test!({
            let bound = bind(
                &Listener::Tcp {
                    host: None,
                    port: 0,
                },
                Family::V4,
            )
            .await
            .unwrap();
            let address = bound.address().unwrap();
            assert!(address.port() != 0);
            assert!(address.ip().is_loopback());
            assert!(
                bind(
                    &Listener::Tcp {
                        host: Some("*".to_owned()),
                        port: 0,
                    },
                    Family::Any,
                )
                .await
                .is_err()
            );
        });
    }

    #[test]
    fn explicit_loopback_family_is_honored() {
        engine_test!({
            let v4 = bind(
                &Listener::Tcp {
                    host: Some("127.0.0.1".to_owned()),
                    port: 0,
                },
                Family::Any,
            )
            .await
            .unwrap()
            .address()
            .unwrap();
            assert!(v4.is_ipv4());
            let v6 = bind(
                &Listener::Tcp {
                    host: Some("::1".to_owned()),
                    port: 0,
                },
                Family::V6,
            )
            .await
            .unwrap()
            .address()
            .unwrap();
            assert!(v6.is_ipv6());
            assert!(
                bind(
                    &Listener::Tcp {
                        host: Some("::1".to_owned()),
                        port: 0,
                    },
                    Family::V4,
                )
                .await
                .is_err()
            );
        });
    }

    #[cfg(unix)]
    #[test]
    fn unix_listener_is_removed_on_drop() {
        let directory =
            std::env::temp_dir().join(format!("switchboard-forward-bind-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("listener.sock");
        let check = path.clone();
        let inside = check.clone();
        engine_test!({
            let bound = bind(&Listener::Unix(path), Family::Any).await.unwrap();
            assert!(inside.exists());
            drop(bound);
        });
        assert!(!check.exists());
        let _ = std::fs::remove_dir_all(&directory);
    }
}
