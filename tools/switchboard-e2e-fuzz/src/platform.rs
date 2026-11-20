//! Closed PowerShell workload recipes shared by Wine and native Windows.
use crate::case::{Expected, Recipe};

fn quoted(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

pub(crate) fn powershell(recipe: &Recipe) -> Vec<u8> {
    let text = match recipe {
        Recipe::Binary { length, offset, exit } => format!(
            "$b = [byte[]]::new({length}); for ($i=0; $i -lt $b.Length; $i++) {{ $b[$i]=[byte](($i+{offset})%256) }}; $o=[Console]::OpenStandardOutput(); $o.Write($b,0,$b.Length); $o.Flush(); [Array]::Reverse($b); $e=[Console]::OpenStandardError(); $e.Write($b,0,$b.Length); $e.Flush(); exit {exit}\n"),
        Recipe::Print { text, stderr, exit, newline } => {
            let stream = if *stderr { "Error" } else { "Out" };
            let value = if *newline { format!("{}+\"`n\"", quoted(text)) } else { quoted(text) };
            let mut result = format!("[Console]::{stream}.Write({value})");
            if let Some(code) = exit { result.push_str(&format!("; exit {code}")); }
            result.push('\n');
            result
        }
        Recipe::Hold { marker } => format!("[Console]::Out.Write({}+\"`n\"); $null=[Console]::ReadLine()\n", quoted(marker)),
        Recipe::Release { text, exit } => {
            let encoded: String = text.as_bytes().iter().map(|byte| format!("{byte:02x}")).collect();
            format!("#release-{encoded}\nexit {exit}\n")
        },
        Recipe::Quiet { marker, seconds } => format!("[Console]::Out.Write({}+\"`n\"); Start-Sleep -Seconds {seconds}\n", quoted(marker)),
        Recipe::SetState { value } => format!("$global:swactorProof={}; $p=Join-Path $env:TEMP 'e2e-state'; New-Item -ItemType Directory -Force $p | Out-Null; Set-Location $p; [Console]::Out.WriteLine('STATE_SET')\n", quoted(value)),
        Recipe::CheckState { value } => match value {
            Some(value) => format!("if ($global:swactorProof -ceq {} -and (Split-Path -Leaf (Get-Location).Path) -eq 'e2e-state') {{ [Console]::Out.WriteLine('STATE_OK') }} else {{ exit 92 }}\n", quoted(value)),
            None => "if ($null -eq (Get-Variable swactorProof -Scope Global -ErrorAction SilentlyContinue)) { [Console]::Out.WriteLine('STATE_FRESH') } else { exit 92 }\n".to_owned(),
        },
        Recipe::OutputFlood { marker } => format!("[Console]::Out.Write({}+\"`n\"); $b=[byte[]]::new(4096); $o=[Console]::OpenStandardOutput(); while ($true) {{ $o.Write($b,0,$b.Length); $o.Flush() }}\n", quoted(marker)),
        Recipe::SideEffect { marker } => format!("$p=Join-Path $env:TEMP 'e2e-side-effects'; [IO.File]::AppendAllText($p,{}+\"`n\"); [Console]::Out.Write({}+\"`n\")\n", quoted(marker), quoted(marker)),
    };
    text.into_bytes()
}

pub(crate) fn matches(expected: &Expected, actual: &[u8]) -> bool {
    match expected {
        Expected::Empty => actual.is_empty(),
        Expected::Bytes(bytes) => bytes == actual,
        Expected::Pattern {
            length,
            offset,
            reverse,
        } => {
            actual.len() == *length
                && actual.iter().enumerate().all(|(i, byte)| {
                    let position = if *reverse { length - i - 1 } else { i };
                    *byte == (position as u8).wrapping_add(*offset)
                })
        }
        Expected::Contains(marker) => actual
            .windows(marker.len().max(1))
            .any(|part| part == marker.as_bytes()),
        Expected::Any => true,
    }
}

pub(crate) struct Relay {
    pub _server: iroh_relay::server::Server,
    /// Retained so the relay task's runtime stays alive for the fixture's lifetime.
    pub _engine: swactor_engine::Engine,
    pub url: String,
}

impl Relay {
    pub fn start(address: std::net::Ipv4Addr) -> Result<Self, crate::case::Failure> {
        use crate::case::{Failure, FailureClass};
        use swactor_engine::{Engine, TokioBackend, TokioConfig};
        let failure =
            |detail: String| Failure::new(FailureClass::Setup, "local-relay", "relay", detail);
        let backend = TokioBackend::new(TokioConfig {
            worker_threads: 2,
            ..Default::default()
        })
        .map_err(|error| failure(error.to_string()))?;
        let engine = Engine::new(
            swactor::runtime::RuntimeParts::new(Default::default()),
            backend,
        )
        .map_err(|error| failure(error.to_string()))?;
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        engine.task_spawner().spawn(async move {
            let mut relay = iroh_relay::server::RelayConfig::new((address, 0));
            relay.key_cache_capacity = Some(256);
            let mut config = iroh_relay::server::ServerConfig::default();
            config.relay = Some(relay);
            let result = iroh_relay::server::Server::spawn(config).await;
            let _ = sender.send(result);
        });
        let server = receiver
            .recv_timeout(std::time::Duration::from_secs(15))
            .map_err(|error| failure(error.to_string()))?
            .map_err(|error| failure(error.to_string()))?;
        let url = server
            .http_url()
            .ok_or_else(|| failure("HTTP listener missing".to_owned()))?
            .to_string();
        Ok(Self {
            _engine: engine,
            _server: server,
            url,
        })
    }

    #[cfg(target_os = "linux")]
    pub fn unauthorized(&self, operator: &str) -> Result<(), crate::case::Failure> {
        use crate::case::{Failure, FailureClass};
        let failure = |detail: String| {
            Failure::new(FailureClass::Product, "authority", "untrusted-peer", detail)
        };
        let operator = operator
            .parse::<iroh::PublicKey>()
            .map_err(|error| failure(error.to_string()))?;
        let relay = self
            .url
            .parse::<iroh::RelayUrl>()
            .map_err(|error| failure(error.to_string()))?;
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        self._engine.task_spawner().spawn(async move {
            let result = async {
                let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
                    .relay_mode(iroh::RelayMode::Custom(relay.clone().into()))
                    .bind()
                    .await
                    .map_err(|error| error.to_string())?;
                let result = async {
                    let connection = endpoint
                        .connect(
                            iroh::EndpointAddr::new(operator).with_relay_url(relay),
                            b"swactor/shell/1",
                        )
                        .await
                        .map_err(|error| error.to_string())?;
                    match connection.closed().await {
                        iroh::endpoint::ConnectionError::ApplicationClosed(close)
                            if close.error_code.into_inner() == 1 =>
                        {
                            Ok(())
                        }
                        error => Err(format!(
                            "expected application rejection code 1, got {error}"
                        )),
                    }
                }
                .await;
                endpoint.close().await;
                result
            }
            .await;
            let _ = sender.send(result);
        });
        receiver
            .recv_timeout(std::time::Duration::from_secs(45))
            .map_err(|error| failure(error.to_string()))?
            .map_err(failure)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn release_cannot_inject_shell_commands() {
        let source = String::from_utf8(powershell(&Recipe::Release {
            text: "x\nexit 77; ' #".into(),
            exit: 3,
        }))
        .unwrap();
        assert_eq!(source.lines().count(), 2);
        assert!(source.starts_with("#release-"));
        assert!(source.ends_with("\nexit 3\n"));
    }
    #[test]
    fn literal_quotes_stay_in_a_closed_powershell_string() {
        let source = String::from_utf8(powershell(&Recipe::Print {
            text: "'; exit 77; #".into(),
            stderr: false,
            exit: Some(0),
            newline: true,
        }))
        .unwrap();
        assert_eq!(
            source,
            "[Console]::Out.Write('''; exit 77; #'+\"`n\"); exit 0\n"
        );
    }
    #[test]
    fn binary_pattern_is_byte_exact_including_reverse_wrap() {
        assert!(matches(
            &Expected::Pattern {
                length: 3,
                offset: 255,
                reverse: false
            },
            &[255, 0, 1]
        ));
        assert!(matches(
            &Expected::Pattern {
                length: 3,
                offset: 255,
                reverse: true
            },
            &[1, 0, 255]
        ));
        assert!(!matches(
            &Expected::Pattern {
                length: 3,
                offset: 255,
                reverse: true
            },
            &[1, 0]
        ));
    }
}
