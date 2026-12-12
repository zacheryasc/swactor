//! Tier 1 native session. See `SSH_REPLACEMENT_SPEC.md` §5 and the completion
//! amendment §3.
//!
//! Planning selects this tier only when every required capability runs over the
//! peer protocol and the peer advertised the wire features the effective
//! options need. The session uses one `ShellOpen` request for both the login
//! shell and a remote command; environment, PTY, size, working directory, dial
//! deadline, retry budget, and address family travel in that frame. No banner,
//! no OpenSSH process, and no forwarding/agent state are mixed in.
//!
//! `ShellOpen` v1 is kept when no v2 feature is needed. A peer that predates
//! the capability query closes on `Features`; that is classified as v1
//! support, never as a mid-session fallback.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use swactor_process::TerminalSize;

#[cfg(not(test))]
use super::HARD_FAILURE_EXIT;
use super::features::{self, FeatureSet};
use super::keepalive::{Action, Keepalive};
#[cfg(not(test))]
use super::log::Logger;
use super::{Family, Plan, PlanError, Target, TtyMode};
use crate::protocol::Frame;

/// Everything the protocol session needs, derived from the plan without I/O.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeSession {
    pub target: String,
    pub command: Option<String>,
    pub pty: TtyMode,
    pub env: Vec<(String, String)>,
    pub connect_timeout_ms: u32,
    pub connection_attempts: u16,
    pub family: Family,
    /// Wire features this session needs; zero keeps the v1 opening frame.
    pub required_features: u64,
}

impl NativeSession {
    pub fn from_plan(plan: &Plan) -> Result<Self, PlanError> {
        let target = match &plan.target {
            Some(Target::Name(name)) => name.clone(),
            Some(Target::Key(key)) => key.to_string(),
            None => {
                return Err(PlanError::Other(
                    "native session without a destination".to_owned(),
                ));
            }
        };
        Ok(Self {
            target,
            command: remote_command(plan)?,
            pty: pty_mode(plan),
            env: environment(plan),
            connect_timeout_ms: connect_timeout_ms(plan)?,
            connection_attempts: connection_attempts_value(plan.host.connection_attempts),
            family: plan.host.address_family,
            required_features: required_features(plan),
        })
    }

    /// PTY auto requires all three stdio streams to be terminals.
    pub fn requests_terminal(
        &self,
        stdin_terminal: bool,
        stdout_terminal: bool,
        stderr_terminal: bool,
    ) -> bool {
        match self.pty {
            TtyMode::Force => true,
            TtyMode::Never => false,
            TtyMode::Auto => stdin_terminal && stdout_terminal && stderr_terminal,
        }
    }

    /// The protocol open request for this session. The command travels joined
    /// into one string and the daemon runs it through the account shell with
    /// `-c`/`/C`; an interactive session starts the login shell. The peer owns
    /// environment application and terminal allocation. `ShellOpenV2` is used
    /// only when the plan needs its deadline/retry/family fields.
    pub fn open_frame(&self, pty: bool, size: TerminalSize) -> Frame {
        if self.required_features & features::SHELL_OPEN_V2 != 0 {
            self.open_frame_v2(pty, size)
        } else {
            self.open_frame_v1(pty, size)
        }
    }

    fn open_frame_v1(&self, pty: bool, size: TerminalSize) -> Frame {
        Frame::ShellOpen {
            target: self.target.clone(),
            command: self.command.clone().map(|command| vec![command]),
            pty,
            size: pty.then_some(size),
            env: self.env.clone(),
            cwd: None,
        }
    }

    fn open_frame_v2(&self, pty: bool, size: TerminalSize) -> Frame {
        Frame::ShellOpenV2 {
            target: self.target.clone(),
            command: self.command.clone(),
            terminal: pty.then_some(size),
            env: self.env.clone(),
            cwd: None,
            connect_timeout_ms: self.connect_timeout_ms,
            connection_attempts: self.connection_attempts,
            family: self.family,
        }
    }
}

/// Wire features requested by this plan. Rows the registry calls native map
/// through `features::required_feature`; effective options contribute even
/// before the registry flips those rows to native, so a requested option is
/// never silently dropped.
pub fn required_features(plan: &Plan) -> u64 {
    super::plan::feature_requirements(&plan.parsed, &plan.host, &plan.required)
}

/// `ConnectTimeout` as wire milliseconds. `None` and zero mean "no deadline".
/// Values that cannot be represented are a plan error rather than a silent
/// truncation; option parsing already rejects absurd values.
pub fn connect_timeout_ms(plan: &Plan) -> Result<u32, PlanError> {
    let Some(timeout) = plan.host.connect_timeout else {
        return Ok(0);
    };
    let millis = timeout.as_millis();
    if millis == 0 {
        return Ok(0);
    }
    u32::try_from(millis).map_err(|_| PlanError::Usage("ConnectTimeout is too large".to_owned()))
}

/// `ConnectionAttempts` on the wire: zero is the canonical "one attempt" and
/// is what the daemon sees for an absent or explicit `1`.
pub fn connection_attempts_value(attempts: Option<u16>) -> u16 {
    match attempts {
        None | Some(0) | Some(1) => 0,
        Some(attempts) => attempts,
    }
}

/// Keepalive parameters after defaults: a missing or zero interval disables
/// the client probe; the count max defaults to OpenSSH's `3`.
pub fn keepalive_settings(plan: &Plan) -> Option<(Duration, u32)> {
    let interval = plan
        .host
        .server_alive
        .filter(|interval| !interval.is_zero())?;
    Some((interval, plan.host.server_alive_count_max.unwrap_or(3)))
}

/// Classify the answer to `Frame::Features`. `None` (the peer closed), an
/// error frame, and a reply from another feature-protocol version are v1;
/// unknown feature bits are preserved but ignored by [`FeatureSet::supports`].
/// Any other frame is a protocol error.
pub fn classify_features_reply(reply: Option<Frame>) -> Result<FeatureSet, PlanError> {
    match reply {
        None => Ok(FeatureSet::EMPTY),
        Some(Frame::FeaturesReply { protocol, features })
            if protocol == features::PROTOCOL_VERSION =>
        {
            Ok(FeatureSet::new(features))
        }
        Some(Frame::FeaturesReply { .. }) => Ok(FeatureSet::EMPTY),
        Some(Frame::Error(_)) => Ok(FeatureSet::EMPTY),
        Some(_) => Err(PlanError::Other(
            "local daemon sent an invalid feature reply".to_owned(),
        )),
    }
}

/// Process-lifetime feature cache keyed by the resolved peer. A name and the
/// same peer's public key share one entry when the name store resolves.
fn feature_cache() -> &'static Mutex<BTreeMap<String, FeatureSet>> {
    static CACHE: LazyLock<Mutex<BTreeMap<String, FeatureSet>>> =
        LazyLock::new(|| Mutex::new(BTreeMap::new()));
    &CACHE
}

fn cache_key(target: &Target) -> String {
    if let Some(key) = super::plan::resolved_peer_key(target) {
        return format!("node:{key}");
    }
    match target {
        Target::Key(key) => format!("node:{key}"),
        Target::Name(name) => format!("name:{name}"),
    }
}

pub fn cached_features(target: &Target) -> Option<FeatureSet> {
    feature_cache()
        .lock()
        .ok()
        .and_then(|cache| cache.get(&cache_key(target)).copied())
}

pub fn remember_features(target: &Target, features: FeatureSet) {
    if let Ok(mut cache) = feature_cache().lock() {
        cache.insert(cache_key(target), features);
    }
}

/// Preflight feature negotiation for planning. A successful answer (including
/// a v1 close) is cached for the process lifetime; a transport failure is not
/// cached and reads as empty so the ladder can fall back.
#[cfg(not(test))]
pub async fn peer_features(target: &Target) -> FeatureSet {
    if let Some(features) = cached_features(target) {
        return features;
    }
    match query_features(target).await {
        Ok(features) => {
            remember_features(target, features);
            features
        }
        Err(_) => FeatureSet::EMPTY,
    }
}

#[cfg(not(test))]
async fn query_features(target: &Target) -> Result<FeatureSet> {
    use crate::protocol::{read_frame, write_frame};

    let mut stream = crate::local_control::connect().await?;
    crate::shell_cli::handshake(&mut stream).await?;
    let target = match target {
        Target::Name(name) => name.clone(),
        Target::Key(key) => key.to_string(),
    };
    write_frame(&mut stream, &Frame::FeatureQuery { target }).await?;
    // The local daemon forwards the query to the peer. A pre-v2 peer closes
    // that stream and the daemon answers with zero feature bits; both mean v1.
    let reply = read_frame(&mut stream).await.unwrap_or_default();
    classify_features_reply(reply).map_err(|error| anyhow::anyhow!(error.to_string()))
}

/// Drive the protocol session. The binary's composition root owns the engine
/// and `TaskSpawner`; this helper owns no scheduling capability.
#[cfg(not(test))]
pub async fn drive(
    plan: &Plan,
    blocking: swactor_engine::BlockingWorkSender,
    clock: swactor_engine::EngineHandle,
) -> Result<i32> {
    // Forwarding-only invocations belong to the forwarding lane; a session is
    // never opened for `-N`/`-W`.
    if plan.parsed.forwarding_only() {
        return super::forward::run_plan(plan).await;
    }
    let session = match NativeSession::from_plan(plan) {
        Ok(session) => session,
        Err(error) => return Ok(hard_failure(plan.role, &error)),
    };
    let logger = Logger::for_plan(plan);
    // Forwards bind before the session starts and close with it. A plain
    // session never touches the forwarding rendezvous.
    let forwarding = if plan.requested_forwards() {
        match super::forward::attach(plan).await {
            Ok(forwarding) => forwarding,
            Err(error) => {
                logger.errors(plan.role, format_args!("{error:#}"));
                return Ok(HARD_FAILURE_EXIT);
            }
        }
    } else {
        None
    };
    let shell = session_loop(plan, session, &blocking, logger, clock);
    match forwarding {
        Some(forwarding) => run_attached(plan, forwarding, shell).await,
        None => shell.await,
    }
}

/// The shell owns the exit status, even if the separate forwarding mux
/// disconnects first. Dropping the wait future releases all listener tasks.
pub(super) async fn run_attached(
    plan: &Plan,
    mut forwarding: super::forward::client::Forwarding,
    shell: impl Future<Output = Result<i32>>,
) -> Result<i32> {
    tokio::pin!(shell);
    let result = tokio::select! {
        result = &mut shell => result,
        closed = forwarding.wait() => {
            if let Err(error) = closed {
                super::log::Logger::for_plan(plan).errors(plan.role, format_args!("{error:#}"));
            }
            return shell.await;
        }
    };
    forwarding.shutdown().await;
    result
}

/// CLI `-t`/`-T` wins; otherwise the effective config `RequestTTY`.
pub fn pty_mode(plan: &Plan) -> TtyMode {
    if plan.parsed.tty != TtyMode::Auto {
        plan.parsed.tty
    } else {
        plan.host.request_tty
    }
}

fn remote_command(plan: &Plan) -> Result<Option<String>, PlanError> {
    if !plan.parsed.remote_command.is_empty() {
        return join_command(&plan.parsed.remote_command).map(Some);
    }
    Ok(plan.host.remote_command.clone())
}

/// The command is joined with one ASCII space, with no added quoting. The
/// daemon receives one string; it decides how to run it through the account
/// shell.
pub fn join_command(parts: &[OsString]) -> Result<String, PlanError> {
    let mut joined = String::new();
    for (index, part) in parts.iter().enumerate() {
        let part = part
            .to_str()
            .ok_or_else(|| PlanError::Usage("remote command is not valid UTF-8".to_owned()))?;
        if index > 0 {
            joined.push(' ');
        }
        joined.push_str(part);
    }
    Ok(joined)
}

/// Local environment entries OpenSSH's client would consider: the fixed
/// allowlist, `SendEnv` patterns, then `SetEnv` overrides. Sorted by name so
/// the frame is deterministic.
pub fn environment(plan: &Plan) -> Vec<(String, String)> {
    let vars: BTreeMap<String, String> = std::env::vars_os()
        .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
        .collect();
    environment_from(plan, &vars)
}

pub fn environment_from(plan: &Plan, vars: &BTreeMap<String, String>) -> Vec<(String, String)> {
    let mut selected = BTreeMap::new();
    for (name, value) in vars {
        if allowlisted(name) {
            selected.insert(name.clone(), value.clone());
        }
    }
    for pattern in &plan.host.send_env {
        for (name, value) in vars {
            if glob_matches(pattern, name) {
                selected.insert(name.clone(), value.clone());
            }
        }
    }
    for (name, value) in &plan.host.set_env {
        selected.insert(name.clone(), value.clone());
    }
    selected.into_iter().collect()
}

pub(super) fn allowlisted(name: &str) -> bool {
    matches!(name, "LANG" | "TERM" | "TZ") || name.starts_with("LC_")
}

/// `SendEnv` uses OpenSSH's glob syntax: `*` and `?`.
fn glob_matches(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    let (mut p, mut t) = (0, 0);
    let (mut star, mut retry) = (None, 0);
    while t < text.len() {
        if p < pattern.len() && (pattern[p] == '?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == '*' {
            star = Some(p);
            retry = t;
            p += 1;
        } else if let Some(position) = star {
            p = position + 1;
            retry += 1;
            t = retry;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == '*' {
        p += 1;
    }
    p == pattern.len()
}

#[cfg(not(test))]
async fn session_loop(
    plan: &Plan,
    session: NativeSession,
    blocking: &swactor_engine::BlockingWorkSender,
    logger: Logger,
    clock: swactor_engine::EngineHandle,
) -> Result<i32> {
    use std::io::IsTerminal;

    use tokio::io::{AsyncWriteExt, stderr, stdout};
    use tokio::sync::mpsc;

    use crate::cli_terminal::Terminal;
    use crate::protocol::{SessionKind, SessionReader, read_frame, write_frame};
    use crate::shell_cli;

    let stdin_terminal = std::io::stdin().is_terminal();
    let stdout_terminal = std::io::stdout().is_terminal();
    let stderr_terminal = std::io::stderr().is_terminal();
    let pty = session.requests_terminal(stdin_terminal, stdout_terminal, stderr_terminal);

    let mut stream = crate::local_control::connect().await?;
    shell_cli::handshake(&mut stream).await?;

    let required = session.required_features;
    if required != 0 {
        let advertised = match plan.target.as_ref().and_then(cached_features) {
            Some(features) => features,
            None => {
                logger.debug(
                    plan.role,
                    format_args!("negotiating native features 0x{required:x}"),
                );
                write_frame(&mut stream, &Frame::Features).await?;
                let reply = match read_frame(&mut stream).await {
                    Ok(reply) => reply,
                    Err(error) => {
                        logger.debug(plan.role, format_args!("feature query closed: {error}"));
                        None
                    }
                };
                let features = match classify_features_reply(reply) {
                    Ok(features) => features,
                    Err(error) => return Ok(hard_failure(plan.role, &error)),
                };
                if let Some(target) = &plan.target {
                    remember_features(target, features);
                }
                features
            }
        };
        if !advertised.supports(required) {
            logger.errors(
                plan.role,
                format_args!("peer lacks required native features 0x{required:x}"),
            );
            return Ok(HARD_FAILURE_EXIT);
        }
        logger.debug(
            plan.role,
            format_args!("peer features 0x{:x}", advertised.bits()),
        );
    }

    let mut terminal = if pty && stdin_terminal {
        Some(Terminal::open(blocking)?)
    } else {
        None
    };
    let size = terminal
        .as_ref()
        .map(|terminal| terminal.size)
        .unwrap_or(DEFAULT_TERMINAL_SIZE);
    write_frame(&mut stream, &session.open_frame(pty, size)).await?;
    let (mut reader, mut writer) = crate::local_control::split(&mut stream);

    // Forwards already reported bound inside `drive`; wait for the shell's
    // admission before reporting so the parent's 0 means the session exists.
    shell_cli::await_ready(&mut reader, None).await?;
    super::detach::report_ready();

    // One writer pump owns the stream; stdin, terminal events, and keepalive
    // frames are multiplexed through it so no two pumps interleave bytes.
    let (frames, mut frame_rx) = mpsc::channel::<Frame>(64);
    let pump = async move {
        while let Some(frame) = frame_rx.recv().await {
            shell_cli::write_input_frame(&mut writer, &frame).await?;
        }
        Ok::<(), anyhow::Error>(())
    };

    let send_frames = frames.clone();
    let send = async move {
        match terminal.as_mut() {
            Some(terminal) => forward_terminal(terminal, send_frames).await,
            None => forward_stdin(&mut tokio::io::stdin(), send_frames, pty).await,
        }
    };

    let mut keepalive = (required & features::KEEPALIVE != 0)
        .then(|| keepalive_settings(plan))
        .flatten()
        .map(|(interval, count_max)| Keepalive::new(Some(interval), count_max, Instant::now()));
    let receive_frames = frames.clone();
    let receive = async move {
        // Keepalive starts only after `Ready`; the daemon's local liveness
        // `Ping` is a clock tick, not peer activity, so it never resets the
        // budget by itself.
        if let Some(state) = keepalive.as_mut() {
            state.on_rx(Instant::now());
        }
        let mut output = stdout();
        let mut error = stderr();
        let mut reader = SessionReader::new(reader);
        loop {
            // Keepalive needs a wakeup even when the session is silent. The
            // engine clock owns the deadline so the actor lint can audit it.
            let wait = keepalive
                .as_ref()
                .and_then(|state| state.wait(Instant::now()));
            let packet = match wait {
                Some(wait) => match clock.timeout(wait, reader.next()).await {
                    Ok(packet) => packet,
                    Err(_) => {
                        if let Some(state) = keepalive.as_mut() {
                            match state.poll(Instant::now()) {
                                Action::Idle => {}
                                Action::Send => {
                                    if receive_frames.send(Frame::Keepalive).await.is_err() {
                                        return std::future::pending().await;
                                    }
                                    logger.trace(plan.role, "keepalive sent");
                                }
                                Action::Failed => {
                                    logger.errors(
                                        plan.role,
                                        "peer stopped answering keepalive probes",
                                    );
                                    return Ok(HARD_FAILURE_EXIT);
                                }
                            }
                        }
                        continue;
                    }
                },
                None => reader.next().await,
            }?
            .ok_or_else(|| anyhow::anyhow!("local daemon disconnected before the shell exited"))?;
            let ping = matches!(&packet.kind, SessionKind::Control(Frame::Ping));
            if let Some(state) = keepalive.as_mut() {
                let now = Instant::now();
                if !ping {
                    state.on_rx(now);
                }
                match state.poll(now) {
                    Action::Idle => {}
                    Action::Send => {
                        if receive_frames.send(Frame::Keepalive).await.is_err() {
                            return std::future::pending().await;
                        }
                        logger.trace(plan.role, "keepalive sent");
                    }
                    Action::Failed => {
                        logger.errors(plan.role, "peer stopped answering keepalive probes");
                        return Ok(HARD_FAILURE_EXIT);
                    }
                }
            }
            match &packet.kind {
                SessionKind::Control(Frame::Ping | Frame::Keepalive | Frame::KeepaliveAck) => {}
                SessionKind::Stdout => {
                    output.write_all(packet.payload()).await?;
                    output.flush().await?;
                }
                SessionKind::Stderr => {
                    error.write_all(packet.payload()).await?;
                    error.flush().await?;
                }
                SessionKind::Control(Frame::Exit(status)) => return Ok(*status),
                SessionKind::Control(Frame::Error(error)) => anyhow::bail!("{error}"),
                _ => anyhow::bail!("local daemon sent an unexpected shell frame"),
            }
        }
    };

    let result = tokio::select! {
        result = send => result,
        result = receive => result,
        result = pump => {
            result?;
            Ok(0)
        }
    };
    let status = result?;
    stdout().flush().await?;
    stderr().flush().await?;
    Ok(status)
}

#[cfg(not(test))]
const DEFAULT_TERMINAL_SIZE: swactor_process::TerminalSize =
    swactor_process::TerminalSize { rows: 24, cols: 80 };

#[cfg(not(test))]
async fn forward_stdin(
    input: &mut (impl tokio::io::AsyncRead + Unpin + ?Sized),
    frames: tokio::sync::mpsc::Sender<Frame>,
    pty: bool,
) -> Result<i32> {
    use tokio::io::AsyncReadExt;

    let mut buffer = vec![0u8; crate::protocol::MAX_DATA];
    loop {
        let count = input.read(&mut buffer).await?;
        if count == 0 {
            // A PTY cannot half-close: StdinClosed cancels the entire session.
            // With forced allocation, drain the command's output and real exit.
            if !pty {
                let _ = frames.send(Frame::StdinClosed).await;
            }
            return std::future::pending().await;
        }
        if frames
            .send(Frame::Stdin(buffer[..count].to_vec()))
            .await
            .is_err()
        {
            return std::future::pending().await;
        }
    }
}

#[cfg(not(test))]
async fn forward_terminal(
    terminal: &mut crate::cli_terminal::Terminal,
    frames: tokio::sync::mpsc::Sender<Frame>,
) -> Result<i32> {
    use crate::cli_terminal::Event;

    let completion = terminal.take_completion();
    let events = terminal.events();
    let send = async {
        while let Some(event) = events.recv().await {
            let frame = match event {
                Event::Resize(size) => Frame::Resize(size),
                Event::Input(bytes) => Frame::Stdin(bytes),
            };
            if frames.send(frame).await.is_err() {
                return std::future::pending().await;
            }
        }
        std::future::pending::<Result<i32>>().await
    };
    tokio::select! {
        biased;
        result = completion => {
            result
                .map_err(|error| anyhow::anyhow!("terminal input worker disappeared: {error}"))??;
            Ok(0)
        }
        result = send => result,
    }
}

#[cfg(not(test))]
fn hard_failure(role: super::Role, error: &PlanError) -> i32 {
    eprintln!("{}: {error}", role.program());
    HARD_FAILURE_EXIT
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::sshshim::{EffectiveHost, ParsedInvocation, Plan, Role, Tier};

    fn plan(host: EffectiveHost, command: &[&str], tty: TtyMode, target: Target) -> Plan {
        let argv: Vec<OsString> = vec![OsString::from("laptop")];
        let mut parsed = ParsedInvocation::empty(Role::Ssh, argv.clone());
        parsed.destination = Some("laptop".to_owned());
        parsed.remote_command = command.iter().map(OsString::from).collect();
        parsed.tty = tty;
        Plan {
            role: Role::Ssh,
            tier: Tier::Native,
            argv,
            target: Some(target),
            host,
            required: BTreeSet::new(),
            parsed,
            explain: Vec::new(),
        }
    }

    fn name() -> Target {
        Target::Name("laptop".to_owned())
    }

    #[test]
    fn detach_requests_are_validated_before_a_native_session() {
        let mut plan = plan(EffectiveHost::empty("laptop"), &[], TtyMode::Auto, name());
        plan.parsed
            .options
            .push(("forkafterauthentication".to_owned(), Some("yes".to_owned())));
        assert!(crate::sshshim::detach::validate(&plan).unwrap());

        plan.parsed.tty = TtyMode::Force;
        assert!(crate::sshshim::detach::validate(&plan).is_err());
    }

    #[test]
    fn stdio_forward_is_forwarding_only() {
        let mut plan = plan(EffectiveHost::empty("laptop"), &[], TtyMode::Auto, name());
        assert!(!plan.parsed.forwarding_only());
        plan.parsed.forwards.push(crate::sshshim::ForwardSpec {
            bind: None,
            dial: crate::sshshim::DialSpec::Tcp {
                host: "db".to_owned(),
                port: 22,
            },
        });
        assert!(plan.parsed.forwarding_only());
    }

    #[test]
    fn remote_command_is_joined_with_one_ascii_space() {
        let plan = plan(
            EffectiveHost::empty("laptop"),
            &["$SHELL", "-c", "echo a b"],
            TtyMode::Auto,
            name(),
        );
        let session = NativeSession::from_plan(&plan).unwrap();
        assert_eq!(session.command.as_deref(), Some("$SHELL -c echo a b"));
    }

    #[test]
    fn config_remote_command_is_used_when_argv_has_none() {
        let mut host = EffectiveHost::empty("laptop");
        host.remote_command = Some("uptime -p".to_owned());
        let session = NativeSession::from_plan(&plan(host, &[], TtyMode::Auto, name())).unwrap();
        assert_eq!(session.command.as_deref(), Some("uptime -p"));
    }

    #[test]
    fn explicit_tty_flag_beats_config_and_auto_needs_all_three_streams() {
        let mut host = EffectiveHost::empty("laptop");
        host.request_tty = TtyMode::Never;
        let forced =
            NativeSession::from_plan(&plan(host.clone(), &[], TtyMode::Force, name())).unwrap();
        assert_eq!(forced.pty, TtyMode::Force);
        assert!(forced.requests_terminal(false, false, false));

        host.request_tty = TtyMode::Force;
        let auto = NativeSession::from_plan(&plan(host, &[], TtyMode::Auto, name())).unwrap();
        assert_eq!(auto.pty, TtyMode::Force);
        assert!(auto.requests_terminal(false, false, false));

        let auto = NativeSession::from_plan(&plan(
            EffectiveHost::empty("laptop"),
            &[],
            TtyMode::Auto,
            name(),
        ))
        .unwrap();
        assert!(auto.requests_terminal(true, true, true));
        assert!(!auto.requests_terminal(true, true, false));

        let never = NativeSession::from_plan(&plan(
            EffectiveHost::empty("laptop"),
            &[],
            TtyMode::Never,
            name(),
        ))
        .unwrap();
        assert!(!never.requests_terminal(true, true, true));
    }

    #[test]
    fn environment_is_an_allowlist_plus_send_and_set() {
        let mut host = EffectiveHost::empty("laptop");
        host.send_env = vec!["FOO".to_owned(), "BA*".to_owned()];
        host.set_env = vec![
            ("FOO".to_owned(), "set".to_owned()),
            ("BAZ".to_owned(), "b".to_owned()),
        ];
        let vars = BTreeMap::from([
            ("LANG".to_owned(), "en_US.UTF-8".to_owned()),
            ("LC_ALL".to_owned(), "C".to_owned()),
            ("TERM".to_owned(), "xterm".to_owned()),
            ("TZ".to_owned(), "UTC".to_owned()),
            ("PATH".to_owned(), "/usr/bin".to_owned()),
            ("FOO".to_owned(), "local".to_owned()),
            ("BAR".to_owned(), "bar".to_owned()),
            ("BAZ".to_owned(), "local".to_owned()),
        ]);
        let plan = plan(host, &[], TtyMode::Auto, name());
        assert_eq!(
            environment_from(&plan, &vars),
            [
                ("BAR".to_owned(), "bar".to_owned()),
                ("BAZ".to_owned(), "b".to_owned()),
                ("FOO".to_owned(), "set".to_owned()),
                ("LANG".to_owned(), "en_US.UTF-8".to_owned()),
                ("LC_ALL".to_owned(), "C".to_owned()),
                ("TERM".to_owned(), "xterm".to_owned()),
                ("TZ".to_owned(), "UTC".to_owned()),
            ]
        );
    }

    #[test]
    fn git_protocol_negotiation_requires_explicit_sendenv() {
        let vars = BTreeMap::from([("GIT_PROTOCOL".to_owned(), "version=2".to_owned())]);
        let mut plan = plan(EffectiveHost::empty("laptop"), &[], TtyMode::Auto, name());
        assert!(environment_from(&plan, &vars).is_empty());
        plan.host.send_env.push("GIT_PROTOCOL".to_owned());
        assert_eq!(
            environment_from(&plan, &vars),
            [("GIT_PROTOCOL".to_owned(), "version=2".to_owned())]
        );
    }

    #[test]
    fn a_key_destination_becomes_the_protocol_target() {
        let key = iroh::SecretKey::generate().public();
        let session = NativeSession::from_plan(&plan(
            EffectiveHost::empty("laptop"),
            &[],
            TtyMode::Auto,
            Target::Key(key),
        ))
        .unwrap();
        assert_eq!(session.target, key.to_string());
    }

    #[test]
    fn shell_open_carries_command_environment_pty_and_size() {
        let size = TerminalSize {
            rows: 40,
            cols: 100,
        };
        let mut session = NativeSession {
            target: "laptop".to_owned(),
            command: Some("echo hi".to_owned()),
            pty: TtyMode::Force,
            env: vec![("LANG".to_owned(), "C".to_owned())],
            connect_timeout_ms: 0,
            connection_attempts: 0,
            family: Family::Any,
            required_features: 0,
        };
        assert_eq!(
            session.open_frame(true, size),
            Frame::ShellOpen {
                target: "laptop".to_owned(),
                command: Some(vec!["echo hi".to_owned()]),
                pty: true,
                size: Some(size),
                env: vec![("LANG".to_owned(), "C".to_owned())],
                cwd: None,
            }
        );

        session.command = None;
        assert_eq!(
            session.open_frame(true, size),
            Frame::ShellOpen {
                target: "laptop".to_owned(),
                command: None,
                pty: true,
                size: Some(size),
                env: vec![("LANG".to_owned(), "C".to_owned())],
                cwd: None,
            }
        );
        assert_eq!(
            session.open_frame(false, size),
            Frame::ShellOpen {
                target: "laptop".to_owned(),
                command: None,
                pty: false,
                size: None,
                env: vec![("LANG".to_owned(), "C".to_owned())],
                cwd: None,
            }
        );

        // Keepalive alone does not force the versioned opening frame.
        session.required_features = features::KEEPALIVE;
        assert!(matches!(
            session.open_frame(true, size),
            Frame::ShellOpen { pty: true, .. }
        ));
    }

    #[test]
    fn shell_open_v2_maps_the_plan_dial_fields() {
        let size = TerminalSize { rows: 24, cols: 80 };
        let session = NativeSession {
            target: "laptop".to_owned(),
            command: Some("echo hi".to_owned()),
            pty: TtyMode::Force,
            env: vec![("LANG".to_owned(), "C".to_owned())],
            connect_timeout_ms: 1500,
            connection_attempts: 4,
            family: Family::Inet6,
            required_features: features::SHELL_OPEN_V2,
        };
        assert_eq!(
            session.open_frame(true, size),
            Frame::ShellOpenV2 {
                target: "laptop".to_owned(),
                command: Some("echo hi".to_owned()),
                terminal: Some(size),
                env: vec![("LANG".to_owned(), "C".to_owned())],
                cwd: None,
                connect_timeout_ms: 1500,
                connection_attempts: 4,
                family: Family::Inet6,
            }
        );
        assert_eq!(
            session.open_frame(false, size),
            Frame::ShellOpenV2 {
                target: "laptop".to_owned(),
                command: Some("echo hi".to_owned()),
                terminal: None,
                env: vec![("LANG".to_owned(), "C".to_owned())],
                cwd: None,
                connect_timeout_ms: 1500,
                connection_attempts: 4,
                family: Family::Inet6,
            }
        );
    }

    #[test]
    fn a_plan_without_a_target_is_an_error() {
        let mut plan = plan(EffectiveHost::empty("laptop"), &[], TtyMode::Auto, name());
        plan.target = None;
        assert!(NativeSession::from_plan(&plan).is_err());
    }

    #[test]
    fn v1_peer_close_and_error_replies_classify_as_empty() {
        assert_eq!(classify_features_reply(None).unwrap(), FeatureSet::EMPTY);
        assert_eq!(
            classify_features_reply(Some(Frame::Error("unknown frame".to_owned()))).unwrap(),
            FeatureSet::EMPTY
        );
        assert!(classify_features_reply(Some(Frame::Ready)).is_err());
    }

    #[test]
    fn another_feature_protocol_version_is_v1() {
        let reply = Some(Frame::FeaturesReply {
            protocol: features::PROTOCOL_VERSION + 1,
            features: features::SHELL_OPEN_V2,
        });
        assert_eq!(
            classify_features_reply(reply).unwrap(),
            FeatureSet::EMPTY,
            "a version the shim cannot interpret must not enable v2"
        );
    }

    #[test]
    fn unknown_feature_bits_are_preserved_and_ignored() {
        let reply = Some(Frame::FeaturesReply {
            protocol: features::PROTOCOL_VERSION,
            features: features::SHELL_OPEN_V2 | (1 << 40),
        });
        let advertised = classify_features_reply(reply).unwrap();
        assert!(advertised.supports(features::SHELL_OPEN_V2));
        assert!(!advertised.supports(features::KEEPALIVE));
        assert_eq!(advertised.bits(), features::SHELL_OPEN_V2 | (1 << 40));
    }

    #[test]
    fn resolved_features_are_cached_per_peer_identity() {
        let key = iroh::SecretKey::generate().public();
        let target = Target::Key(key);
        assert_eq!(cached_features(&target), None);
        remember_features(
            &target,
            FeatureSet::new(features::SHELL_OPEN_V2 | features::KEEPALIVE),
        );
        assert_eq!(
            cached_features(&target),
            Some(FeatureSet::new(
                features::SHELL_OPEN_V2 | features::KEEPALIVE
            ))
        );
    }

    #[test]
    fn required_bits_come_from_native_rows_and_effective_options() {
        let required: BTreeSet<&'static str> =
            ["B9", "B10", "B13", "D8", "A1"].into_iter().collect();
        // Simulate lane-3 flipping B9/B10 to native.
        let bits = crate::sshshim::plan::required_capability_features(&required, |id| {
            matches!(id, "B9" | "B10" | "B13")
        });
        assert_eq!(bits, features::SHELL_OPEN_V2 | features::KEEPALIVE);

        let mut host = EffectiveHost::empty("laptop");
        host.connect_timeout = Some(Duration::from_millis(500));
        let empty = BTreeSet::new();
        assert_eq!(
            crate::sshshim::plan::feature_requirements(
                &ParsedInvocation::empty(Role::Ssh, Vec::new()),
                &host,
                &empty,
            ),
            features::SHELL_OPEN_V2
        );
        assert_eq!(
            required_features(&plan(host, &[], TtyMode::Auto, name())),
            features::SHELL_OPEN_V2
        );

        let mut host = EffectiveHost::empty("laptop");
        host.server_alive = Some(Duration::from_secs(15));
        assert_eq!(
            crate::sshshim::plan::feature_requirements(
                &ParsedInvocation::empty(Role::Ssh, Vec::new()),
                &host,
                &empty,
            ),
            features::KEEPALIVE
        );
    }

    #[test]
    fn timeouts_attempts_and_family_map_to_wire_values() {
        let mut host = EffectiveHost::empty("laptop");
        host.connect_timeout = Some(Duration::from_millis(1250));
        host.connection_attempts = Some(3);
        host.address_family = Family::Inet;
        let session = NativeSession::from_plan(&plan(host, &[], TtyMode::Auto, name())).unwrap();
        assert_eq!(session.connect_timeout_ms, 1250);
        assert_eq!(session.connection_attempts, 3);
        assert_eq!(session.family, Family::Inet);

        let mut host = EffectiveHost::empty("laptop");
        host.connect_timeout = Some(Duration::ZERO);
        host.connection_attempts = Some(1);
        let session = NativeSession::from_plan(&plan(host, &[], TtyMode::Auto, name())).unwrap();
        assert_eq!(session.connect_timeout_ms, 0);
        assert_eq!(session.connection_attempts, 0);
        assert_eq!(connection_attempts_value(None), 0);
        assert_eq!(connection_attempts_value(Some(0)), 0);
        assert_eq!(connection_attempts_value(Some(2)), 2);
    }

    #[test]
    fn keepalive_settings_disable_at_zero_and_default_count_to_three() {
        let mut host = EffectiveHost::empty("laptop");
        assert_eq!(
            keepalive_settings(&plan(host.clone(), &[], TtyMode::Auto, name())),
            None
        );
        host.server_alive = Some(Duration::ZERO);
        assert_eq!(
            keepalive_settings(&plan(host.clone(), &[], TtyMode::Auto, name())),
            None
        );
        host.server_alive = Some(Duration::from_secs(15));
        assert_eq!(
            keepalive_settings(&plan(host.clone(), &[], TtyMode::Auto, name())),
            Some((Duration::from_secs(15), 3))
        );
        host.server_alive_count_max = Some(5);
        assert_eq!(
            keepalive_settings(&plan(host, &[], TtyMode::Auto, name())),
            Some((Duration::from_secs(15), 5))
        );
    }

    #[test]
    fn keepalive_state_transitions_ack_and_failure() {
        let start = Instant::now();
        let interval = Duration::from_secs(10);
        let mut state = Keepalive::new(Some(interval), 3, start);
        assert_eq!(state.poll(start), Action::Idle);
        assert_eq!(state.poll(start + Duration::from_secs(10)), Action::Send);
        // No ack: each missed interval consumes one probe.
        assert_eq!(state.poll(start + Duration::from_secs(20)), Action::Send);
        assert_eq!(state.poll(start + Duration::from_secs(30)), Action::Send);
        assert_eq!(state.poll(start + Duration::from_secs(40)), Action::Failed);

        let mut state = Keepalive::new(Some(interval), 3, start);
        assert_eq!(state.poll(start + Duration::from_secs(10)), Action::Send);
        state.on_ack(start + Duration::from_secs(12));
        assert_eq!(state.poll(start + Duration::from_secs(12)), Action::Idle);
        assert_eq!(state.poll(start + Duration::from_secs(22)), Action::Send);

        // Any inbound frame resets like an ack.
        state.on_rx(start + Duration::from_secs(25));
        assert_eq!(state.poll(start + Duration::from_secs(30)), Action::Idle);

        let mut disabled = Keepalive::new(Some(Duration::ZERO), 3, start);
        for second in [0, 10, 100, 1000] {
            assert_eq!(
                disabled.poll(start + Duration::from_secs(second)),
                Action::Idle
            );
        }
    }
}
