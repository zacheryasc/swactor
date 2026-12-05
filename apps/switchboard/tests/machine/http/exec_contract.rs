use std::collections::BTreeSet;
use std::{fs, io};

use switchboard::machine::wire::{ExecEnd, ExecFrame, ExecKey};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::oneshot;

use super::super::pattern;
use super::*;

const PROBE: &str = "/exec-probe";
const RECORD: &[&str] = &[PROBE, "record"];
const MAX_TEST_BODY: usize = 64 * 1024;

pub(super) async fn contract(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    relay: &FaultRelay<'_>,
    cgroup: &Path,
) {
    let token = "http-exec-contract";
    let node = relay.member.id;
    let created = browser
        .request(
            "POST",
            &path(node, "instances"),
            headers,
            Some(&create_body(token)),
        )
        .await
        .json(202);
    let id_text = text(&created["id"]);
    let id = u128::from_str_radix(id_text, 16).unwrap().to_be_bytes();
    let instance = path(node, &format!("instances/{id_text}"));
    let direct = exec_route(node, id);
    let fault = exec_route(relay.endpoint.id(), id);
    wait_phase(browser, headers, node, id_text, "running").await;
    let marker = Path::new("/state/mounts")
        .join(id_text)
        .join("data/exec-count");
    let allocation = observed(cgroup);
    assert_eq!(token_row(token), Some((id, "running".into(), 1)));
    assert!(!marker.exists());

    no_machine_session(browser.clock, relay.endpoint, async {
        let record = json!({"argv": RECORD});
        let mut no_cookie = headers.clone();
        no_cookie.remove(header::COOKIE);
        browser
            .request("POST", &fault, &no_cookie, Some(&record))
            .await
            .expect_code(401, "unauthorized");
        let mut no_csrf = headers.clone();
        no_csrf.remove("x-switchboard-csrf");
        browser
            .request("POST", &fault, &no_csrf, Some(&record))
            .await
            .expect_code(403, "forbidden");
        browser
            .request("GET", &fault, headers, None)
            .await
            .expect_status(405);
        for invalid in [
            json!({"argv": []}),
            json!({"argv": [PROBE, "embedded\0NUL"]}),
            json!({"command": "/exec-probe record"}),
        ] {
            browser
                .request("POST", &fault, headers, Some(&invalid))
                .await
                .expect_code(400, "invalid");
        }
        let oversized = vec![b' '; 16 * 1024 + 1];
        browser
            .raw_request("POST", &fault, headers, &oversized, oversized.len())
            .await
            .expect_code(413, "too_large");
    })
    .await;
    let absent = if id == [0; 16] { [1; 16] } else { [0; 16] };
    browser
        .request(
            "POST",
            &exec_route(node, absent),
            headers,
            Some(&json!({"argv": RECORD})),
        )
        .await
        .expect_code(404, "not_found");
    assert_eq!(observed(cgroup), allocation);
    assert!(!marker.exists());

    let binary = run(
        browser,
        headers,
        &direct,
        &[PROBE, "binary", "$(not a command); * ' \" \\ \n", ""],
    )
    .await;
    assert!(
        binary.stdout == pattern(10019, 7),
        "binary stdout mismatch ({} bytes)",
        binary.stdout.len()
    );
    assert!(
        binary.stderr == pattern(6031, 201),
        "binary stderr mismatch ({} bytes)",
        binary.stderr.len()
    );
    assert_eq!(binary.terminal, Some(json!({"kind": "exited", "code": 7})));
    for (argv, terminal) in [
        (&[PROBE, "127"][..], json!({"kind": "exited", "code": 127})),
        (&["/missing-exec"][..], json!({"kind": "failed"})),
        (
            &[PROBE, "signal"][..],
            json!({"kind": "signaled", "number": Signal::TERM.as_raw(), "core_dumped": false}),
        ),
    ] {
        let response = run(browser, headers, &direct, argv).await;
        assert_eq!(response.terminal, Some(terminal), "{argv:?}");
        assert!(
            response.stdout.is_empty() && response.stderr.is_empty(),
            "{argv:?}"
        );
    }
    println!(
        "P07/P08 HTTP Exec: opaque argv and binary stdout/stderr including control-like bytes; distinct exit, start failure and signal terminals"
    );

    let mut requests = BTreeSet::new();
    let mut effects = 0;
    for forwarded in [false, true] {
        assert!(requests.insert(before_ack(browser, headers, relay, id, forwarded).await));
        wait_idle(browser, headers, &instance, node, id_text).await;
        if forwarded {
            effects += 1;
            assert_eq!(fs::read(&marker).unwrap(), vec![b'x'; effects]);
        } else {
            assert!(
                !marker.exists(),
                "a request cut before forwarding ran in the guest"
            );
        }
    }
    let data_cuts = [
        StreamCut::DataLength { after_first: false },
        StreamCut::DataPayload { after_first: false },
        StreamCut::BetweenData,
        StreamCut::DataLength { after_first: true },
        StreamCut::DataPayload { after_first: true },
    ];
    let cuts = [(StreamCut::AfterAck, false)]
        .into_iter()
        .chain(
            [false, true]
                .into_iter()
                .flat_map(|stderr_first| data_cuts.map(|cut| (cut, stderr_first))),
        )
        .chain(
            [
                StreamCut::BeforeTerminal,
                StreamCut::TerminalLength,
                StreamCut::TerminalPayload,
                StreamCut::TerminalWithoutFin,
            ]
            .map(|cut| (cut, false)),
        );
    for (cut, stderr_first) in cuts {
        assert!(requests.insert(after_ack(browser, headers, relay, id, cut, stderr_first).await));
        wait_idle(browser, headers, &instance, node, id_text).await;
        effects += 1;
        assert_eq!(
            fs::read(&marker).unwrap(),
            vec![b'x'; effects],
            "side effect count after {cut:?}, stderr_first={stderr_first}"
        );
    }
    assert_eq!(effects, 16, "one pre-ACK forward and fifteen post-ACK cuts");
    println!(
        "P06 truncation: both data length/payload positions and the inter-stream boundary in both stream orders; ACK and four terminal cuts; no fabricated end or replay"
    );
    let quiet = browser
        .clock
        .within(CALL, async {
            let response = open(browser, headers, &direct, &[PROBE, "quiet"]).await;
            let ready = marker.with_file_name("quiet-ready");
            while !ready.exists() {
                tick(browser.clock).await;
            }
            response
        })
        .await
        .expect("quiet Exec did not reach the guest");
    let _ = browser
        .clock
        .within(Duration::from_millis(5250), std::future::pending::<()>())
        .await;
    let status = browser
        .request("GET", &instance, headers, None)
        .await
        .json(200);
    assert_eq!(
        status["exec_busy"], true,
        "quiet Exec was given a control deadline as a runtime limit"
    );
    drop(quiet);
    wait_idle(browser, headers, &instance, node, id_text).await;
    println!(
        "P06 HTTP socket close: quiet guest outlived the control deadline; dropping the response cancelled only Exec"
    );
    let followup = run(browser, headers, &direct, RECORD).await;
    assert_eq!(
        followup.terminal,
        Some(json!({"kind": "exited", "code": 0}))
    );
    assert_eq!(fs::read(&marker).unwrap(), vec![b'x'; effects + 1]);
    assert_eq!(token_row(token), Some((id, "running".into(), 1)));
    let after = observed(cgroup);
    assert_eq!(
        (
            &after.metadata,
            &after.member,
            &after.workspace,
            &after.mounts,
            &after.leaves,
            &after.loops
        ),
        (
            &allocation.metadata,
            &allocation.member,
            &allocation.workspace,
            &allocation.mounts,
            &allocation.leaves,
            &allocation.loops
        )
    );
    // Guest writes can allocate blocks on this image, but must not replace it.
    assert!(
        after
            .backing
            .iter()
            .map(|(name, inode, _)| (name, inode))
            .eq(allocation
                .backing
                .iter()
                .map(|(name, inode, _)| (name, inode)))
    );
    terminate(browser, headers, node, id_text, cgroup).await;
    assert_eq!(token_row(token), Some((id, "terminated".into(), 1)));
    println!(
        "P03/P06 HTTP Exec: pre-ACK outcomes unknown without replay; post-ACK cuts left the response incomplete and the existing instance usable"
    );
}

fn exec_route(node: PublicKey, id: Id) -> String {
    path(node, &format!("instances/{}/exec", id_hex(id)))
}

async fn open(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    route: &str,
    argv: &[&str],
) -> ExecResponse {
    let body = serde_json::to_vec(&json!({"argv": argv})).unwrap();
    ExecResponse::read(
        browser
            .open_request("POST", route, headers, &body, body.len())
            .await,
    )
    .await
}

async fn run(browser: &Browser<'_>, headers: &HeaderMap, route: &str, argv: &[&str]) -> ExecOutput {
    let result = browser
        .clock
        .within(HTTP_CALL, async {
            open(browser, headers, route, argv).await.finish().await
        })
        .await
        .unwrap_or_else(|_| panic!("HTTP Exec deadline: {route} {argv:?}"));
    assert!(
        result.complete,
        "HTTP Exec ended incompletely: {route} {argv:?}"
    );
    result
}

async fn wait_idle(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    route: &str,
    node: PublicKey,
    id: &str,
) {
    browser
        .clock
        .within(CALL, async {
            loop {
                let status = browser.request("GET", route, headers, None).await.json(200);
                assert_eq!(status["node"], node.to_string());
                assert_eq!(status["id"], id);
                assert_eq!(status["phase"], "running");
                if status["exec_busy"] == false {
                    break;
                }
                tick(browser.clock).await;
            }
        })
        .await
        .expect("real guest's Exec lease did not settle after the transport cut");
}

async fn receive_exec(
    relay: &FaultRelay<'_>,
    id: Id,
    argv: &[&str],
) -> (
    iroh::endpoint::Connection,
    iroh::endpoint::SendStream,
    Request,
) {
    let connection = relay.endpoint.accept().await.unwrap().await.unwrap();
    assert_eq!(connection.remote_id(), relay.operator);
    assert_eq!(connection.alpn(), wire::ALPN);
    let (send, mut recv) = connection.accept_bi().await.unwrap();
    let request = wire::read_request(&mut recv).await.unwrap();
    assert_eq!(
        AsyncReadExt::read(&mut recv, &mut [0]).await.unwrap(),
        0,
        "expected request FIN"
    );
    assert_eq!(request.key.member, *relay.endpoint.id().as_bytes());
    assert_eq!(
        request.operation,
        Operation::Exec {
            id,
            argv: argv.iter().map(|arg| (*arg).into()).collect()
        }
    );
    (connection, send, request)
}

async fn forward_exec(relay: &FaultRelay<'_>, request: &Request) -> switchboard::machine::Exec {
    let budget = Duration::from_millis(request.remaining_ms.into());
    let Call::Exec(upstream) = relay
        .upstream
        .call(relay.member.clone(), request.operation.clone(), budget)
        .await
        .unwrap()
    else {
        panic!("real member did not acknowledge Exec");
    };
    upstream
}

fn ack(key: ExecKey) -> Response {
    Response {
        key: key.request,
        result: Outcome::Exec {
            id: key.id,
            epoch: key.epoch,
            sequence: key.sequence,
        },
    }
}

async fn before_ack(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    relay: &FaultRelay<'_>,
    id: Id,
    forwarded: bool,
) -> [u8; 16] {
    let route = exec_route(relay.endpoint.id(), id);
    let body = json!({"argv": RECORD});
    let relay_once = async {
        let (connection, mut send, request) = receive_exec(relay, id, RECORD).await;
        no_machine_session(browser.clock, relay.endpoint, async {
            if forwarded {
                let mut upstream = forward_exec(relay, &request).await;
                let key = ExecKey {
                    request: request.key,
                    ..upstream.key()
                };
                assert_eq!(
                    upstream.next().await.unwrap(),
                    Some(ExecEvent::Terminal(ExecEnd::Exited(0)))
                );
                let mut bytes = Vec::new();
                wire::write_response(&mut bytes, &ack(key)).await.unwrap();
                send.write_all(&bytes[..bytes.len() - 1]).await.unwrap();
            }
            send.finish().unwrap();
            let _ = connection.closed().await;
        })
        .await;
        request.key.request
    };
    let (response, request) = browser
        .clock
        .within(HTTP_CALL, async {
            tokio::join!(
                browser.request("POST", &route, headers, Some(&body)),
                relay_once
            )
        })
        .await
        .expect("fixture did not complete pre-ACK Exec cut");
    assert_eq!(response.headers[header::CACHE_CONTROL], "no-store");
    let unknown = response.expect_code(504, "outcome_unknown");
    assert_eq!(unknown["node"], relay.endpoint.id().to_string());
    assert!(
        unknown.get("resolution").is_none(),
        "Exec must not advertise an automatic or tokenized retry"
    );
    request
}

#[derive(Clone, Copy, Debug)]
enum StreamCut {
    AfterAck,
    DataLength { after_first: bool },
    DataPayload { after_first: bool },
    BetweenData,
    BeforeTerminal,
    TerminalLength,
    TerminalPayload,
    TerminalWithoutFin,
}

impl StreamCut {
    fn visible_frames(self) -> usize {
        match self {
            Self::AfterAck => 0,
            Self::DataLength { after_first } | Self::DataPayload { after_first } => {
                usize::from(after_first)
            }
            Self::BetweenData => 1,
            Self::BeforeTerminal
            | Self::TerminalLength
            | Self::TerminalPayload
            | Self::TerminalWithoutFin => 2,
        }
    }
}

async fn after_ack(
    browser: &Browser<'_>,
    headers: &HeaderMap,
    relay: &FaultRelay<'_>,
    id: Id,
    cut: StreamCut,
    stderr_first: bool,
) -> [u8; 16] {
    let route = exec_route(relay.endpoint.id(), id);
    let hold = matches!(cut, StreamCut::AfterAck);
    let argv = if hold {
        [
            "/bin/sh",
            "-c",
            "/exec-probe record || exit $?; exec /exec-probe hold",
        ]
    } else if stderr_first {
        [
            "/bin/sh",
            "-c",
            "/exec-probe record || exit $?; printf '%s' ee >&2; while [ ! -f /work/p06-next-stream ]; do /bin/busybox sleep 0.01; done; printf '%s' oo",
        ]
    } else {
        [
            "/bin/sh",
            "-c",
            "/exec-probe record || exit $?; printf '%s' oo; while [ ! -f /work/p06-next-stream ]; do /bin/busybox sleep 0.01; done; printf '%s' ee >&2",
        ]
    };
    let release = Path::new("/state/mounts")
        .join(id_hex(id))
        .join("data/p06-next-stream");
    let visible = cut.visible_frames();
    let (seen, proceed) = oneshot::channel();
    let caller = async {
        let mut response = open(browser, headers, &route, &argv).await;
        if hold {
            let route = path(relay.member.id, &format!("instances/{}", id_hex(id)));
            let witness = browser
                .request("GET", &route, headers, None)
                .await
                .json(200);
            assert_eq!(witness["phase"], "running");
            assert_eq!(
                witness["exec_busy"], true,
                "post-ACK cut must interrupt a live guest Exec"
            );
        }
        // Observe the complete frames before cutting, so a buffered HTTP
        // write cannot make the expected prefix depend on scheduling.
        response.read_at_least(visible * (4 + 1 + 2)).await;
        seen.send(()).unwrap();
        response.finish().await
    };
    let relay_once = async {
        let (connection, mut send, request) = receive_exec(relay, id, &argv).await;
        let mut expected = (Vec::new(), Vec::new());
        no_machine_session(browser.clock, relay.endpoint, async {
            let mut upstream = forward_exec(relay, &request).await;
            let key = ExecKey {
                request: request.key,
                ..upstream.key()
            };
            let first = upstream.next().await.unwrap().unwrap();
            if hold {
                assert_eq!(first, ExecEvent::Stdout(b"in-flight\n".to_vec()));
            }
            wire::write_response(&mut send, &ack(key)).await.unwrap();
            // Release the second writer only after observing the first real
            // upstream frame, so order across different pipes is deliberate.
            let frames = if hold {
                None
            } else {
                let stdout = ExecEvent::Stdout(b"oo".to_vec());
                let stderr = ExecEvent::Stderr(b"ee".to_vec());
                let (expected_first, expected_second) = if stderr_first {
                    (stderr, stdout)
                } else {
                    (stdout, stderr)
                };
                assert_eq!(first, expected_first);
                fs::write(&release, []).unwrap();
                let second = upstream.next().await.unwrap().unwrap();
                let terminal = upstream.next().await.unwrap().unwrap();
                assert_eq!(second, expected_second);
                assert_eq!(terminal, ExecEvent::Terminal(ExecEnd::Exited(0)));
                let frames = [first, second, terminal].map(|event| ExecFrame { key, event });
                for frame in &frames[..visible] {
                    match &frame.event {
                        ExecEvent::Stdout(bytes) => expected.0.extend_from_slice(bytes),
                        ExecEvent::Stderr(bytes) => expected.1.extend_from_slice(bytes),
                        _ => unreachable!(),
                    }
                    wire::write_exec(&mut send, frame).await.unwrap();
                }
                Some(frames)
            };
            proceed.await.unwrap();
            match cut {
                StreamCut::AfterAck | StreamCut::BetweenData | StreamCut::BeforeTerminal => {}
                StreamCut::DataLength { .. }
                | StreamCut::DataPayload { .. }
                | StreamCut::TerminalLength
                | StreamCut::TerminalPayload
                | StreamCut::TerminalWithoutFin => {
                    let mut encoded = Vec::new();
                    wire::write_exec(&mut encoded, &frames.unwrap()[visible])
                        .await
                        .unwrap();
                    let len = match cut {
                        StreamCut::DataLength { .. } | StreamCut::TerminalLength => 2,
                        StreamCut::DataPayload { .. } | StreamCut::TerminalPayload => {
                            encoded.len() - 1
                        }
                        StreamCut::TerminalWithoutFin => encoded.len(),
                        _ => unreachable!(),
                    };
                    send.write_all(&encoded[..len]).await.unwrap();
                }
            }
            // A complete terminal frame is not conclusive without Iroh FIN.
            if !matches!(cut, StreamCut::TerminalWithoutFin) {
                send.finish().unwrap();
            }
            let _ = connection.closed().await;
            drop(upstream); // cancels the live guest in the ACK-only case
        })
        .await;
        (request.key.request, expected)
    };
    let (output, (request, (stdout, stderr))) = browser
        .clock
        .within(HTTP_CALL, async { tokio::join!(caller, relay_once) })
        .await
        .unwrap_or_else(|_| {
            panic!("fixture did not complete Exec stream cut {cut:?}, stderr_first={stderr_first}")
        });
    assert!(!output.complete, "{cut:?} ended the HTTP response cleanly");
    assert_eq!(output.terminal, None, "{cut:?} fabricated a terminal");
    assert_eq!(output.unframed, 0, "{cut:?} leaked a partial frame to HTTP");
    assert_eq!((output.stdout, output.stderr), (stdout, stderr), "{cut:?}");
    if !hold {
        fs::remove_file(release).unwrap();
    }
    request
}

// The two length layers are decoded independently: a chunk may split a frame
// header or payload, and an output payload may contain any byte sequence.
pub(super) struct ExecResponse {
    input: BufReader<TcpStream>,
    body: Vec<u8>,
}

pub(super) struct ExecOutput {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    pub(super) terminal: Option<Value>,
    pub(super) complete: bool,
    unframed: usize,
}

impl ExecResponse {
    pub(super) async fn read(stream: TcpStream) -> Self {
        let mut input = BufReader::new(stream);
        let status = crlf_line(&mut input).await.expect("HTTP Exec status line");
        let mut words = std::str::from_utf8(&status)
            .unwrap()
            .split_ascii_whitespace();
        assert_eq!(words.next(), Some("HTTP/1.1"));
        assert_eq!(
            words.next(),
            Some("200"),
            "{}",
            String::from_utf8_lossy(&status)
        );
        let mut headers = HeaderMap::new();
        loop {
            let line = crlf_line(&mut input).await.expect("HTTP Exec header line");
            if line.is_empty() {
                break;
            }
            let (name, value) = std::str::from_utf8(&line).unwrap().split_once(':').unwrap();
            headers.append(
                name.parse::<header::HeaderName>().unwrap(),
                value.trim().parse().unwrap(),
            );
        }
        assert_eq!(
            headers[header::CONTENT_TYPE],
            "application/vnd.swactor.machine-exec.v1"
        );
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(headers[header::TRANSFER_ENCODING], "chunked");
        assert!(!headers.contains_key(header::CONTENT_LENGTH));
        Self {
            input,
            body: Vec::new(),
        }
    }

    async fn read_at_least(&mut self, len: usize) {
        while self.body.len() < len {
            assert!(
                self.chunk()
                    .await
                    .expect("HTTP Exec ended before its expected data")
            );
        }
    }

    pub(super) async fn finish(mut self) -> ExecOutput {
        let complete = loop {
            match self.chunk().await {
                Ok(true) => {}
                Ok(false) => break true,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::UnexpectedEof
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::ConnectionAborted
                    ) =>
                {
                    break false;
                }
                Err(error) => panic!("HTTP Exec read: {error}"),
            }
        };
        let mut output = ExecOutput {
            stdout: Vec::new(),
            stderr: Vec::new(),
            terminal: None,
            complete,
            unframed: 0,
        };
        let mut bytes = self.body.as_slice();
        while let Some((length, rest)) = bytes.split_first_chunk::<4>() {
            let len = u32::from_be_bytes(*length) as usize;
            assert!(
                (1..=4097).contains(&len),
                "invalid HTTP Exec frame length {len}"
            );
            let Some((frame, remaining)) = rest.split_at_checked(len) else {
                break;
            };
            assert!(
                output.terminal.is_none(),
                "HTTP Exec frame followed its terminal"
            );
            let (kind, payload) = frame.split_first().unwrap();
            match kind {
                1 => output.stdout.extend_from_slice(payload),
                2 => output.stderr.extend_from_slice(payload),
                3 => {
                    output.terminal =
                        Some(serde_json::from_slice(payload).expect("HTTP Exec terminal JSON"))
                }
                _ => panic!("invalid HTTP Exec frame kind {kind}"),
            }
            bytes = remaining;
        }
        output.unframed = bytes.len();
        if complete {
            assert_eq!(output.unframed, 0, "clean HTTP EOF inside an Exec frame");
            assert!(
                output.terminal.is_some(),
                "clean HTTP EOF without an Exec terminal"
            );
        }
        output
    }

    async fn chunk(&mut self) -> io::Result<bool> {
        let line = crlf_line(&mut self.input).await?;
        let size = line.split(|byte| *byte == b';').next().unwrap();
        assert!(
            !size.is_empty() && size.iter().all(u8::is_ascii_hexdigit),
            "invalid HTTP chunk size {line:?}"
        );
        let size = usize::from_str_radix(std::str::from_utf8(size).unwrap(), 16).unwrap();
        if size == 0 {
            loop {
                let trailer = crlf_line(&mut self.input).await?;
                if trailer.is_empty() {
                    break;
                }
                assert!(trailer.contains(&b':'), "invalid HTTP trailer {trailer:?}");
            }
            assert_eq!(
                self.input.read(&mut [0]).await?,
                0,
                "bytes after terminal HTTP chunk"
            );
            return Ok(false);
        }
        let start = self.body.len();
        assert!(
            size <= MAX_TEST_BODY - start,
            "HTTP Exec exceeded fixture body bound"
        );
        self.body.resize(start + size, 0);
        let result = async {
            self.input.read_exact(&mut self.body[start..]).await?;
            let mut suffix = [0; 2];
            self.input.read_exact(&mut suffix).await?;
            assert_eq!(&suffix, b"\r\n", "HTTP chunk without CRLF");
            Ok(true)
        }
        .await;
        if result.is_err() {
            self.body.truncate(start);
        }
        result
    }
}

async fn crlf_line(input: &mut BufReader<TcpStream>) -> io::Result<Vec<u8>> {
    let mut line = Vec::new();
    let read = input.take(4096).read_until(b'\n', &mut line).await?;
    if !line.ends_with(b"\n") && read < 4096 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    assert!(line.ends_with(b"\r\n"), "invalid or overlong HTTP line");
    line.truncate(line.len() - 2);
    Ok(line)
}
