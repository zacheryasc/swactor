//! Faults on private authenticated streams, with filesystem and CLI observations.
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use iroh::endpoint::{Connection, RecvStream, SendStream};
use iroh::{Endpoint, EndpointAddr, PublicKey, RelayMode, RelayUrl, SecretKey};

use crate::case::{Expected, Failure, FailureClass};
use crate::fleet::{Fleet, Result, check, fail, io_fail, pattern, wire_frame};

const ROLE: &str = "copy-quic";
const ALPN: &[u8] = b"swactor/shell/2";
const BLOCK: usize = 128 * 1024;
const OLD: &[u8] = b"existing destination must survive";
const FRESH: &[u8] = b"fresh copy after abort";
const PUBLISHED: &[u8] = b"published even though its acknowledgement was lost";
const READY: u8 = 3;
const ERROR: u8 = 8;
const PUT: u8 = 27;
const GET: u8 = 28;
const DATA: u8 = 29;
const DONE: u8 = 30;

pub(super) fn member_ingress(fleet: &mut Fleet<'_>) -> Result<()> {
    // The production operator has not started yet: only one endpoint uses
    // its fixture identity at a time on the private relay.
    let root = fleet.nodes[&1].home.join("copy-ingress");
    let relay = relay(fleet)?;
    let key = fleet.secret(0)?;
    let member = peer(fleet, 1)?;
    let wrong = peer(fleet, 2)?;
    let deadline = fleet.limit();
    let task = fleet.fixture_task(async move {
        bounded(deadline, "member-ingress", async {
            let endpoint = endpoint(key, relay.clone()).await?;
            let connection = endpoint
                .connect(EndpointAddr::new(member).with_relay_url(relay), ALPN)
                .await
                .map_err(|e| io_fail("copy-member-dial", e))?;
            let result = exercise_member(&connection, &root, member, wrong).await;
            endpoint.close().await;
            result
        })
        .await
    });
    fleet.fixture_join(task, "member-ingress")?;
    fleet.evidence.record(
        "copy-member-ingress",
        serde_json::json!({"abort_cases":4,"wrong_target":true,"held_copies":8,"same_wire_shell_survived":true,"fresh_copy":true}),
    )
}

pub(super) fn operator_relay(fleet: &mut Fleet<'_>) -> Result<()> {
    let local = fleet.nodes[&0].home.join("copy-relay");
    let mid = Destination::new(&local, "mid-download")?;
    let exact = Destination::new(&local, "no-download-marker")?;
    let fresh = Destination::new(&local, "fresh-download")?;
    let publication = Destination::new(&local, "remote-publication")?;
    let source = local.join("source.bin");
    fs::write(&source, PUBLISHED).map_err(|e| io_fail("copy-lost-ack-source", e))?;

    let relay_url = relay(fleet)?;
    let operator = peer(fleet, 0)?;
    let deadline = fleet.limit();
    let publication_path = publication.file.clone();
    let destinations = [mid.file.clone(), exact.file.clone()];
    let (announce, announced) = std::sync::mpsc::sync_channel(1);
    let task = fleet.fixture_task(async move {
        bounded(deadline, "copy-member-fixture", async {
            let endpoint = endpoint(SecretKey::generate(), relay_url).await?;
            let _ = announce.send(endpoint.id().to_string());
            let result = serve_faults(&endpoint, operator, destinations, publication_path).await;
            if let Err(error) = &result {
                eprintln!("copy fixture before endpoint shutdown: {error}");
            }
            endpoint.close().await;
            result
        })
        .await
    });
    let member = loop {
        match announced.try_recv() {
            Ok(member) => break member,
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                fleet.wait(deadline, "copy-member-id", ROLE)?;
            }
            Err(error) => return Err(io_fail(ROLE, error)),
        }
    };

    for (source, destination) in [("mid", &mid), ("exact", &exact)] {
        let mut command = fleet.command(0);
        command
            .arg("cp")
            .arg(format!("{member}:{source}"))
            .arg(&destination.file);
        let client = fleet.spawn(command, source)?;
        fleet.eof(client);
        fleet.expect(client, 1, &Expected::Empty, &Expected::Any)?;
        fleet.discard(client);
        destination.verify(OLD)?;
    }

    let mut command = fleet.command(0);
    command
        .arg("cp")
        .arg(&source)
        .arg(format!("{member}:published.bin"));
    let client = fleet.spawn(command, "copy-lost-ack")?;
    fleet.eof(client);
    fleet.expect(
        client,
        1,
        &Expected::Empty,
        &Expected::Contains("remote result unknown".into()),
    )?;
    fleet.discard(client);
    // The observer reads the peer's published file, independently of the
    // failing CLI. The next request is a different transfer, not a retry.
    publication.verify(PUBLISHED)?;
    fleet.evidence.record(
        "copy-ack-lost-after-publication",
        serde_json::json!({"peer":member,"observed_bytes":PUBLISHED.len(),"cli_exit":1,"outcome":"remote result unknown"}),
    )?;

    let mut command = fleet.command(0);
    command
        .arg("cp")
        .arg(format!("{member}:fresh"))
        .arg(&fresh.file);
    let client = fleet.spawn(command, "copy-fresh-download")?;
    fleet.eof(client);
    fleet.expect(client, 0, &Expected::Empty, &Expected::Empty)?;
    fleet.discard(client);
    fresh.verify(FRESH)?;
    fleet.fixture_join(task, "copy-member-fixture")?;
    fleet.evidence.record(
        "copy-operator-relay",
        serde_json::json!({"interrupted_downloads":2,"upload_requests":1,"fresh_download_same_wire":true}),
    )
}

async fn bounded<T>(end: Instant, role: &str, work: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout_at(end.into(), work)
        .await
        .map_err(|_| {
            Failure::new(
                FailureClass::Deadline,
                "copy-quic-progress",
                role,
                "fixture deadline",
            )
        })?
}

fn peer(fleet: &Fleet<'_>, node: u32) -> Result<PublicKey> {
    fleet.nodes[&node]
        .public
        .parse()
        .map_err(|e| io_fail(ROLE, e))
}

fn relay(fleet: &Fleet<'_>) -> Result<RelayUrl> {
    fleet.relay_url.parse().map_err(|e| io_fail(ROLE, e))
}

async fn endpoint(key: SecretKey, relay: RelayUrl) -> Result<Endpoint> {
    let endpoint = Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(key)
        .relay_mode(RelayMode::Custom(relay.into()))
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await
        .map_err(|e| io_fail(ROLE, e))?;
    endpoint.online().await;
    Ok(endpoint)
}

struct Destination {
    file: PathBuf,
    role: &'static str,
}

impl Destination {
    fn new(root: &Path, role: &'static str) -> Result<Self> {
        let dir = root.join(role);
        fs::create_dir_all(&dir).map_err(|e| io_fail(role, e))?;
        let file = dir.join("destination.bin");
        fs::write(&file, OLD).map_err(|e| io_fail(role, e))?;
        Ok(Self { file, role })
    }

    fn verify(&self, expected: &[u8]) -> Result<()> {
        check(
            fs::read(&self.file).map_err(|e| io_fail(self.role, e))? == expected,
            "copy-publication",
            self.role,
            "unexpected destination bytes",
        )?;
        let mut entries =
            fs::read_dir(self.file.parent().unwrap()).map_err(|e| io_fail(self.role, e))?;
        check(
            entries.next().is_some() && entries.next().is_none(),
            "copy-cleanup",
            self.role,
            "staging file remained beside destination",
        )
    }
}

async fn observe_staged_payload(file: &Path) -> Result<()> {
    loop {
        let entries = fs::read_dir(file.parent().unwrap()).map_err(|e| io_fail(ROLE, e))?;
        for entry in entries {
            let entry = entry.map_err(|e| io_fail(ROLE, e))?;
            if entry.file_name() != file.file_name().unwrap() {
                match entry.metadata() {
                    Ok(metadata) if metadata.len() >= BLOCK as u64 => return Ok(()),
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(io_fail(ROLE, e)),
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[derive(Clone, Copy)]
enum Cut {
    MidPayload,
    NoMarker,
    ResetAtMarker,
    TrailingByte,
}

async fn exercise_member(
    connection: &Connection,
    root: &Path,
    member: PublicKey,
    wrong: PublicKey,
) -> Result<()> {
    let target = member.to_string();
    let (mut shell_send, mut shell_recv) = open(connection).await?;
    write(&mut shell_send, &wire_frame(0, target.as_bytes())).await?;
    expect(&mut shell_recv, READY, &[]).await?;
    write(
        &mut shell_send,
        &wire_frame(4, b"copy_sibling=alive; printf 'ready\\n'\n"),
    )
    .await?;
    shell_output(&mut shell_recv, b"ready\n").await?;

    let payload = pattern(3 * BLOCK + 3, 11, false);
    for (role, cut) in [
        ("mid-upload", Cut::MidPayload),
        ("no-upload-marker", Cut::NoMarker),
        ("reset-at-upload-marker", Cut::ResetAtMarker),
        ("trailing-upload-data", Cut::TrailingByte),
    ] {
        let destination = Destination::new(root, role)?;
        let (mut send, mut recv) =
            begin_upload(connection, &target, &destination, payload.len()).await?;
        expect(&mut recv, READY, &[]).await?;
        let bytes = if matches!(cut, Cut::MidPayload) {
            &payload[..2 * BLOCK]
        } else {
            &payload
        };
        write(&mut send, bytes).await?;
        observe_staged_payload(&destination.file).await?;
        match cut {
            Cut::MidPayload => reset(&mut send)?,
            Cut::NoMarker => finish(&mut send)?,
            Cut::ResetAtMarker => {
                // QUIC may discard the queued marker on reset; neither that
                // nor a delivered marker without FIN authorizes publication.
                write(&mut send, &wire_frame(DONE, &[])).await?;
                reset(&mut send)?;
            }
            Cut::TrailingByte => {
                write(&mut send, &wire_frame(DONE, &[])).await?;
                write(&mut send, b"x").await?;
                finish(&mut send)?;
            }
        }
        expect_abort(&mut recv, role).await?;
        destination.verify(OLD)?;
    }

    let destination = Destination::new(root, "wrong-copy-target")?;
    let (mut send, mut recv) =
        begin_upload(connection, &wrong.to_string(), &destination, 0).await?;
    finish(&mut send)?;
    expect_rejected(&mut recv, "another node", destination.role).await?;
    destination.verify(OLD)?;

    let held = Destination::new(root, "held-upload")?;
    let mut uploads = Vec::with_capacity(8);
    for _ in 0..8 {
        let (send, mut recv) = begin_upload(connection, &target, &held, FRESH.len()).await?;
        expect(&mut recv, READY, &[]).await?;
        uploads.push((send, recv));
    }
    let overflow = Destination::new(root, "copy-admission-overflow")?;
    let (_send, mut recv) = begin_upload(connection, &target, &overflow, FRESH.len()).await?;
    expect_rejected(&mut recv, "", overflow.role).await?;
    overflow.verify(OLD)?;
    for (send, _) in &mut uploads {
        reset(send)?;
    }
    for (_, recv) in &mut uploads {
        expect_abort(recv, held.role).await?;
    }
    held.verify(OLD)?;

    write(
        &mut shell_send,
        &wire_frame(4, b"printf '%s\\n' \"${copy_sibling:?}\"; exit 0\n"),
    )
    .await?;
    shell_output(&mut shell_recv, b"alive\n").await?;
    expect(&mut shell_recv, 7, &0i32.to_be_bytes()).await?;

    let destination = Destination::new(root, "fresh-upload")?;
    let (mut send, mut recv) = begin_upload(connection, &target, &destination, FRESH.len()).await?;
    expect(&mut recv, READY, &[]).await?;
    write(&mut send, FRESH).await?;
    write(&mut send, &wire_frame(DONE, &[])).await?;
    finish(&mut send)?;
    expect(&mut recv, DONE, &[]).await?;
    destination.verify(FRESH)
}

async fn shell_output(recv: &mut RecvStream, expected: &[u8]) -> Result<()> {
    let mut remaining = expected;
    while !remaining.is_empty() {
        let (tag, body) = frame(recv).await?;
        check(
            tag == 5 && remaining.starts_with(&body),
            "copy-live-sibling",
            ROLE,
            format!("unexpected shell frame {tag}: {body:?}"),
        )?;
        remaining = &remaining[body.len()..];
    }
    Ok(())
}

async fn serve_faults(
    endpoint: &Endpoint,
    operator: PublicKey,
    destinations: [PathBuf; 2],
    publication: PathBuf,
) -> Result<()> {
    let incoming = endpoint
        .accept()
        .await
        .ok_or_else(|| fail("copy-fixture-accept", ROLE, "endpoint closed"))?;
    let connection = incoming.await.map_err(|e| io_fail(ROLE, e))?;
    check(
        connection.remote_id() == operator && connection.alpn() == ALPN,
        "copy-fixture-authentication",
        ROLE,
        "unexpected authenticated caller or ALPN",
    )?;
    let target = endpoint.id().to_string();
    let payload = pattern(3 * BLOCK + 3, 29, true);
    for (mid, destination) in [true, false].into_iter().zip(destinations) {
        let (mut send, mut recv) = accept_copy(
            endpoint,
            &connection,
            GET,
            &copy_fields(&[&target, if mid { "mid" } else { "exact" }], None),
        )
        .await?;
        write(
            &mut send,
            &wire_frame(DATA, &copy_fields(&["download.bin"], Some(payload.len()))),
        )
        .await?;
        expect_fin(&mut recv).await?;
        let bytes = if mid { &payload[..2 * BLOCK] } else { &payload };
        write(&mut send, bytes).await?;
        observe_staged_payload(&destination).await?;
        if mid {
            reset(&mut send)?;
        } else {
            // A clean FIN is not a substitute for CopyDone, even with all bytes.
            finish(&mut send)?;
        }
    }

    let (mut send, mut recv) = accept_copy(
        endpoint,
        &connection,
        PUT,
        &copy_fields(
            &[&target, "published.bin", "source.bin"],
            Some(PUBLISHED.len()),
        ),
    )
    .await?;
    write(&mut send, &wire_frame(READY, &[])).await?;
    let mut bytes = [0; PUBLISHED.len()];
    recv.read_exact(&mut bytes)
        .await
        .map_err(|e| io_fail("copy-lost-ack-payload", e))?;
    check(
        bytes == PUBLISHED,
        "copy-lost-ack-payload",
        ROLE,
        "wrong upload bytes",
    )?;
    expect(&mut recv, DONE, &[]).await?;
    expect_fin(&mut recv).await?;
    let temporary = publication.with_file_name("fixture-stage");
    fs::write(&temporary, bytes).map_err(|e| io_fail("copy-fixture-stage", e))?;
    fs::rename(temporary, publication).map_err(|e| io_fail("copy-fixture-publication", e))?;
    // Withhold the ACK after commit and reset only this stream. A second PUT
    // (including replay) cannot pass the next request's exact wire assertion.
    reset(&mut send)?;

    let (mut send, mut recv) = accept_copy(
        endpoint,
        &connection,
        GET,
        &copy_fields(&[&target, "fresh"], None),
    )
    .await?;
    write(
        &mut send,
        &wire_frame(DATA, &copy_fields(&["fresh.bin"], Some(FRESH.len()))),
    )
    .await?;
    expect_fin(&mut recv).await?;
    write(&mut send, FRESH).await?;
    write(&mut send, &wire_frame(DONE, &[])).await?;
    finish(&mut send)?;
    // Closing the endpoint too early could lose the final bytes in flight.
    let _ = send
        .stopped()
        .await
        .map_err(|e| io_fail("copy-fresh-download-delivery", e))?;
    Ok(())
}

async fn accept_copy(
    endpoint: &Endpoint,
    connection: &Connection,
    tag: u8,
    body: &[u8],
) -> Result<(SendStream, RecvStream)> {
    loop {
        let (mut send, mut recv) = tokio::select! {
            stream = connection.accept_bi() => stream.map_err(|e| fail("copy-pooled-connection", ROLE, e.to_string()))?,
            _ = endpoint.accept() => return Err(fail("copy-no-reconnect", ROLE, "operator dialed a second connection")),
        };
        let (got, payload) = frame(&mut recv).await?;
        // Wire Vitals opens independent echo streams on this same connection.
        // Only copy requests advance the scripted transfer sequence.
        if got == 16 && payload.len() == 8 {
            write(&mut send, &wire_frame(17, &payload)).await?;
            finish(&mut send)?;
            continue;
        }
        check_frame(got, &payload, tag, body)?;
        return Ok((send, recv));
    }
}

fn copy_fields(fields: &[&str], bytes: Option<usize>) -> Vec<u8> {
    let mut body = Vec::new();
    for field in fields {
        body.extend_from_slice(&(field.len() as u16).to_be_bytes());
        body.extend_from_slice(field.as_bytes());
    }
    if let Some(bytes) = bytes {
        body.extend_from_slice(&(bytes as u64).to_be_bytes());
    }
    body
}

async fn begin_upload(
    connection: &Connection,
    target: &str,
    destination: &Destination,
    bytes: usize,
) -> Result<(SendStream, RecvStream)> {
    let path = destination
        .file
        .to_str()
        .ok_or_else(|| io_fail(destination.role, "non-UTF-8 fixture path"))?;
    let body = copy_fields(&[target, path, "source.bin"], Some(bytes));
    let (mut send, recv) = open(connection).await?;
    write(&mut send, &wire_frame(PUT, &body)).await?;
    Ok((send, recv))
}

async fn open(connection: &Connection) -> Result<(SendStream, RecvStream)> {
    connection.open_bi().await.map_err(|e| io_fail(ROLE, e))
}

async fn write(send: &mut SendStream, bytes: &[u8]) -> Result<()> {
    send.write_all(bytes).await.map_err(|e| io_fail(ROLE, e))
}

fn finish(send: &mut SendStream) -> Result<()> {
    send.finish().map_err(|e| io_fail(ROLE, e))
}

fn reset(send: &mut SendStream) -> Result<()> {
    send.reset(1u32.into()).map_err(|e| io_fail(ROLE, e))
}

async fn expect_fin(recv: &mut RecvStream) -> Result<()> {
    let end = recv
        .read(&mut [0])
        .await
        .map_err(|e| fail("copy-clean-fin", ROLE, e.to_string()))?;
    check(
        end.is_none(),
        "copy-clean-fin",
        ROLE,
        "unexpected bytes after completion",
    )
}

async fn frame(recv: &mut RecvStream) -> Result<(u8, Vec<u8>)> {
    let mut header = [0; 5];
    recv.read_exact(&mut header)
        .await
        .map_err(|e| fail("copy-frame", ROLE, e.to_string()))?;
    frame_body(recv, header).await
}

async fn frame_body(recv: &mut RecvStream, [tag, a, b, c, d]: [u8; 5]) -> Result<(u8, Vec<u8>)> {
    let size = u32::from_be_bytes([a, b, c, d]) as usize;
    check(
        size <= 16 * 1024,
        "copy-frame-length",
        ROLE,
        format!("tag {tag}, {size} bytes"),
    )?;
    let mut body = vec![0; size];
    recv.read_exact(&mut body)
        .await
        .map_err(|e| fail("copy-frame", ROLE, e.to_string()))?;
    Ok((tag, body))
}

async fn expect(recv: &mut RecvStream, tag: u8, body: &[u8]) -> Result<()> {
    let (got, payload) = frame(recv).await?;
    check_frame(got, &payload, tag, body)
}

fn check_frame(got: u8, payload: &[u8], tag: u8, body: &[u8]) -> Result<()> {
    check(
        got == tag && payload == body,
        "copy-frame",
        ROLE,
        format!("expected tag {tag}, got {got}: {payload:?}"),
    )
}

async fn expect_abort(recv: &mut RecvStream, role: &str) -> Result<()> {
    let mut header = [0; 5];
    if let Ok(Some(read)) = recv.read(&mut header).await {
        recv.read_exact(&mut header[read..])
            .await
            .map_err(|e| fail("copy-abort", role, e.to_string()))?;
        let (tag, body) = frame_body(recv, header).await?;
        check(
            tag == ERROR && !body.is_empty(),
            "copy-abort",
            role,
            format!("unexpected response tag {tag}"),
        )?;
    }
    Ok(())
}

async fn expect_rejected(recv: &mut RecvStream, detail: &str, role: &str) -> Result<()> {
    let (tag, body) = frame(recv).await?;
    let text =
        std::str::from_utf8(&body).map_err(|e| fail("copy-rejected", role, e.to_string()))?;
    check(
        tag == ERROR && !text.is_empty() && text.contains(detail),
        "copy-rejected",
        role,
        format!("response tag {tag}: {text}"),
    )
}
