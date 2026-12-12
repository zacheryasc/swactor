use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixListener;

use super::*;

const WORKSPACE_V2: &str = "/state/workspace-v2.sock";

pub(super) async fn contract(clock: &FixtureClock, client: &Client, cgroup: &Path) {
    let baseline = observed(cgroup);
    let original = fs::read(MEMBER_CONFIG).unwrap();
    let mut config: Value = serde_json::from_slice(&original).unwrap();
    config["static_init"] = json!("/usr/bin/swactor-machine-init-v2");
    fs::write(MEMBER_CONFIG, serde_json::to_vec(&config).unwrap()).unwrap();
    let member = restart(clock).await;
    ready(client, &member, clock).await;
    let Outcome::Created {
        id,
        phase: Phase::Pending,
        replay: false,
    } = control(client, &member, create("init-version-boundary")).await
    else {
        panic!("expected Create to reserve its allocation before the runtime Hello");
    };
    let elapsed = clock
        .fuse(CALL, async {
            loop {
                let Outcome::Instance(row) =
                    control(client, &member, Operation::Instance { id }).await
                else {
                    panic!("missing status");
                };
                assert_ne!(
                    row.phase,
                    Phase::Running,
                    "an incompatible init reached Running"
                );
                if row.phase == Phase::Terminated {
                    break row;
                }
                tick(clock).await;
            }
        })
        .await
        .expect("mismatched init did not settle");
    assert!(
        elapsed
            .startup_error
            .as_deref()
            .is_some_and(|error| error.contains("unsupported machine protocol version")),
        "{elapsed:?}"
    );
    let ledger = Connection::open_with_flags(STORE, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let outcomes: String = ledger.query_one(
        "SELECT group_concat(outcome, ',') FROM (SELECT r.outcome FROM operation_results r JOIN native_operations n USING (instance_id, sequence) WHERE r.instance_id=?1 ORDER BY n.sequence)",
        [id.as_slice()], |row| row.get(0),
    ).unwrap();
    assert_eq!(outcomes, "failed,removed");
    let settled = observed(cgroup);
    assert_eq!(settled.member.1, 0);
    assert_eq!(settled.backing, baseline.backing);
    assert_eq!(settled.mounts, baseline.mounts);
    assert_eq!(settled.leaves, baseline.leaves);
    assert_eq!(settled.loops, baseline.loops);
    println!(
        "P08 native init: installed v2 Ready never ran a guest; durable setup failed and cleanup removed the native effects"
    );

    let listener = UnixListener::bind(WORKSPACE_V2).unwrap();
    std::os::unix::fs::chown(WORKSPACE_V2, Some(0), Some(1000)).unwrap();
    fs::set_permissions(WORKSPACE_V2, fs::Permissions::from_mode(0o660)).unwrap();
    let mut config: Value = serde_json::from_slice(&original).unwrap();
    config["workspace_socket"] = json!(WORKSPACE_V2);
    fs::write(MEMBER_CONFIG, serde_json::to_vec(&config).unwrap()).unwrap();
    let attempts = AtomicUsize::new(0);
    let witness = async {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut frame = [0; 128];
            stream.read_exact(&mut frame[..5]).await.unwrap();
            let len = usize::from(u16::from_le_bytes([frame[0], frame[1]])) + 2;
            assert!((5..=frame.len()).contains(&len));
            assert_eq!(
                frame[2..5],
                [1, 0, 0x40],
                "non-fence work reached incompatible workspace owner"
            );
            stream.read_exact(&mut frame[5..len]).await.unwrap();
            assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
            stream.write_all(&[3, 0, 2, 0, 0x48]).await.unwrap(); // unsupported Fence reply version
            stream.shutdown().await.unwrap();
            attempts.fetch_add(1, Ordering::Relaxed);
        }
    };
    let scenario = async {
        let member = restart(clock).await;
        loop {
            let Outcome::Resources(view) = control(client, &member, summary()).await else {
                panic!("missing resources");
            };
            if let Page::Summary(row) = view.page {
                match row.recovery {
                    wire::Recovery::AwaitingFence => {}
                    wire::Recovery::Failed(detail) => {
                        assert!(
                            detail.contains("unsupported machine protocol version"),
                            "{detail}"
                        );
                        break;
                    }
                    wire::Recovery::Fenced => {
                        panic!("incompatible workspace reply fenced admission")
                    }
                }
            }
            tick(clock).await;
        }
        reject(
            client,
            &member,
            create("workspace-version-boundary"),
            Code::Unready,
        )
        .await;
        assert_eq!(
            attempts.load(Ordering::Relaxed),
            1,
            "incompatible fence was retried"
        );
    };
    clock
        .fuse(CALL, async {
            tokio::select! {
                biased;
                () = witness => unreachable!(),
                () = scenario => {},
            }
        })
        .await
        .expect("workspace fence did not reject its incompatible peer");
    let blocked = observed(cgroup);
    assert_eq!(blocked.member, settled.member);
    assert_eq!(blocked.workspace, settled.workspace);
    assert!(
        blocked.backing.is_empty()
            && blocked.mounts.is_empty()
            && blocked.leaves.is_empty()
            && blocked.loops.is_empty()
    );
    drop(listener);
    fs::remove_file(WORKSPACE_V2).unwrap();
    fs::write(MEMBER_CONFIG, original).unwrap();
    let member = restart(clock).await;
    ready(client, &member, clock).await;
    println!(
        "P08 workspace transport: unsupported root peer reply rejected before admission; stock workspace restored readiness"
    );
}

async fn restart(clock: &FixtureClock) -> EndpointAddr {
    systemctl(&["restart", MEMBER]);
    let pid = systemctl(&["show", "-p", "MainPID", "--value", MEMBER])
        .trim()
        .parse()
        .unwrap();
    member_address(clock, pid).await
}
