use swactor_engine::EngineHandle;
use switchboard_files::{file_engine, receive_body, run_file_task, send_body, validate_name};
use tokio::io::{AsyncWriteExt, duplex};

#[test]
fn a_transfer_requires_exact_bytes_a_marker_and_a_clean_finish() {
    let engine = file_engine().unwrap();
    let clock = engine.handle();
    run_file_task(&engine.task_spawner(), async move {
        check_completion(clock).await;
        Ok(())
    })
    .unwrap();
}

async fn check_completion(clock: EngineHandle) {
    for (payload, size, marker, trailing) in [
        (&b""[..], 0, true, false),
        (b"1234", 4, true, false),
        (b"123", 4, true, false),
        (b"1234", 4, false, false),
        (b"1234", 4, true, true),
    ] {
        let (mut send, mut recv) = duplex(4);
        let write = async {
            if marker {
                let mut source = payload;
                send_body(
                    &clock,
                    &mut source,
                    &mut send,
                    payload.len() as u64,
                    |_, _| {},
                )
                .await
                .unwrap();
            } else {
                send.write_all(payload).await.unwrap();
            }
            if trailing {
                send.write_u8(0).await.unwrap();
            }
            send.shutdown().await.unwrap();
        };
        let read = async {
            let mut result = Vec::new();
            let received = receive_body(&clock, &mut recv, &mut result, size, |_, _| {}).await;
            drop(recv);
            (received, result)
        };
        let ((), (received, bytes)) = tokio::join!(write, read);
        assert_eq!(
            received.is_ok(),
            payload.len() as u64 == size && marker && !trailing
        );
        if received.is_ok() {
            assert_eq!(bytes, payload);
        }
    }
}

#[test]
fn only_visible_names_can_enter_a_share() {
    for name in [
        ".",
        "..",
        "/passwd",
        "../file",
        "directory\\file",
        ".hidden",
        "nul\0",
        "newline\n",
    ] {
        assert!(
            validate_name(name).is_err(),
            "accepted unsafe name {name:?}"
        );
    }
    assert!(validate_name("旅行 photos.zip").is_ok());
    assert!(validate_name(&"é".repeat(128)).is_err());
}
