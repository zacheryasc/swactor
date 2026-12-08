use switchboard_files::{
    Config, file_engine, grant_bytes, receive_body, run_file_task, send_body, validate_name,
};

#[test]
fn visible_names_and_install_credentials_are_strict() {
    for name in [
        "",
        ".",
        "..",
        "/etc/passwd",
        "../escape",
        "dir\\file",
        ".hidden",
        "nul\0",
        "line\nbreak",
    ] {
        assert!(validate_name(name).is_err(), "accepted {name:?}");
    }
    assert!(validate_name("report 2026.pdf").is_ok());
    assert!(validate_name("旅行-αβγ.txt").is_ok());
    assert!(validate_name(&"x".repeat(255)).is_ok());
    assert!(validate_name(&"x".repeat(256)).is_err());

    let valid = "ab".repeat(32);
    assert_eq!(grant_bytes(&valid).expect("valid grant"), [0xab; 32]);
    for invalid in ["", "ab", &"gg".repeat(32), &"0".repeat(63)] {
        assert!(grant_bytes(invalid).is_err(), "accepted {invalid:?}");
    }
}

#[test]
fn config_rejects_missing_and_unknown_fields() {
    let host = iroh::SecretKey::from_bytes(&[9; 32]).public();
    let relay: iroh::RelayUrl = "https://relay.example/".parse().unwrap();
    let value = serde_json::json!({
        "host": host,
        "relay": relay,
        "grant": "00".repeat(32),
    });
    let _: Config = serde_json::from_value(value.clone()).expect("valid config");
    let mut unknown = value.clone();
    unknown["extra"] = serde_json::Value::Bool(true);
    assert!(serde_json::from_value::<Config>(unknown).is_err());
    let mut missing = value;
    missing.as_object_mut().unwrap().remove("grant");
    assert!(serde_json::from_value::<Config>(missing).is_err());
}

#[test]
fn body_transfer_round_trips_across_the_stream_chunk_boundary() {
    let engine = file_engine().expect("engine");
    let clock = engine.handle();
    let payload: Vec<u8> = (0..300 * 1024).map(|index| index as u8).collect();
    let expected = payload.clone();
    run_file_task(&engine.task_spawner(), async move {
        let mut wire = Vec::new();
        send_body(
            &clock,
            &mut &payload[..],
            &mut wire,
            payload.len() as u64,
            |_, _| {},
        )
        .await?;
        let mut received = Vec::new();
        receive_body(
            &clock,
            &mut wire.as_slice(),
            &mut received,
            payload.len() as u64,
            |_, _| {},
        )
        .await?;
        assert_eq!(received, expected);
        Ok(())
    })
    .expect("body round trip");
}

#[test]
fn body_transfer_rejects_short_sources_and_truncated_wires() {
    let engine = file_engine().expect("engine");
    let clock = engine.handle();
    run_file_task(&engine.task_spawner(), async move {
        let mut wire = Vec::new();
        let short = send_body(&clock, &mut &b"abc"[..], &mut wire, 4, |_, _| {}).await;
        assert!(short.is_err());
        assert_eq!(wire.len(), 3);

        let mut output = Vec::new();
        let truncated = receive_body(&clock, &mut &b"abc"[..], &mut output, 3, |_, _| {}).await;
        assert!(truncated.is_err());
        assert_eq!(output, b"abc");
        Ok(())
    })
    .expect("rejections");
}
