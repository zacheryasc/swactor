//! Local production-binary regression; requires Bubblewrap and Linux PID/user namespaces.
#![cfg(target_os = "linux")]

#[test]
fn production_session_containment() {
    let artifact = std::env::var_os("SWITCHBOARD_CONTAINMENT_BINARY");
    let binary = artifact
        .as_deref()
        .map(|path| {
            path.to_str()
                .expect("containment artifact path must be UTF-8")
        })
        .unwrap_or(env!("CARGO_BIN_EXE_switchboard"));
    switchboard_e2e_fuzz::session_containment(binary);
}
