//! Local production-binary regressions; require Bubblewrap and Linux PID/user namespaces.
#![cfg(target_os = "linux")]

fn run(test: fn(&str)) {
    let artifact = std::env::var_os("SWITCHBOARD_CONTAINMENT_BINARY");
    let binary = artifact
        .as_deref()
        .map(|path| {
            path.to_str()
                .expect("containment artifact path must be UTF-8")
        })
        .unwrap_or(env!("CARGO_BIN_EXE_switchboard"));
    test(binary);
}

#[test]
fn production_session_containment() {
    run(switchboard_e2e_fuzz::session_containment);
}

#[test]
fn traced_exec_redirected_streams() {
    run(switchboard_e2e_fuzz::traced_exec);
}
