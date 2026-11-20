// Compile-time provenance for this package's component-fuzz manifests.
use std::env;
use std::fs::File;
use std::io::Write;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=RUSTC");
    let rustc = env::var_os("RUSTC").expect("Cargo supplies RUSTC");
    let version = Command::new(&rustc)
        .arg("--version")
        .arg("--verbose")
        .output()
        .expect("query the compiler Cargo selected");
    assert!(version.status.success(), "rustc version query failed");
    let version = String::from_utf8(version.stdout).expect("rustc version is UTF-8");
    let path = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo supplies OUT_DIR"))
        .join("fuzz_build_metadata.rs");
    let mut output = File::create(path).expect("create compile-time fuzz metadata");
    writeln!(
        output,
        "const BUILD_METADATA: BuildMetadata = BuildMetadata {{"
    )
    .expect("write fuzz metadata");
    writeln!(output, "    rustc_verbose: {version:?},").expect("write compiler identity");
    for (field, variable) in [
        ("target", "TARGET"),
        ("host", "HOST"),
        ("cargo_profile", "PROFILE"),
        ("opt_level", "OPT_LEVEL"),
        ("debug", "DEBUG"),
        ("encoded_rustflags", "CARGO_ENCODED_RUSTFLAGS"),
    ] {
        println!("cargo:rerun-if-env-changed={variable}");
        let value = env::var(variable).expect("Cargo supplies build configuration");
        writeln!(output, "    {field}: {value:?},").expect("write build configuration");
    }
    writeln!(output, "}};").expect("finish fuzz metadata");
}
