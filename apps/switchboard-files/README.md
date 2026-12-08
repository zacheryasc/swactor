# Swactor Files for Android

![Swactor Files icon](icon.png)

A standalone Android app for sending files to, and receiving files from, one Linux computer. No Termux, shell access, account, or interactive pairing. The computer runs a separate file-only endpoint; it does not need the fleet operator's identity or a change to the existing Switchboard daemon.

## On the phone

Open **Swactor Files**. The **Computer** picker chooses among the destinations baked into the APK. **Send a file** opens the system picker; you can also share one file to Swactor Files from another app. Received files are in **Downloads → Swactor Files**. The app shows the filename Android actually saved, and **Open download** opens that copy. The app refreshes the selected computer's file list on open. Active transfers have a cancellable notification and can continue while the app is in the background. Nothing runs at boot or stays connected waiting for files.

On each computer, files from the phone arrive in its configured share root's `From phone/`. Put files in `To phone/` to make them available for download. The share root is the `SHARE` directory passed to `switchboard-files-host serve`; this deployment uses `~/.local/share/switchboard-operator/files` on the operator and `~/Swactor Files` on the ThinkPad. Move complete files into `To phone`, rather than writing them in place while the app might download them. Copies are streamed one regular file at a time; uploads do not overwrite an existing file. Incomplete transfers aren't published. An upload that loses its final acknowledgment may have been stored; check `From phone` before retrying. Hidden files, symlinks, directories, and names with slashes or control characters aren't shared. The app shows up to 128 available files and indicates when there are more.

## Install on a computer and bake an APK

Build the file host on Linux and install it on each file computer under its ordinary user account. Repeat provisioning per computer, using its own state directory and a share root of your choice (`~/Swactor Files` here):

```sh
cargo build --locked --release -p switchboard-files --bin switchboard-files-host
install -Dm755 target/release/switchboard-files-host ~/.local/lib/switchboard-files/switchboard-files-host
install -Dm644 apps/switchboard-files/switchboard-files.service ~/.config/systemd/user/switchboard-files.service

umask 077
mkdir -p ~/.config/switchboard-files ~/.local/share/switchboard-files
~/.local/lib/switchboard-files/switchboard-files-host provision \
  ~/.local/share/switchboard-files https://YOUR-IROH-RELAY/ \
  > ~/.config/switchboard-files/connection-local.json
systemctl --user daemon-reload
systemctl --user enable --now switchboard-files.service
```

Use a trusted HTTPS iroh relay, e.g. the same one as your Switchboard installation. The APK pins each file host's public identity; the relay can't read file contents. A file host contacts only this relay for rendezvous, but may transfer over a direct path. Enable systemd user lingering if the service should start before the user's first login. The `serve STATE SHARE` command can also be run in a terminal without systemd; `SHARE` is the root that holds `From phone` and `To phone`.

Combine the provisioned settings into one destination document, labelling each computer. Keep the document private; it contains each host's one-time first-use credential.

```json
{
  "connections": [
    {"name": "Operator", "host": "…", "relay": "https://…/", "grant": "…"},
    {"name": "ThinkPad T430", "host": "…", "relay": "https://…/", "grant": "…"}
  ]
}
```

On a Linux build machine with JDK, Android SDK (platform 36 and Build Tools 35.0.0), Android NDK 28.2, `zip`, and the Rust `aarch64-linux-android` target:

```sh
# Once; keep the same private signing key for updates.
keytool -genkeypair -keystore ~/.config/switchboard-files/signing.p12 \
  -alias swactor-files -keyalg RSA -keysize 3072 -validity 3650 -dname 'CN=Swactor Files'

apps/switchboard-files/android/build-apk \
  ~/.config/switchboard-files/connection.json \
  ~/.config/switchboard-files/signing.p12 \
  target/Swactor-Files.apk
```

The script uses `$ANDROID_HOME` (or `$ANDROID_SDK_ROOT`) and `$ANDROID_NDK_HOME` when set. It prompts for the signing password unless `SWACTOR_SIGN_PASSWORD_FILE` points to a private password file. The APK supports ARM64 phones on Android 10 or newer. Pass `x86_64` as a fourth argument to build for an x86-64 emulator instead (install the corresponding Rust target first).

Transfer the signed APK privately and install it on the intended phone. Each destination contains a one-time first-use credential. The first successful contact to that host binds it to the phone's app-private identity and consumes its credential. No fleet credentials are included. Keep the destination document and any APK with unused credentials private; they shouldn't be posted or forwarded. An in-place update of the app retains its phone identity and chosen destination. After uninstalling or clearing app data, reprovision every computer and build/install a new APK. Run `revoke STATE` with that computer's file service stopped to remove an existing grant and phone access, then restart its service.

## Behavioral fuzz IR and tests

The crate carries a lightweight model-based fuzz harness in `src/fuzz_ir.rs`. Five bounded languages execute real seams:

- `auth`: durable host enrollment, one-time grant claim, restart persistence, revocation, state locking, and corrupt state.
- `share`: the real share directories, visible-file filtering, the 128-file bound, no-clobber publishing, and interrupted-upload cleanup.
- `wire`: real record framing and body transfer over in-memory streams, including malformed records, truncation, completion markers, FIN, and trailing data.
- `exchange`: a real host endpoint and the real phone client over local QUIC with relay discovery disabled, covering claim, list, download, upload, duplicate, invalid names, incomplete bodies, restart, and revocation.
- `app`: the Android UI/service contract as a deterministic state machine covering refresh outcomes, picker/share consent, one active transfer, progress, success, failure, cancellation, backgrounding, and process death.

The default campaign is bounded and usually finishes in about a second. The exchange language always uses only loopback QUIC. Set `SWITCHBOARD_FILES_FUZZ_CASES` (1–8, default 2), `SWITCHBOARD_FILES_FUZZ_EXCHANGE_CASES` (1–4, default 1), and `SWITCHBOARD_FILES_FUZZ_SEED` to broaden a sweep. `SWITCHBOARD_FILES_FUZZ_REPLAY` executes one saved case, `SWITCHBOARD_FILES_FUZZ_CORPUS_DIR` saves cases and observations, and `SWITCHBOARD_FILES_FUZZ_ARTIFACT_DIR` receives minimized failures. Each language has a seed set, a generated program stream, an independent oracle, an oracle-negative check, and a coverage test asserting its seed set reaches every model state.

```sh
cargo test -p switchboard-files
SWITCHBOARD_FILES_FUZZ_SEED=7 \
SWITCHBOARD_FILES_FUZZ_CASES=8 \
SWITCHBOARD_FILES_FUZZ_EXCHANGE_CASES=4 \
  cargo test -p switchboard-files --lib fuzz_ir::programs -- --nocapture
```

`tests/protocol_contract.rs` adds strict name/credential/config validation and a 300 KiB body round trip across the stream chunk boundary. The host also has parallel-transfer, directory-permission, symlink/FIFO, duplicate-publish, and interrupted-upload tests, and the Android JNI path is type-checked for `aarch64-linux-android`.
