//! OpenSSH key material, session files, and managed known_hosts.
//!
//! The bridge needs a real OpenSSH identity on both sides: a persistent
//! Ed25519 host key under `<state>/ssh/host_ed25519`, and one ephemeral
//! Ed25519 session key per tier-2 invocation. Nothing here touches `~/.ssh`.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use swactor_transport::crypto::Keypair;
use swactor_transport::hex_encode;

const OPENSSH_MAGIC: &[u8] = b"openssh-key-v1\0";
const KEY_TYPE: &str = "ssh-ed25519";
const MAX_KEY_FILE: u64 = 16 * 1024;

/// Persistent SSH host key served by `sshd -i`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostKey {
    pub path: PathBuf,
    /// Raw Ed25519 public key bytes.
    pub public: [u8; 32],
    /// OpenSSH wire-format public key blob (type string + public bytes).
    pub blob: Vec<u8>,
    /// `ssh-ed25519 <base64>` with no comment.
    pub line: String,
}

/// Ephemeral per-session SSH identity used by the delegated OpenSSH client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionKey {
    pub path: PathBuf,
    pub public: [u8; 32],
    /// `ssh-ed25519 <base64>` with no comment.
    pub line: String,
}

#[derive(Debug)]
pub enum KeyError {
    Io(io::Error),
    /// Existing key material is not a single unencrypted Ed25519 key.
    Malformed,
    /// A key file already exists where creation expected a free name.
    Exists,
}

impl std::fmt::Display for KeyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "key file error: {error}"),
            Self::Malformed => f.write_str("malformed OpenSSH key file"),
            Self::Exists => f.write_str("session key already exists"),
        }
    }
}

impl std::error::Error for KeyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for KeyError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Debug)]
pub enum KnownHostsError {
    Io(io::Error),
    /// The managed file already pins a different key for this host.
    Mismatch,
    /// The managed file contains a line this build cannot interpret.
    Malformed,
}

impl std::fmt::Display for KnownHostsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "managed known_hosts error: {error}"),
            Self::Mismatch => f.write_str("managed known_hosts key mismatch"),
            Self::Malformed => f.write_str("malformed managed known_hosts"),
        }
    }
}

impl std::error::Error for KnownHostsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for KnownHostsError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// `<state>/ssh/known_hosts.managed`; the only known_hosts file the bridge
/// writes. User files are passed to OpenSSH separately and never edited.
pub fn managed_known_hosts_at(state: &Path) -> PathBuf {
    state.join("ssh").join("known_hosts.managed")
}

/// `<state>/ssh`.
pub fn ssh_dir(state: &Path) -> PathBuf {
    state.join("ssh")
}

/// `<state>/ssh/session`.
pub fn session_dir(state: &Path) -> PathBuf {
    ssh_dir(state).join("session")
}

/// Load or create the persistent Ed25519 host key. Existing files are never
/// replaced; a malformed one is an error (the peer must repair it explicitly).
pub fn ensure_host_key(state: &Path) -> Result<HostKey, KeyError> {
    let directory = ssh_dir(state);
    create_dir(&directory)?;
    let path = directory.join("host_ed25519");
    let public_path = directory.join("host_ed25519.pub");
    let public: [u8; 32] = match fs::read(&path) {
        Ok(bytes) => parse_private_key(&bytes)?.0,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let keypair = Keypair::generate();
            let public: [u8; 32] = keypair.node_id().0;
            let encoded =
                encode_private_key(&keypair.secret_bytes(), &public, "switchboard-bridge-host");
            let armored = armor_private_key(&encoded);
            match publish_new(&directory, &path, armored.as_bytes()) {
                Ok(()) => public,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    parse_private_key(&fs::read(&path)?)?.0
                }
                Err(error) => return Err(error.into()),
            }
        }
        Err(error) => return Err(error.into()),
    };
    let blob = public_blob(&public);
    let line = public_line(&blob);
    if !public_path.try_exists()?
        && let Err(error) = publish_new(&directory, &public_path, format!("{line}\n").as_bytes())
        && error.kind() != io::ErrorKind::AlreadyExists
    {
        return Err(error.into());
    }
    Ok(HostKey {
        path,
        public,
        blob,
        line,
    })
}

/// Read the persistent host key's public line, if a host key already exists.
/// Never creates key material.
#[cfg(test)]
pub fn existing_host_key(state: &Path) -> Result<Option<HostKey>, KeyError> {
    let directory = ssh_dir(state);
    let path = directory.join("host_ed25519");
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let (public, _) = parse_private_key(&bytes)?;
    let blob = public_blob(&public);
    let line = public_line(&blob);
    Ok(Some(HostKey {
        path,
        public,
        blob,
        line,
    }))
}

/// Create a fresh per-session SSH key. The private half stays on the client
/// (0600) and is handed to OpenSSH with `-i`.
pub fn create_session_key(state: &Path) -> Result<SessionKey, KeyError> {
    let directory = session_dir(state);
    create_dir(&directory)?;
    for _ in 0..8 {
        let keypair = Keypair::generate();
        let public: [u8; 32] = keypair.node_id().0;
        let id = hex_encode(&keypair.node_id().0[..16]);
        let path = directory.join(format!("{id}.key"));
        let encoded = encode_private_key(
            &keypair.secret_bytes(),
            &public,
            "switchboard-bridge-session",
        );
        let armored = armor_private_key(&encoded);
        match write_new_private(&path, armored.as_bytes()) {
            Ok(()) => {
                return Ok(SessionKey {
                    path,
                    public,
                    line: public_line(&public_blob(&public)),
                });
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(KeyError::Exists)
}

/// Remove a session key and its optional `.pub` companion. Idempotent.
pub fn remove_session_key(path: &Path) {
    let _ = fs::remove_file(path);
    let _ = fs::remove_file(public_path(path));
}

fn public_path(private: &Path) -> PathBuf {
    let mut name = private
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(".pub");
    private.with_file_name(name)
}

/// Recover the raw Ed25519 public half from a session key file. This lets the
/// proxy derive the Hello key from `SWITCHBOARD_BRIDGE_KEY` without a side file.
pub fn session_public(path: &Path) -> Result<[u8; 32], KeyError> {
    let metadata = fs::metadata(path)?;
    if metadata.len() > MAX_KEY_FILE {
        return Err(KeyError::Malformed);
    }
    let bytes = fs::read(path)?;
    let (public, _) = parse_private_key(&bytes)?;
    Ok(public)
}

/// One known_hosts line for a pinned host key.
pub fn known_hosts_line(host: &str, blob: &[u8]) -> String {
    format!("{host} {KEY_TYPE} {}\n", base64_encode(blob))
}

/// Pin a host key. Re-pinning the same key is idempotent; a different key for
/// the same host is a hard mismatch and leaves the file untouched.
pub fn pin_host_key(path: &Path, host: &str, blob: &[u8]) -> Result<(), KnownHostsError> {
    // A managed entry is a single literal host, never a pattern or marker.
    if host.is_empty()
        || host
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b",*?!@#|".contains(&b))
    {
        return Err(KnownHostsError::Malformed);
    }
    let parent = path.parent().ok_or(KnownHostsError::Malformed)?;
    create_dir(parent)?;
    // Serialize read/compare/rename across simultaneous first connections.
    // Lock the directory, since the file itself is atomically replaced.
    #[cfg(unix)]
    let _lock = {
        let directory = fs::File::open(parent)?;
        directory.lock()?;
        directory
    };
    let existing = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(error.into()),
    };
    let mut found = false;
    for line in existing.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut fields = trimmed.split_ascii_whitespace();
        let Some(hosts) = fields.next() else {
            continue;
        };
        if hosts.starts_with('@') {
            // Cert-authority/revoked markers are not ours to interpret.
            return Err(KnownHostsError::Malformed);
        }
        let Some(algorithm) = fields.next() else {
            return Err(KnownHostsError::Malformed);
        };
        let Some(encoded) = fields.next() else {
            return Err(KnownHostsError::Malformed);
        };
        if !hosts
            .split(',')
            .any(|candidate| candidate.eq_ignore_ascii_case(host))
        {
            continue;
        }
        found = true;
        if algorithm != KEY_TYPE
            || base64_decode(encoded).map_err(|()| KnownHostsError::Malformed)? != blob
        {
            return Err(KnownHostsError::Mismatch);
        }
    }
    if found {
        return Ok(());
    }
    let mut updated = existing;
    if !updated.is_empty() && !updated.ends_with('\n') {
        updated.push('\n');
    }
    updated.push_str(&known_hosts_line(host, blob));
    write_atomic(path, updated.as_bytes()).map_err(KnownHostsError::Io)
}

/// The key currently pinned for `host`, if any.
#[cfg(test)]
pub fn pinned_host_key(path: &Path, host: &str) -> Result<Option<Vec<u8>>, KnownHostsError> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut fields = trimmed.split_ascii_whitespace();
        let (Some(hosts), Some(algorithm), Some(encoded)) =
            (fields.next(), fields.next(), fields.next())
        else {
            return Err(KnownHostsError::Malformed);
        };
        if hosts.starts_with('@') {
            return Err(KnownHostsError::Malformed);
        }
        if algorithm != KEY_TYPE {
            return Err(KnownHostsError::Malformed);
        }
        if hosts.split(',').any(|candidate| candidate == host) {
            return base64_decode(encoded)
                .map(Some)
                .map_err(|()| KnownHostsError::Malformed);
        }
    }
    Ok(None)
}

/// OpenSSH wire-format public key blob for an Ed25519 public key.
pub fn public_blob(public: &[u8; 32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + KEY_TYPE.len() + 4 + 32);
    put_string(&mut out, KEY_TYPE.as_bytes());
    put_string(&mut out, public);
    out
}

/// `ssh-ed25519 <base64(blob)>`.
pub fn public_line(blob: &[u8]) -> String {
    format!("{KEY_TYPE} {}", base64_encode(blob))
}

/// Parse an OpenSSH public key line (`ssh-ed25519 <base64> [comment]`) back to
/// its wire-format blob. Used when pinning a host key fetched at enablement.
pub fn blob_from_public_line(line: &str) -> Option<Vec<u8>> {
    let mut fields = line.split_ascii_whitespace();
    if fields.next()? != KEY_TYPE {
        return None;
    }
    let blob = base64_decode(fields.next()?).ok()?;
    let mut cursor = Cursor::new(&blob);
    if cursor.string().ok()? != KEY_TYPE.as_bytes() {
        return None;
    }
    if cursor.string().ok()?.len() != 32 || !cursor.remaining().is_empty() {
        return None;
    }
    Some(blob)
}

/// Encode a single unencrypted Ed25519 key in OpenSSH's `openssh-key-v1`
/// container. `sshd` and the OpenSSH client both accept this format.
pub fn encode_private_key(seed: &[u8; 32], public: &[u8; 32], comment: &str) -> Vec<u8> {
    let blob = public_blob(public);
    let mut private = Vec::with_capacity(128);
    let check = check_int(seed);
    put_u32(&mut private, check);
    put_u32(&mut private, check);
    put_string(&mut private, KEY_TYPE.as_bytes());
    put_string(&mut private, public);
    let mut secret = [0u8; 64];
    secret[..32].copy_from_slice(seed);
    secret[32..].copy_from_slice(public);
    put_string(&mut private, &secret);
    put_string(&mut private, comment.as_bytes());
    let mut padding = 8 - (private.len() % 8);
    if padding == 0 {
        padding = 8;
    }
    for byte in 1..=padding {
        private.push(byte as u8);
    }

    let mut out = Vec::with_capacity(OPENSSH_MAGIC.len() + private.len() + blob.len() + 64);
    out.extend_from_slice(OPENSSH_MAGIC);
    put_string(&mut out, b"none");
    put_string(&mut out, b"none");
    put_string(&mut out, b"");
    put_u32(&mut out, 1);
    put_string(&mut out, &blob);
    put_string(&mut out, &private);
    out
}

/// Parse an unencrypted single-key `openssh-key-v1` container. Only Ed25519 is
/// accepted; the bridge never creates another key type.
pub fn parse_private_key(bytes: &[u8]) -> Result<([u8; 32], [u8; 32]), KeyError> {
    let bytes = unarmor_private_key(bytes)?;
    if !bytes.starts_with(OPENSSH_MAGIC) {
        return Err(KeyError::Malformed);
    }
    let mut outer = Cursor::new(&bytes[OPENSSH_MAGIC.len()..]);
    if outer.string()? != b"none" || outer.string()? != b"none" {
        return Err(KeyError::Malformed);
    }
    if !outer.string()?.is_empty() {
        return Err(KeyError::Malformed);
    }
    if outer.u32()? != 1 {
        return Err(KeyError::Malformed);
    }
    let public_blob = outer.string()?;
    let private = outer.string()?;
    if !outer.remaining().is_empty() {
        return Err(KeyError::Malformed);
    }

    let mut public_cursor = Cursor::new(public_blob);
    if public_cursor.string()? != KEY_TYPE.as_bytes() {
        return Err(KeyError::Malformed);
    }
    let public_bytes = public_cursor.string()?;
    let public: [u8; 32] = public_bytes.try_into().map_err(|_| KeyError::Malformed)?;

    let mut cursor = Cursor::new(private);
    let first = cursor.u32()?;
    let second = cursor.u32()?;
    if first != second {
        return Err(KeyError::Malformed);
    }
    if cursor.string()? != KEY_TYPE.as_bytes() {
        return Err(KeyError::Malformed);
    }
    if cursor.string()? != public {
        return Err(KeyError::Malformed);
    }
    let secret = cursor.string()?;
    if secret.len() != 64 || secret[32..] != public {
        return Err(KeyError::Malformed);
    }
    let _comment = cursor.string()?;
    let seed: [u8; 32] = secret[..32].try_into().map_err(|_| KeyError::Malformed)?;
    Ok((public, seed))
}

/// PEM armor used by every OpenSSH tool for private key files.
pub fn armor_private_key(raw: &[u8]) -> String {
    const BEGIN: &str = "-----BEGIN OPENSSH PRIVATE KEY-----";
    const END: &str = "-----END OPENSSH PRIVATE KEY-----";
    let encoded = base64_encode(raw);
    let mut text = String::with_capacity(encoded.len() + encoded.len() / 70 + 64);
    text.push_str(BEGIN);
    text.push('\n');
    for line in encoded.as_bytes().chunks(70) {
        text.push_str(std::str::from_utf8(line).expect("base64 is ASCII"));
        text.push('\n');
    }
    text.push_str(END);
    text.push('\n');
    text
}

/// Accept the PEM form written by this bridge and OpenSSH, and also the raw
/// `openssh-key-v1` body (useful for in-memory tests).
fn unarmor_private_key(bytes: &[u8]) -> Result<Vec<u8>, KeyError> {
    if bytes.starts_with(OPENSSH_MAGIC) {
        return Ok(bytes.to_vec());
    }
    let text = std::str::from_utf8(bytes).map_err(|_| KeyError::Malformed)?;
    let begin = text
        .find("-----BEGIN OPENSSH PRIVATE KEY-----")
        .ok_or(KeyError::Malformed)?;
    let after_begin = begin + "-----BEGIN OPENSSH PRIVATE KEY-----".len();
    let end = text[after_begin..]
        .find("-----END OPENSSH PRIVATE KEY-----")
        .map(|offset| after_begin + offset)
        .ok_or(KeyError::Malformed)?;
    let mut encoded = String::new();
    for line in text[after_begin..end].lines() {
        let line = line.trim();
        if !line.is_empty() {
            encoded.push_str(line);
        }
    }
    let raw = base64_decode(&encoded).map_err(|()| KeyError::Malformed)?;
    if !raw.starts_with(OPENSSH_MAGIC) {
        return Err(KeyError::Malformed);
    }
    Ok(raw)
}

fn check_int(seed: &[u8; 32]) -> u32 {
    // Not secret material: a check value detects a mismatched key section.
    u32::from_be_bytes([seed[0], seed[1], seed[2], seed[3]])
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_string(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

struct Cursor<'a> {
    bytes: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    fn u32(&mut self) -> Result<u32, KeyError> {
        let (bytes, rest) = self
            .bytes
            .split_first_chunk::<4>()
            .ok_or(KeyError::Malformed)?;
        self.bytes = rest;
        Ok(u32::from_be_bytes(*bytes))
    }

    fn string(&mut self) -> Result<&'a [u8], KeyError> {
        let len = self.u32()? as usize;
        if len > self.bytes.len() {
            return Err(KeyError::Malformed);
        }
        let (bytes, rest) = self.bytes.split_at(len);
        self.bytes = rest;
        Ok(bytes)
    }

    fn remaining(&self) -> &'a [u8] {
        self.bytes
    }
}

fn create_dir(path: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)
}

fn write_new_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

// Concurrent first-use probes must see either no host key or a complete key.
// The losing creator reads the winner's key and never overwrites it.
fn publish_new(directory: &Path, path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = tempfile::NamedTempFile::new_in(directory)?;
    file.write_all(bytes)?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path).map_err(|error| error.error)?;
    Ok(())
}

fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "known_hosts".to_owned());
    let temporary = parent.join(format!(".{name}.tmp.{}", std::process::id()));
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    match fs::rename(&temporary, path) {
        Ok(()) => Ok(()),
        #[cfg(windows)]
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            fs::remove_file(path)?;
            fs::rename(&temporary, path)
        }
        Err(error) => {
            let _ = fs::remove_file(&temporary);
            Err(error)
        }
    }
}

// ─── Base64 ─────────────────────────────────────────────────────────────────

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn base64_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let a = chunk[0] as u32;
        let b = chunk.get(1).copied().unwrap_or(0) as u32;
        let c = chunk.get(2).copied().unwrap_or(0) as u32;
        let value = (a << 16) | (b << 8) | c;
        out.push(BASE64[((value >> 18) & 0x3f) as usize] as char);
        out.push(BASE64[((value >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(BASE64[((value >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(BASE64[(value & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

pub fn base64_decode(text: &str) -> Result<Vec<u8>, ()> {
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err(());
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        let mut values = [0u8; 4];
        let mut padding = 0;
        for (index, byte) in chunk.iter().enumerate() {
            values[index] = match byte {
                b'A'..=b'Z' => byte - b'A',
                b'a'..=b'z' => byte - b'a' + 26,
                b'0'..=b'9' => byte - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                b'=' if index >= 2 => {
                    padding += 1;
                    0
                }
                _ => return Err(()),
            };
        }
        if padding > 2 {
            return Err(());
        }
        let value = ((values[0] as u32) << 18)
            | ((values[1] as u32) << 12)
            | ((values[2] as u32) << 6)
            | values[3] as u32;
        out.push((value >> 16) as u8);
        if padding < 2 {
            out.push((value >> 8) as u8);
        }
        if padding < 1 {
            out.push(value as u8);
        }
    }
    Ok(out)
}

/// File mode, for tests and callers that validate state permissions.
#[cfg(unix)]
#[cfg(test)]
pub fn file_mode(path: &Path) -> io::Result<u32> {
    use std::os::unix::fs::MetadataExt;
    Ok(fs::metadata(path)?.mode() & 0o777)
}
