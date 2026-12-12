//! Versioned native feature bits.
//!
//! The shim queries `Frame::Features` before a native session needs anything
//! stronger than `ShellOpen` v1. A peer that predates the query closes the
//! stream; that is classified as v1 support. Unknown reply bits are ignored.

/// Protocol version carried in `Frame::FeaturesReply`.
pub const PROTOCOL_VERSION: u16 = 2;

/// Bit 0: the peer answers `Features` at all.
pub const NATIVE_V2: u64 = 1 << 0;
/// Bit 1: `ShellOpenV2` with deadlines, attempts, and address family.
pub const SHELL_OPEN_V2: u64 = 1 << 1;
/// Bit 2: `Keepalive` / `KeepaliveAck` on a live session.
pub const KEEPALIVE: u64 = 1 << 2;
/// Bit 3: native copy frames.
pub const NATIVE_COPY: u64 = 1 << 3;

/// Advertised feature bits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FeatureSet(u64);

impl FeatureSet {
    pub const EMPTY: Self = Self(0);

    pub const fn new(bits: u64) -> Self {
        Self(bits)
    }

    pub const fn bits(self) -> u64 {
        self.0
    }

    pub const fn supports(self, feature: u64) -> bool {
        self.0 & feature == feature
    }
}

/// Wire feature required by a capability row, if any. `None` means the row is
/// either shim-local or not native.
pub const fn required_feature(id: &str) -> Option<u64> {
    match id.as_bytes() {
        b"B9" | b"B13" => Some(SHELL_OPEN_V2),
        b"B10" => Some(KEEPALIVE),
        b"D8" => Some(NATIVE_COPY),
        _ => None,
    }
}
