//! `swactor-transport` — peer identity, wire codecs, and delivery for swactor.
//!
//! This crate is the wire-format anchor for distribution / node. The keypair is
//! a thin wrapper over `ed25519-dalek::SigningKey`; [`NodeId`] is the opaque
//! 32-byte peer identity carried by every wire message.

pub mod codec;
pub mod crypto;
pub mod identity;
pub mod json_codec;
pub mod transport;

pub use codec::{Codec, CodecRegistrationError, CodecRegistry, NetworkMessage, WireEnvelope};
pub use identity::{NodeId, hex_decode, hex_encode};
pub use json_codec::JsonCodec;
pub use transport::{CodecRemoteSink, InMemoryTransport, Transport, TransportRouter};
