//! Portable decisions for a member-owned Swactor Machine.

#[cfg(target_os = "linux")]
pub mod linux;
pub mod model;
pub mod protocol;
#[cfg(target_os = "linux")]
pub mod service;
#[cfg(target_os = "linux")]
pub mod store;
