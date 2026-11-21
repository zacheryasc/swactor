//! Behavior guarantees for endpoint advertisement masking.

use std::net::{Ipv4Addr, SocketAddr};

use iroh_driver::{EndpointAddrMask, advertised_endpoint};

#[test]
fn relay_only_mask_preserves_relay_urls_and_removes_direct_addresses() {
    let relay = "http://relay.example.com"
        .parse::<iroh::RelayUrl>()
        .expect("relay URL parses");
    let endpoint = iroh::EndpointAddr::new(iroh::SecretKey::from_bytes(&[9; 32]).public())
        .with_relay_url(relay.clone())
        .with_ip_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, 7777)));

    let masked = advertised_endpoint(endpoint, EndpointAddrMask::RelayOnly)
        .expect("relay-only endpoint builds");

    assert_eq!(masked.ip_addrs().count(), 0);
    assert_eq!(
        masked.relay_urls().next().map(ToString::to_string),
        Some(relay.to_string())
    );
}

#[test]
fn endpoint_addr_mask_parses_aliases_and_reports_canonical_form() {
    for input in ["", "full", " FULL ", "none", "NoNe"] {
        assert_eq!(
            EndpointAddrMask::parse(input).expect("full alias parses"),
            EndpointAddrMask::Full,
            "input {input:?}"
        );
    }
    for input in ["relay-only", "relay_only", "RELAY", " Relay-Only "] {
        assert_eq!(
            EndpointAddrMask::parse(input).expect("relay alias parses"),
            EndpointAddrMask::RelayOnly,
            "input {input:?}"
        );
    }
    let error = EndpointAddrMask::parse("relay only").expect_err("spaces are not an alias");
    assert!(
        error.contains("use full or relay-only"),
        "unexpected error: {error}"
    );

    assert_eq!(EndpointAddrMask::Full.as_str(), "full");
    assert_eq!(EndpointAddrMask::RelayOnly.as_str(), "relay-only");
    assert_eq!(EndpointAddrMask::Full.to_string(), "full");
    assert_eq!(EndpointAddrMask::RelayOnly.to_string(), "relay-only");
    assert!(!EndpointAddrMask::Full.requires_relay());
    assert!(EndpointAddrMask::RelayOnly.requires_relay());
}

#[test]
fn full_mask_preserves_direct_addresses() {
    let relay = "http://relay.example.com"
        .parse::<iroh::RelayUrl>()
        .expect("relay URL parses");
    let endpoint = iroh::EndpointAddr::new(iroh::SecretKey::from_bytes(&[8; 32]).public())
        .with_relay_url(relay.clone())
        .with_ip_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, 7778)));

    let advertised = advertised_endpoint(endpoint, EndpointAddrMask::Full)
        .expect("full mask preserves the endpoint");

    assert_eq!(advertised.ip_addrs().count(), 1);
    assert_eq!(
        advertised.relay_urls().next().map(ToString::to_string),
        Some(relay.to_string())
    );
}

#[test]
fn relay_only_mask_rejects_endpoint_without_relay_url() {
    let endpoint = iroh::EndpointAddr::new(iroh::SecretKey::from_bytes(&[7; 32]).public())
        .with_ip_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, 7777)));

    let error = advertised_endpoint(endpoint, EndpointAddrMask::RelayOnly)
        .expect_err("missing relay URL fails");

    assert!(
        error.contains("requires an endpoint relay URL"),
        "unexpected error: {error}"
    );
}
