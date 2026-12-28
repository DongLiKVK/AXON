//! Tests for IPv4-first address ordering, `NO_PROXY` CIDR matching, and proxy routing (S04/S05).

use std::io::{BufRead, BufReader, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener};
use std::thread;

use super::*;

#[test]
fn prefers_ipv4_while_preserving_relative_order_within_each_family() {
    let v6_a = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 58332);
    let v6_b = SocketAddr::new(
        IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1)),
        58332,
    );
    let v4_a = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 58332);
    let v4_b = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)), 58332);
    let input = [v6_a, v4_a, v6_b, v4_b];

    assert_eq!(
        order_addrs_by_preference(&input, true),
        vec![v4_a, v4_b, v6_a, v6_b]
    );
    assert_eq!(order_addrs_by_preference(&input, false), input.to_vec());
}

#[test]
fn no_proxy_matches_loopback_cidrs_suffixes_and_ports() {
    assert!(host_matches_no_proxy("127.0.0.1", 58332, DEFAULT_NO_PROXY));
    assert!(host_matches_no_proxy("localhost", 58332, DEFAULT_NO_PROXY));
    assert!(host_matches_no_proxy("LOCALHOST", 80, DEFAULT_NO_PROXY));
    assert!(host_matches_no_proxy("::1", 58332, DEFAULT_NO_PROXY));
    assert!(host_matches_no_proxy("[::1]", 58332, DEFAULT_NO_PROXY));
    assert!(host_matches_no_proxy(
        "192.168.42.7",
        8080,
        DEFAULT_NO_PROXY
    ));
    assert!(host_matches_no_proxy("10.0.0.1", 443, DEFAULT_NO_PROXY));
    assert!(host_matches_no_proxy("172.16.0.1", 443, DEFAULT_NO_PROXY));
    assert!(host_matches_no_proxy(
        "172.31.255.254",
        443,
        DEFAULT_NO_PROXY
    ));
    assert!(!host_matches_no_proxy("172.32.0.1", 443, DEFAULT_NO_PROXY));
    assert!(!host_matches_no_proxy(
        "api.openai.com",
        443,
        DEFAULT_NO_PROXY
    ));

    assert!(host_matches_no_proxy(
        "sub.internal.local",
        443,
        ".internal.local"
    ));
    assert!(host_matches_no_proxy(
        "internal.local",
        443,
        ".internal.local"
    ));
    assert!(!host_matches_no_proxy(
        "notinternal.local",
        443,
        ".internal.local"
    ));
    assert!(host_matches_no_proxy(
        "api.example.com",
        8443,
        "api.example.com:8443"
    ));
    assert!(!host_matches_no_proxy(
        "api.example.com",
        443,
        "api.example.com:8443"
    ));
    assert!(host_matches_no_proxy("anything.example", 443, "*"));
}

#[test]
fn proxy_url_redacts_credentials_and_routes_per_mode_and_no_proxy() {
    let ep = parse_proxy_url("http://alice:super-secret@proxy.local:8888").expect("parse proxy");
    assert_eq!(ep.host, "proxy.local");
    assert_eq!(ep.port, 8888);
    assert_eq!(ep.redacted_label(), "http://proxy.local:8888");
    assert_eq!(
        ep.auth_header_value.as_deref(),
        Some("Basic YWxpY2U6c3VwZXItc2VjcmV0")
    );
    let dbg = format!("{ep:?}");
    assert!(!dbg.contains("super-secret"));
    assert!(!dbg.contains("alice"));
    assert!(!dbg.contains("YWxpY2U6"));
    assert!(dbg.contains("[REDACTED]"));

    let env_lookup = |k: &str| match k {
        "HTTPS_PROXY" => Some("http://alice:super-secret@proxy.local:8888".into()),
        "HTTP_PROXY" => Some("http://proxy-http.local:3128".into()),
        "NO_PROXY" => Some("bypass.example.com".into()),
        _ => None,
    };

    let env_policy = ConnectPolicy::default();
    assert!(matches!(
        resolve_proxy_route_from_env(true, "api.openai.com", 443, &env_policy, env_lookup)
            .expect("route"),
        ProxyRoute::Proxy(ref p) if p.host == "proxy.local"
    ));
    assert!(matches!(
        resolve_proxy_route_from_env(false, "api.openai.com", 80, &env_policy, env_lookup)
            .expect("route"),
        ProxyRoute::Proxy(ref p) if p.host == "proxy-http.local"
    ));
    assert_eq!(
        resolve_proxy_route_from_env(true, "127.0.0.1", 8443, &env_policy, env_lookup)
            .expect("route"),
        ProxyRoute::Direct
    );
    assert_eq!(
        resolve_proxy_route_from_env(true, "bypass.example.com", 443, &env_policy, env_lookup)
            .expect("route"),
        ProxyRoute::Direct
    );

    let direct_policy = ConnectPolicy {
        proxy_mode: ProxyMode::Direct,
        ..ConnectPolicy::default()
    };
    assert_eq!(
        resolve_proxy_route_from_env(true, "api.openai.com", 443, &direct_policy, env_lookup)
            .expect("route"),
        ProxyRoute::Direct
    );
}

#[test]
fn connect_any_addr_tries_ipv4_before_unreachable_ipv6_and_connect_tunnel_redacts_407() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind v4");
    let v4_addr = listener.local_addr().expect("v4 addr");
    let dead_v6 = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), v4_addr.port());
    let policy = ConnectPolicy {
        prefer_ipv4: true,
        connect_timeout_ms: Some(250),
        ..ConnectPolicy::default()
    };
    let stream = connect_any_addr_with_policy(
        &[dead_v6, v4_addr],
        "localhost",
        &policy,
        Instant::now() + Duration::from_secs(2),
        &AtomicBool::new(false),
    )
    .expect("should connect directly to v4 first");
    assert_eq!(stream.peer_addr().expect("peer addr"), v4_addr);
    drop(stream);
    drop(listener);

    // Mock proxy returning 407 Proxy Authentication Required -> error must never leak secret.
    let proxy_listener = TcpListener::bind("127.0.0.1:0").expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
    let handle = thread::spawn(move || {
        let (mut sock, _) = proxy_listener.accept().expect("accept");
        let mut reader = BufReader::new(sock.try_clone().expect("clone"));
        loop {
            let mut line = String::new();
            let n = reader.read_line(&mut line).expect("read");
            if n == 0 || line == "\r\n" {
                break;
            }
        }
        let _ = sock
            .write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n");
    });
    let proxy =
        parse_proxy_url(&format!("http://user:TOP_SECRET_PW@{proxy_addr}")).expect("parse proxy");
    let err = open_proxy_connect_tunnel(
        &proxy,
        "api.openai.com",
        443,
        &policy,
        Instant::now() + Duration::from_secs(2),
        &AtomicBool::new(false),
    )
    .expect_err("407 must fail");
    let msg = err.to_string();
    assert!(msg.contains("407"));
    assert!(!msg.contains("TOP_SECRET_PW"));
    assert!(!msg.contains("user:"));
    handle.join().expect("join proxy thread");
}
