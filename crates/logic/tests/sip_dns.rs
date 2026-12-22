// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use celld_logic::sip::SipTransport::{self, Tcp, Tls, Udp};
use celld_logic::sip_dns::*;
use std::collections::BTreeMap;

fn naptr(order: u16, preference: u16, flags: &str, service: &str, replacement: &str) -> Naptr {
    Naptr {
        order,
        preference,
        flags: flags.to_string(),
        service: service.to_string(),
        replacement: replacement.to_string(),
    }
}

fn srv(priority: u16, weight: u16, target: &str) -> Srv {
    Srv {
        priority,
        weight,
        port: 5060,
        target: target.to_string(),
    }
}

fn names(queries: &[SrvQuery]) -> Vec<(SipTransport, &str)> {
    queries.iter().map(|q| (q.transport, q.name.as_str())).collect()
}

#[test]
fn naptr_order_decides_the_transport() {
    let records = [
        naptr(100, 50, "s", "SIP+D2U", "_sip._udp.example.com."),
        naptr(90, 50, "s", "SIPS+D2T", "_sips._tcp.example.com."),
        naptr(100, 10, "S", "sip+d2t", "_sip._tcp.example.com"),
        naptr(1, 1, "s", "SIP+D2S", "_sip._sctp.example.com."),
        naptr(1, 1, "u", "E2U+sip", "."),
        naptr(1, 1, "s", "SIP+D2U", "."),
    ];
    assert_eq!(
        names(&srv_queries_from_naptr(&records, false)),
        [
            (Tls, "_sips._tcp.example.com"),
            (Tcp, "_sip._tcp.example.com"),
            (Udp, "_sip._udp.example.com"),
        ]
    );
    assert_eq!(
        names(&srv_queries_from_naptr(&records, true)),
        [(Tls, "_sips._tcp.example.com")]
    );
}

#[test]
fn srv_names_without_naptr() {
    let query = |transport, secure, large| {
        names(&default_srv_queries("example.com.", transport, secure, large))
            .into_iter()
            .map(|(transport, name)| (transport, name.to_string()))
            .collect::<Vec<_>>()
    };
    let udp = (Udp, "_sip._udp.example.com".to_string());
    let tcp = (Tcp, "_sip._tcp.example.com".to_string());
    let tls = (Tls, "_sips._tcp.example.com".to_string());
    assert_eq!(query(None, false, false), [udp.clone(), tcp.clone()]);
    assert_eq!(query(None, false, true), [tcp.clone(), udp.clone()]);
    assert_eq!(query(Some(Udp), false, true), [udp]);
    assert_eq!(query(Some(Tls), false, false), std::slice::from_ref(&tls));
    // `sips:` never becomes anything else.
    assert_eq!(query(None, true, false), std::slice::from_ref(&tls));
    assert_eq!(query(Some(Tcp), true, false), [tls]);
}

#[test]
fn srv_goes_by_priority_and_then_weight() {
    let records = vec![
        srv(20, 0, "backup.example.com."),
        srv(10, 60, "big.example.com."),
        srv(10, 40, "small.example.com."),
    ];
    let order = |pick: u32| -> Vec<String> {
        order_srv(records.clone(), |max| pick.min(max))
            .into_iter()
            .map(|record| record.target)
            .collect()
    };
    let small_first = ["small.example.com", "big.example.com", "backup.example.com"];
    let big_first = ["big.example.com", "small.example.com", "backup.example.com"];
    assert_eq!(order(0), small_first);
    assert_eq!(order(40), small_first);
    assert_eq!(order(41), big_first);
    assert_eq!(order(100), big_first);

    let mut seed = 1u32;
    let mut first = BTreeMap::<String, u32>::new();
    for _ in 0..10_000 {
        let ordered = order_srv(records.clone(), |max| {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (seed >> 8) % (max + 1)
        });
        *first.entry(ordered[0].target.clone()).or_default() += 1;
    }
    assert!((5_500..6_500).contains(&first["big.example.com"]), "{first:?}");
}

#[test]
fn a_single_dot_means_no_service() {
    assert!(order_srv(vec![srv(0, 0, ".")], |_| 0).is_empty());
    assert!(order_srv(Vec::new(), |_| 0).is_empty());
}

#[test]
fn hops_without_srv_records() {
    let target = |uri: &str, len: usize| {
        celld_logic::sip::request_target(None, None, uri, None, len).unwrap()
    };
    let hops = |uri: &str, len: usize| {
        literal_hops(&target(uri, len)).map(|hops| {
            hops.iter()
                .map(|hop| format!("{}:{}", hop.transport.as_str(), hop.addr))
                .collect::<Vec<_>>()
        })
    };
    assert_eq!(hops("sip:bob@192.0.2.1", 0).unwrap(), ["udp:192.0.2.1:5060"]);
    assert_eq!(hops("sips:bob@[2001:db8::1]", 0).unwrap(), ["tls:[2001:db8::1]:5061"]);
    assert_eq!(
        hops("sip:bob@192.0.2.1:5070", 1301).unwrap(),
        ["tcp:192.0.2.1:5070", "udp:192.0.2.1:5070"]
    );
    assert_eq!(hops("sip:example.com", 0), None);

    let addresses: Vec<_> = (1..=20).map(|n| std::net::Ipv4Addr::new(192, 0, 2, n).into()).collect();
    let many = direct_hops(&target("sips:example.com", 0), &addresses);
    assert_eq!(many.len(), MAX_HOPS);
    assert_eq!(many[1].domain, "example.com");
}
