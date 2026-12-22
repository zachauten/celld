// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Which DNS records to ask for, and in what order to try the answers
//! (RFC 3263 and RFC 2782).
//!
//! Zero I/O and no randomness: the caller looks records up and passes in a
//! random number for the weighted choice.

use crate::sip::{Hop, RequestTarget, SipTransport};
use std::net::{IpAddr, SocketAddr};

/// One NAPTR record, reduced to what RFC 3263 uses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Naptr {
    pub order: u16,
    pub preference: u16,
    pub flags: String,
    pub service: String,
    pub replacement: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Srv {
    pub priority: u16,
    pub weight: u16,
    pub port: u16,
    pub target: String,
}

/// An SRV name to look up, and the transport that its answers speak.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SrvQuery {
    pub transport: SipTransport,
    pub name: String,
}

/// The SRV names that a domain's NAPTR records point to, best first.
///
/// `secure` is for a `sips:` URI, which may only use TLS (RFC 3263 §4.1).
pub fn srv_queries_from_naptr(records: &[Naptr], secure: bool) -> Vec<SrvQuery> {
    let mut usable: Vec<_> = records
        .iter()
        .filter(|record| record.flags.eq_ignore_ascii_case("s"))
        .filter_map(|record| {
            let transport = match record.service.to_ascii_uppercase().as_str() {
                "SIP+D2U" => SipTransport::Udp,
                "SIP+D2T" => SipTransport::Tcp,
                "SIPS+D2T" => SipTransport::Tls,
                _ => return None,
            };
            let name = record.replacement.trim_end_matches('.').to_string();
            (!name.is_empty() && (!secure || transport == SipTransport::Tls))
                .then_some((record.order, record.preference, SrvQuery { transport, name }))
        })
        .collect();
    usable.sort_by_key(|(order, preference, _)| (*order, *preference));
    usable.into_iter().map(|(_, _, query)| query).collect()
}

/// The SRV names to try when the transport is known or NAPTR gave nothing.
///
/// `large` puts TCP first, because the request is too long for UDP. TLS is never
/// a guess: a domain asks for it with NAPTR, or the URI does.
pub fn default_srv_queries(
    domain: &str,
    transport: Option<SipTransport>,
    secure: bool,
    large: bool,
) -> Vec<SrvQuery> {
    use SipTransport::{Tcp, Tls, Udp};
    let transports: &[SipTransport] = match transport {
        _ if secure => &[Tls],
        Some(Udp) => &[Udp],
        Some(Tcp) => &[Tcp],
        Some(Tls) => &[Tls],
        None if large => &[Tcp, Udp],
        None => &[Udp, Tcp],
    };
    let domain = domain.trim_end_matches('.');
    transports
        .iter()
        .map(|&transport| SrvQuery {
            transport,
            name: match transport {
                Udp => format!("_sip._udp.{domain}"),
                Tcp => format!("_sip._tcp.{domain}"),
                Tls => format!("_sips._tcp.{domain}"),
            },
        })
        .collect()
}

/// Order SRV records: by priority, and at random by weight within one priority.
///
/// `random` gets a bound and returns a number from 0 up to and including it.
/// The result is empty when the domain says it has no such service, which it
/// does with a single record for the target `.`.
pub fn order_srv(records: Vec<Srv>, mut random: impl FnMut(u32) -> u32) -> Vec<Srv> {
    let mut waiting: Vec<_> = records
        .into_iter()
        .map(|record| Srv {
            target: record.target.trim_end_matches('.').to_string(),
            ..record
        })
        .filter(|record| !record.target.is_empty() && record.port != 0)
        .collect();
    // RFC 2782: a weight of 0 goes first, so that it has a small chance.
    waiting.sort_by_key(|record| (record.priority, record.weight));
    let mut ordered = Vec::with_capacity(waiting.len());
    while let Some(first) = waiting.first() {
        let priority = first.priority;
        let peers = waiting.iter().take_while(|r| r.priority == priority).count();
        let total = waiting[..peers].iter().map(|r| u32::from(r.weight)).sum();
        let chosen = random(total).min(total);
        let mut running = 0;
        let at = waiting[..peers]
            .iter()
            .position(|record| {
                running += u32::from(record.weight);
                running >= chosen
            })
            .unwrap_or(0);
        ordered.push(waiting.remove(at));
    }
    ordered
}

/// The most addresses to try for one request.
pub const MAX_HOPS: usize = 8;

/// The transports to use when DNS does not name one, best first. A long request
/// falls back to UDP when the server does not accept TCP.
fn transports(target: &RequestTarget) -> &'static [SipTransport] {
    use SipTransport::{Tcp, Tls, Udp};
    match target.transport {
        Some(Udp) => &[Udp],
        Some(Tcp) => &[Tcp],
        Some(Tls) => &[Tls],
        None if target.large => &[Tcp, Udp],
        None => &[Udp],
    }
}

/// Every way to reach `target` at these addresses, without SRV records.
pub fn direct_hops(target: &RequestTarget, addresses: &[IpAddr]) -> Vec<Hop> {
    transports(target)
        .iter()
        .flat_map(|&transport| {
            let port = target.port.unwrap_or(transport.default_port());
            addresses.iter().map(move |&ip| Hop {
                addr: SocketAddr::new(ip, port),
                transport,
                domain: target.host.clone(),
                flow: None,
            })
        })
        .take(MAX_HOPS)
        .collect()
}

/// The hops of a target that needs no DNS lookup, because its host is an address.
pub fn literal_hops(target: &RequestTarget) -> Option<Vec<Hop>> {
    let ip = target.host.parse().ok()?;
    Some(direct_hops(target, &[ip]))
}
