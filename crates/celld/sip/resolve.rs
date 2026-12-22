// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! DNS lookups for outbound requests. `celld_logic::sip_dns` decides what to ask
//! for and in what order to try the answers.

use anyhow::{Context, Result};
use celld_logic::sip::{Hop, RequestTarget, SipTransport};
use celld_logic::sip_dns::{self, Naptr, Srv, SrvQuery, MAX_HOPS};
use futures_util::future::join_all;
use hickory_resolver::config::{ConnectionConfig, NameServerConfig, ResolverConfig};
use hickory_resolver::net::runtime::TokioRuntimeProvider;
use hickory_resolver::proto::rr::{RData, RecordType};
use hickory_resolver::TokioResolver;
use rand::RngCore;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

const DNS_TIMEOUT: Duration = Duration::from_secs(2);

pub(super) struct SipResolver {
    /// Asks for NAPTR and SRV records. `None` when the system names no DNS server.
    dns: Option<TokioResolver>,
}

impl SipResolver {
    /// Use `server`, or else the DNS servers that the system is set up with.
    pub(super) fn new(server: Option<SocketAddr>) -> Self {
        let builder = match server {
            Some(server) => {
                let mut connection = ConnectionConfig::udp();
                connection.port = server.port();
                let name_server = NameServerConfig::new(server.ip(), true, vec![connection]);
                Ok(TokioResolver::builder_with_config(
                    ResolverConfig::from_parts(None, Vec::new(), vec![name_server]),
                    TokioRuntimeProvider::default(),
                ))
            }
            None => TokioResolver::builder_tokio(),
        };
        let dns = builder.and_then(|mut builder| {
            let options = builder.options_mut();
            options.timeout = DNS_TIMEOUT;
            options.attempts = 1;
            builder.build()
        });
        if let Err(err) = &dns {
            tracing::warn!(%err, "no DNS server found; SIP requests will not use SRV records");
        }
        Self { dns: dns.ok() }
    }

    /// Every way to reach `target`, best first. Never empty.
    pub(super) async fn hops(&self, target: &RequestTarget) -> Result<Vec<Hop>> {
        if let Some(hops) = sip_dns::literal_hops(target) {
            return Ok(hops);
        }
        // RFC 3263 §4.2: a port in the URI rules SRV out.
        if target.port.is_none() {
            if let Some(hops) = self.srv_hops(target).await? {
                return Ok(hops);
            }
        }
        let addresses = addresses(&target.host).await?;
        Ok(sip_dns::direct_hops(target, &addresses))
    }

    /// The hops that SRV records name, or `None` when the domain has no records.
    async fn srv_hops(&self, target: &RequestTarget) -> Result<Option<Vec<Hop>>> {
        let domain = target.host.trim_end_matches('.');
        // A name such as `localhost` or `carrier` is not a domain with services.
        let Some(dns) = self.dns.as_ref().filter(|_| domain.contains('.')) else {
            return Ok(None);
        };
        let mut queries = Vec::new();
        if target.transport.is_none() {
            let records = lookup(dns, domain, RecordType::NAPTR, |data| match data {
                RData::NAPTR(naptr) => Some(Naptr {
                    order: naptr.order,
                    preference: naptr.preference,
                    flags: String::from_utf8_lossy(&naptr.flags).into_owned(),
                    service: String::from_utf8_lossy(&naptr.services).into_owned(),
                    replacement: naptr.replacement.to_ascii(),
                }),
                _ => None,
            })
            .await;
            queries = sip_dns::srv_queries_from_naptr(&records, false);
        }
        if queries.is_empty() {
            let secure = target.transport == Some(SipTransport::Tls);
            queries =
                sip_dns::default_srv_queries(domain, target.transport, secure, target.large);
        }
        let answers = join_all(queries.iter().map(|SrvQuery { name, .. }| {
            lookup(dns, name, RecordType::SRV, |data| match data {
                RData::SRV(srv) => Some(Srv {
                    priority: srv.priority,
                    weight: srv.weight,
                    port: srv.port,
                    target: srv.target.to_ascii(),
                }),
                _ => None,
            })
        }))
        .await;
        if answers.iter().all(Vec::is_empty) {
            return Ok(None);
        }

        let mut servers = Vec::new();
        for (query, records) in queries.iter().zip(answers) {
            let ordered = sip_dns::order_srv(records, |max| {
                let draw = u64::from(crate::asyncrt::rng("sip.srv").next_u32());
                ((draw * (u64::from(max) + 1)) >> 32) as u32
            });
            servers.extend(ordered.into_iter().map(|server| (query.transport, server)));
        }
        anyhow::ensure!(!servers.is_empty(), "{domain} has no SIP service");
        if target.large {
            servers.sort_by_key(|(transport, _)| !transport.is_reliable());
        }
        servers.truncate(MAX_HOPS);
        let found = join_all(servers.iter().map(|(_, server)| addresses(&server.target))).await;
        let mut hops: Vec<Hop> = Vec::new();
        let mut last_error = None;
        for ((transport, server), addresses) in servers.iter().zip(found) {
            match addresses {
                Ok(addresses) => hops.extend(addresses.into_iter().map(|ip| Hop {
                    addr: SocketAddr::new(ip, server.port),
                    transport: *transport,
                    // DNS answers can be forged, so TLS checks the name that the
                    // application asked for (RFC 5922 §4).
                    domain: target.host.clone(),
                    flow: None,
                })),
                Err(err) => last_error = Some(err),
            }
        }
        hops.truncate(MAX_HOPS);
        match last_error.filter(|_| hops.is_empty()) {
            Some(err) => Err(err),
            None => Ok(Some(hops)),
        }
    }
}

/// Records of one kind. A failed lookup counts as no records, because the
/// addresses of the domain itself may still work.
async fn lookup<T>(
    dns: &TokioResolver,
    name: &str,
    kind: RecordType,
    read: impl Fn(&RData) -> Option<T>,
) -> Vec<T> {
    // The final dot keeps the system's search domains out of it.
    match dns.lookup(format!("{name}."), kind).await {
        Ok(found) => found.answers().iter().filter_map(|record| read(&record.data)).collect(),
        Err(err) => {
            tracing::debug!(name, ?kind, %err, "no DNS records");
            Vec::new()
        }
    }
}

async fn addresses(host: &str) -> Result<Vec<IpAddr>> {
    let found: Vec<IpAddr> = tokio::net::lookup_host((host, 0))
        .await
        .with_context(|| format!("resolve SIP host {host:?}"))?
        .map(|address| address.ip())
        .collect();
    anyhow::ensure!(!found.is_empty(), "SIP host {host:?} has no address");
    Ok(found)
}
