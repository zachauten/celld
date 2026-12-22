// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Settings of the SIP service.

use super::SipFleet;
use crate::env_vars;
use anyhow::{anyhow, Result};
use celld_logic::sip;
use celld_logic::sip_admission::{AdmissionConfig, Cidr};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

/// The address peers are told to use, when it is not the one a socket is bound to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SipAdvertise {
    /// A DNS name or an IP address, with brackets around IPv6.
    pub(super) host: String,
    port: Option<u16>,
}

impl std::str::FromStr for SipAdvertise {
    type Err = anyhow::Error;

    /// Accepts `HOST` or `HOST:PORT`, with brackets around an IPv6 address.
    fn from_str(value: &str) -> Result<Self> {
        let value = value.trim();
        let invalid = || anyhow!("invalid SIP advertise address {value:?}: expected HOST[:PORT]");
        if let Ok(address) = value.parse::<SocketAddr>() {
            anyhow::ensure!(
                !address.ip().is_unspecified() && address.port() != 0,
                "SIP advertise address {value:?} is not reachable by a peer"
            );
            let host = match address.ip() {
                IpAddr::V4(ip) => ip.to_string(),
                IpAddr::V6(ip) => format!("[{ip}]"),
            };
            return Ok(Self {
                host,
                port: Some(address.port()),
            });
        }
        if let Ok(ip) = value.trim_matches(['[', ']']).parse::<IpAddr>() {
            return SocketAddr::new(ip, 5060).to_string().parse().map(|with_port: Self| Self {
                port: None,
                ..with_port
            });
        }
        let (host, port) = match value.split_once(':') {
            Some((host, port)) => (host, Some(port.parse().map_err(|_| invalid())?)),
            None => (value, None),
        };
        anyhow::ensure!(crate::startup::is_dns_name(host) && port != Some(0), invalid());
        Ok(Self {
            host: host.to_string(),
            port,
        })
    }
}

impl SipAdvertise {
    pub(super) fn ip(&self) -> Option<IpAddr> {
        self.host.trim_matches(['[', ']']).parse().ok()
    }

    pub(super) fn host_port(&self, bound_port: u16) -> String {
        format!("{}:{}", self.host, self.port.unwrap_or(bound_port))
    }
}

/// PEM files with the certificate chain and the private key of the TLS listener.
#[derive(Clone, Debug)]
pub struct SipCertificate {
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// Settings of the SIP service.
#[derive(Clone, Debug)]
pub struct SipConfig {
    pub advertise: Option<SipAdvertise>,
    /// How long an inbound INVITE may go without a final response.
    pub max_ring_ms: u64,
    /// How long a node that stops waits for its calls. `None` when nobody decided.
    pub drain_max_ms: Option<u64>,
    pub admission: AdmissionConfig,
    /// What the TLS listener shows. Required when there is one.
    pub certificate: Option<SipCertificate>,
    /// A PEM file with certificates to trust for outbound TLS, besides the public ones.
    pub extra_ca: Option<PathBuf>,
    /// The DNS server for NAPTR and SRV records, in place of the system's.
    pub dns_server: Option<SocketAddr>,
    /// `None` for a node on its own.
    pub fleet: Option<SipFleet>,
}

impl Default for SipConfig {
    fn default() -> Self {
        Self {
            advertise: None,
            max_ring_ms: sip::DEFAULT_MAX_RING_MS,
            drain_max_ms: None,
            admission: AdmissionConfig::default(),
            certificate: None,
            extra_ca: None,
            dns_server: None,
            fleet: None,
        }
    }
}

impl SipConfig {
    /// Read every `CELLD_SIP_*` variable except those that name a listener.
    pub fn from_env() -> Result<Self> {
        let defaults = AdmissionConfig::default();
        let source_rate = env_vars::positive_or("CELLD_SIP_SOURCE_RATE", defaults.source_rate)?;
        Ok(Self {
            advertise: env_vars::value("CELLD_SIP_ADVERTISE_ADDR")?
                .map(|value| value.parse())
                .transpose()?,
            max_ring_ms: 1_000
                * env_vars::positive_or("CELLD_SIP_MAX_RING_S", sip::DEFAULT_MAX_RING_MS / 1_000)?,
            drain_max_ms: env_vars::optional::<u64>("CELLD_SIP_DRAIN_MAX_S")?
                .map(|seconds| seconds.saturating_mul(1_000)),
            admission: AdmissionConfig {
                allow: networks("CELLD_SIP_ALLOW")?,
                deny: networks("CELLD_SIP_DENY")?,
                trusted: networks("CELLD_SIP_TRUSTED")?,
                source_rate,
                source_burst: source_rate.saturating_mul(2),
                max_transactions: env_vars::positive_or(
                    "CELLD_SIP_MAX_TRANSACTIONS",
                    defaults.max_transactions,
                )?,
                max_dispatches: env_vars::positive_or(
                    "CELLD_SIP_MAX_DISPATCHES",
                    defaults.max_dispatches,
                )?,
                max_connections: env_vars::positive_or(
                    "CELLD_SIP_MAX_CONNECTIONS",
                    defaults.max_connections,
                )?,
                max_connections_per_source: env_vars::positive_or(
                    "CELLD_SIP_MAX_CONNECTIONS_PER_IP",
                    defaults.max_connections_per_source,
                )?,
                ..defaults
            },
            certificate: certificate(
                env_vars::value("CELLD_SIP_TLS_ADDR")?.is_some(),
                env_vars::value("CELLD_SIP_TLS_CERT")?,
                env_vars::value("CELLD_SIP_TLS_KEY")?,
            )?,
            extra_ca: env_vars::value("CELLD_SIP_TLS_CA")?.map(PathBuf::from),
            dns_server: None,
            fleet: None,
        })
    }
}

fn networks(name: &str) -> Result<Vec<Cidr>> {
    let value = env_vars::value(name)?.unwrap_or_default();
    Cidr::parse_list(&value).map_err(|err| anyhow!("{name}: {err}"))
}

/// The three TLS listener settings only make sense together.
fn certificate(
    listens: bool,
    cert: Option<String>,
    key: Option<String>,
) -> Result<Option<SipCertificate>> {
    match (listens, cert, key) {
        (false, None, None) => Ok(None),
        (true, Some(cert), Some(key)) => Ok(Some(SipCertificate {
            cert: cert.into(),
            key: key.into(),
        })),
        _ => Err(anyhow!(
            "SIP over TLS needs CELLD_SIP_TLS_ADDR, CELLD_SIP_TLS_CERT and CELLD_SIP_TLS_KEY together"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tls_listener_and_its_certificate_are_set_together() {
        let set = |listens, cert: Option<&str>, key: Option<&str>| {
            certificate(listens, cert.map(str::to_string), key.map(str::to_string))
        };
        assert!(set(false, None, None).unwrap().is_none());
        assert!(set(true, Some("c.pem"), Some("k.pem")).unwrap().is_some());
        assert!(set(true, Some("c.pem"), None).is_err());
        assert!(set(true, None, None).is_err());
        assert!(set(false, Some("c.pem"), Some("k.pem")).is_err());
    }
}
