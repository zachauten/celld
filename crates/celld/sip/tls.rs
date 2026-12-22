// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! TLS for SIP: the certificate we show, and how we check the other side's.

use super::SipCertificate;
use anyhow::{Context, Result};
use rustls::crypto::{ring, CryptoProvider};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Duration;

const RELOAD_INTERVAL: Duration = Duration::from_secs(30);

impl SipCertificate {
    fn read(&self) -> Result<PemPair> {
        Ok(PemPair {
            cert: read_file(&self.cert)?,
            key: read_file(&self.key)?,
        })
    }
}

fn read_file(path: &Path) -> Result<Vec<u8>> {
    crate::asyncrt::fs()
        .read(path)
        .with_context(|| format!("read {}", path.display()))
}

#[derive(PartialEq, Eq)]
struct PemPair {
    cert: Vec<u8>,
    key: Vec<u8>,
}

impl PemPair {
    fn parse(&self) -> Result<Arc<CertifiedKey>> {
        let chain = certificates(&self.cert).context("read the SIP TLS certificate")?;
        let key = PrivateKeyDer::from_pem_slice(&self.key)
            .map_err(|err| anyhow::anyhow!("read the SIP TLS private key: {err}"))?;
        let certified = CertifiedKey::from_der(chain, key, &ring::default_provider())
            .context("the SIP TLS certificate and private key do not work together")?;
        Ok(Arc::new(certified))
    }
}

fn certificates(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let chain = CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| anyhow::anyhow!("invalid PEM: {err}"))?;
    anyhow::ensure!(!chain.is_empty(), "the file holds no certificate");
    Ok(chain)
}

/// Hands out the certificate that was loaded last.
#[derive(Debug)]
struct CurrentCertificate(RwLock<Arc<CertifiedKey>>);

impl ResolvesServerCert for CurrentCertificate {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.0.read().unwrap().clone())
    }
}

/// Watches the certificate files, so that a renewal needs no restart.
struct Reloader {
    files: SipCertificate,
    loaded: PemPair,
    current: Arc<CurrentCertificate>,
}

impl Reloader {
    /// Take up changed files. Returns whether there were any. An error leaves the
    /// old certificate in use: the files may be only half written.
    fn reload(&mut self) -> Result<bool> {
        let pair = self.files.read()?;
        if pair == self.loaded {
            return Ok(false);
        }
        *self.current.0.write().unwrap() = pair.parse()?;
        self.loaded = pair;
        Ok(true)
    }
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(ring::default_provider())
}

fn load(files: SipCertificate) -> Result<(tokio_rustls::TlsAcceptor, Reloader)> {
    let loaded = files.read()?;
    let current = Arc::new(CurrentCertificate(RwLock::new(loaded.parse()?)));
    let config = rustls::ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_cert_resolver(current.clone());
    let reloader = Reloader {
        files,
        loaded,
        current,
    };
    Ok((Arc::new(config).into(), reloader))
}

/// The server side of TLS, with a task that keeps its certificate current.
pub(super) fn acceptor(files: SipCertificate) -> Result<tokio_rustls::TlsAcceptor> {
    let (acceptor, mut reloader) = load(files)?;
    crate::asyncrt::spawn(async move {
        loop {
            crate::asyncrt::sleep(RELOAD_INTERVAL).await;
            // The listener holds the other reference. Without it, nobody is served.
            if Arc::strong_count(&reloader.current) == 1 {
                break;
            }
            match reloader.reload() {
                Ok(true) => tracing::info!("loaded a new SIP TLS certificate"),
                Ok(false) => {}
                Err(err) => {
                    let error = format!("{err:#}");
                    tracing::warn!(error, "cannot load the SIP TLS certificate; the old one stays");
                }
            }
        }
    })
    .detach();
    Ok(acceptor)
}

/// The client side of TLS. It trusts Mozilla's roots and the certificates in
/// `extra_ca`, a PEM file.
pub(super) fn connector(extra_ca: Option<&Path>) -> Result<tokio_rustls::TlsConnector> {
    let mut roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    if let Some(path) = extra_ca {
        for certificate in certificates(&read_file(path)?)? {
            roots
                .add(certificate)
                .with_context(|| format!("trust the certificates in {}", path.display()))?;
        }
    }
    let config = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config).into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sip::test_certs;

    #[test]
    fn a_new_certificate_is_taken_up_and_a_broken_one_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let files = test_certs::write(dir.path(), "a", "first.test");
        let (_acceptor, mut reloader) = load(files.clone()).unwrap();
        let shown = |reloader: &Reloader| reloader.current.0.read().unwrap().cert[0].clone();
        let first = shown(&reloader);
        assert!(!reloader.reload().unwrap(), "nothing changed");

        // A renewal that has replaced one of the two files so far.
        let second = test_certs::write(dir.path(), "b", "second.test");
        let fs = crate::asyncrt::fs();
        fs.write(&files.cert, &fs.read(&second.cert).unwrap()).unwrap();
        assert!(reloader.reload().is_err());
        assert_eq!(shown(&reloader), first);

        fs.write(&files.key, &fs.read(&second.key).unwrap()).unwrap();
        assert!(reloader.reload().unwrap());
        assert_ne!(shown(&reloader), first);
    }
}
