// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Self-signed certificates for tests.

use super::SipCertificate;
use std::path::Path;

/// Write a certificate for `host` and its key as `NAME.crt` and `NAME.key`.
pub(super) fn write(dir: &Path, name: &str, host: &str) -> SipCertificate {
    let made = rcgen::generate_simple_self_signed([host.to_string()]).unwrap();
    let files = SipCertificate {
        cert: dir.join(format!("{name}.crt")),
        key: dir.join(format!("{name}.key")),
    };
    let fs = crate::asyncrt::fs();
    fs.write(&files.cert, made.cert.pem().as_bytes()).unwrap();
    fs.write(&files.key, made.signing_key.serialize_pem().as_bytes()).unwrap();
    files
}
