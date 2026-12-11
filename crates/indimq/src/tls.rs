//! TLS helpers (rustls).
//!
//! The key exchange is chosen once per process with [`set_key_exchange`]:
//!
//! * [`KeyExchange::Classic`] (default): X25519, P-256, P-384. Uses the `ring`
//!   backend, which needs no C toolchain when cross-compiling.
//! * [`KeyExchange::Hybrid`]: X25519MLKEM768 first, the classic groups as a
//!   fallback. ML-KEM-768 (FIPS 203) protects recorded traffic against a future
//!   quantum computer; X25519 keeps it at least as strong as today. Clients
//!   without ML-KEM still connect. Needs the `pq` feature (aws-lc-rs backend).
//! * [`KeyExchange::PqOnly`]: post-quantum groups only (X25519MLKEM768,
//!   SECP256R1MLKEM768, MLKEM768) and TLS 1.3 only. Clients without ML-KEM are
//!   refused.
//!
//! This covers the key exchange, the part a "harvest now, decrypt later"
//! attacker targets. Certificates keep their RSA or ECDSA signatures: ML-DSA
//! certificates are not yet supported by MQTT client libraries.

use std::{
    io,
    path::Path,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc,
    },
};

pub use rustls;
use rustls::{
    pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer},
    server::WebPkiClientVerifier,
    RootCertStore, ServerConfig,
};

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

pub fn load_certs(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_file_iter(path)
        .map_err(|e| invalid(format!("{}: {e}", path.display())))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| invalid(format!("{}: {e}", path.display())))?;
    if certs.is_empty() {
        return Err(invalid(format!("{}: no certificates found", path.display())));
    }
    Ok(certs)
}

pub fn load_key(path: &Path) -> io::Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(path).map_err(|e| invalid(format!("{}: no usable private key ({e})", path.display())))
}

/// Key exchange groups offered by every TLS endpoint of this process.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KeyExchange {
    /// X25519, P-256, P-384.
    #[default]
    Classic,
    /// X25519MLKEM768 preferred, classic groups as a fallback.
    Hybrid,
    /// Post-quantum and hybrid groups only, TLS 1.3 only.
    PqOnly,
}

impl KeyExchange {
    /// Name used in configuration files: `classic`, `hybrid`, `pq_only`.
    pub fn as_str(self) -> &'static str {
        match self {
            KeyExchange::Classic => "classic",
            KeyExchange::Hybrid => "hybrid",
            KeyExchange::PqOnly => "pq_only",
        }
    }
}

static KX: AtomicU8 = AtomicU8::new(0);

/// Whether this build can do post-quantum key exchange (the `pq` feature).
pub const PQ_AVAILABLE: bool = cfg!(feature = "pq");

/// Choose the key exchange for TLS configs built after this call. Call it once
/// at start, before building listeners. Fails for `Hybrid`/`PqOnly` in a build
/// without the `pq` feature.
pub fn set_key_exchange(k: KeyExchange) -> io::Result<()> {
    if k != KeyExchange::Classic && !PQ_AVAILABLE {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("key_exchange = \"{}\" needs a build with the `pq` feature (post-quantum key exchange)", k.as_str()),
        ));
    }
    KX.store(k as u8, Ordering::Relaxed);
    Ok(())
}

/// The key exchange in use.
pub fn key_exchange() -> KeyExchange {
    match KX.load(Ordering::Relaxed) {
        1 => KeyExchange::Hybrid,
        2 => KeyExchange::PqOnly,
        _ => KeyExchange::Classic,
    }
}

/// Crypto provider for `k`. Classic uses `ring`; post-quantum modes use aws-lc-rs.
pub fn provider_for(k: KeyExchange) -> Arc<rustls::crypto::CryptoProvider> {
    #[cfg(feature = "pq")]
    {
        use rustls::crypto::aws_lc_rs::{default_provider, kx_group as g};
        if k != KeyExchange::Classic {
            let mut p = default_provider();
            p.kx_groups = match k {
                KeyExchange::PqOnly => vec![g::X25519MLKEM768, g::SECP256R1MLKEM768, g::MLKEM768],
                _ => vec![g::X25519MLKEM768, g::X25519, g::SECP256R1, g::SECP384R1],
            };
            return Arc::new(p);
        }
    }
    let _ = k;
    #[allow(deprecated)] // ring: no C toolchain needed for cross builds
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Crypto provider for the configured key exchange (see [`set_key_exchange`]).
pub fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    provider_for(key_exchange())
}

/// Provider for connections to services IndiMQ does not control (webhooks,
/// bridges to other brokers): never stricter than hybrid, so `pq_only` on our
/// own listeners does not cut off a cloud API that lacks ML-KEM.
pub fn outbound_provider() -> Arc<rustls::crypto::CryptoProvider> {
    provider_for(match key_exchange() {
        KeyExchange::PqOnly => KeyExchange::Hybrid,
        k => k,
    })
}

static TLS13_ONLY: [&rustls::SupportedProtocolVersion; 1] = [&rustls::version::TLS13];

fn versions() -> &'static [&'static rustls::SupportedProtocolVersion] {
    if key_exchange() == KeyExchange::PqOnly {
        &TLS13_ONLY // ML-KEM exists only in TLS 1.3
    } else {
        rustls::DEFAULT_VERSIONS
    }
}

/// Build a server config from PEM files.
///
/// * `client_ca`: enable mutual TLS with client certificates signed by this CA.
/// * `require_client_cert`: reject clients without a certificate (otherwise
///   certificates are verified when presented but optional).
pub fn server_config(cert: &Path, key: &Path, client_ca: Option<&Path>, require_client_cert: bool) -> io::Result<Arc<ServerConfig>> {
    let certs = load_certs(cert)?;
    let key = load_key(key)?;
    let builder = ServerConfig::builder_with_provider(provider()).with_protocol_versions(versions()).map_err(|e| invalid(e.to_string()))?;
    let builder = match client_ca {
        Some(ca) => {
            let mut roots = RootCertStore::empty();
            for c in load_certs(ca)? {
                roots.add(c).map_err(|e| invalid(format!("client CA: {e}")))?;
            }
            let v = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider());
            let v = if require_client_cert { v } else { v.allow_unauthenticated() };
            builder.with_client_cert_verifier(v.build().map_err(|e| invalid(format!("client CA: {e}")))?)
        }
        None => builder.with_no_client_auth(),
    };
    let cfg = builder.with_single_cert(certs, key).map_err(|e| invalid(format!("certificate/key: {e}")))?;
    Ok(Arc::new(cfg))
}

/// Client config for mutual-TLS cluster links: trust `ca`, present `cert`/`key`.
pub fn client_config(ca: &Path, cert: &Path, key: &Path) -> io::Result<Arc<rustls::ClientConfig>> {
    let mut roots = RootCertStore::empty();
    for c in load_certs(ca)? {
        roots.add(c).map_err(|e| invalid(format!("cluster CA: {e}")))?;
    }
    let cfg = rustls::ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(versions())
        .map_err(|e| invalid(e.to_string()))?
        .with_root_certificates(roots)
        .with_client_auth_cert(load_certs(cert)?, load_key(key)?)
        .map_err(|e| invalid(format!("cluster cert/key: {e}")))?;
    Ok(Arc::new(cfg))
}
