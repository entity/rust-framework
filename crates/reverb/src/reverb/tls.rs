//! Serving connections over TLS, as `wss://` and `https://`.

use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::serve::Listener;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::{ParsedCertificate, WebPkiClientVerifier};
use rustls::{RootCertStore, ServerConfig};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

use crate::config::reverb::{Tls, TlsVersion};

/// How long a connection may take to finish its TLS handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How many connections that finished their handshake may wait for the server to accept them.
const BACKLOG: usize = 1024;

/// The certificate the server serves, and how it serves it.
#[derive(Debug)]
pub(super) struct Certified {
    pub(super) config: Arc<ServerConfig>,
    /// The server's own certificate, which comes first in its file.
    certificate: CertificateDer<'static>,
}

impl Certified {
    /// Whether the certificate names `hostname`, so a browser that connects to that hostname
    /// accepts it.
    ///
    /// A name written as a URL writes it, such as `[::1]` or `reverb.example.com.`, is the name
    /// without its brackets or its last dot. A name that no certificate could cover isn't for
    /// this check to complain about.
    pub(super) fn covers(&self, hostname: &str) -> bool {
        let hostname = hostname
            .strip_prefix('[')
            .and_then(|address| address.strip_suffix(']'))
            .unwrap_or(hostname);
        let hostname = hostname.strip_suffix('.').unwrap_or(hostname);
        let Ok(name) = ServerName::try_from(hostname) else {
            return true;
        };

        ParsedCertificate::try_from(&self.certificate)
            .is_ok_and(|certificate| rustls::client::verify_server_name(&certificate, &name).is_ok())
    }
}

/// Reads the certificate chain and private key that `tls` names, and the certificate authorities
/// whose certificates it asks connections for, resolving relative paths against `base`.
pub(super) fn config(tls: &Tls, base: &Path) -> crate::Result<Certified> {
    use crate::ErrorContext as _;

    crate::tls::install_crypto_provider();
    let certificate = base.join(&tls.certificate);
    let chain = CertificateDer::pem_file_iter(&certificate)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .with_context(|| format!("failed to read the TLS certificate `{}`", certificate.display()))?;
    let Some(own) = chain.first().cloned() else {
        return Err(crate::Error::msg(format!(
            "`{}` holds no TLS certificate",
            certificate.display()
        )));
    };
    let key = match &tls.key {
        Some(key) => {
            let key = base.join(key);
            PrivateKeyDer::from_pem_file(&key)
                .with_context(|| format!("failed to read the TLS private key `{}`", key.display()))?
        }
        None => PrivateKeyDer::from_pem_file(&certificate).with_context(|| {
            format!(
                "`{}` holds no private key; set `REVERB_SERVER_TLS_KEY` to the key's file",
                certificate.display()
            )
        })?,
    };

    let builder = match tls.min_version {
        TlsVersion::V1_2 => ServerConfig::builder(),
        TlsVersion::V1_3 => ServerConfig::builder_with_protocol_versions(&[&rustls::version::TLS13]),
    };
    let builder = match &tls.client_ca {
        Some(authorities) => {
            let authorities = base.join(authorities);
            let read = CertificateDer::pem_file_iter(&authorities)
                .and_then(Iterator::collect::<Result<Vec<_>, _>>)
                .with_context(|| {
                    format!(
                        "failed to read the TLS certificate authorities `{}`",
                        authorities.display()
                    )
                })?;
            let mut roots = RootCertStore::empty();
            for authority in read {
                roots
                    .add(authority)
                    .with_context(|| format!("`{}` holds a certificate that can't be read", authorities.display()))?;
            }
            let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .with_context(|| format!("`{}` holds no certificate authority", authorities.display()))?;

            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let mut config = builder
        .with_single_cert(chain, key)
        .context("the TLS certificate and private key don't belong together")?;
    // Browsers open WebSockets over HTTP/1.1...
    config.alpn_protocols = vec![b"http/1.1".to_vec()];

    Ok(Certified {
        config: Arc::new(config),
        certificate: own,
    })
}

/// Accepts TCP connections and finishes each one's TLS handshake in its own task, so a slow
/// handshake never holds up the next connection.
pub(super) struct TlsListener {
    accepted: mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    local: SocketAddr,
}

impl TlsListener {
    pub(super) fn new(mut listener: TcpListener, config: Arc<ServerConfig>) -> io::Result<Self> {
        let local = listener.local_addr()?;
        let acceptor = TlsAcceptor::from(config);
        let (sender, accepted) = mpsc::channel(BACKLOG);
        tokio::spawn(async move {
            loop {
                // Stop listening once the server stops accepting...
                let (stream, address) = tokio::select! {
                    () = sender.closed() => return,
                    accepted = Listener::accept(&mut listener) => accepted,
                };
                let _ = stream.set_nodelay(true);
                let acceptor = acceptor.clone();
                let sender = sender.clone();
                tokio::spawn(async move {
                    if let Ok(Ok(stream)) = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                        let _ = sender.send((stream, address)).await;
                    }
                });
            }
        });

        Ok(Self { accepted, local })
    }
}

impl Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        self.accepted
            .recv()
            .await
            .expect("the accepting task runs until the listener drops")
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CERTIFICATE: &str = include_str!("testdata/localhost.pem");
    const KEY: &str = include_str!("testdata/localhost-key.pem");

    #[test]
    fn reads_the_key_from_its_own_file_or_the_certificates() {
        let directory = std::env::temp_dir().join(format!("reverb-tls-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("localhost.pem"), CERTIFICATE).unwrap();
        std::fs::write(directory.join("localhost-key.pem"), KEY).unwrap();
        std::fs::write(directory.join("combined.pem"), format!("{CERTIFICATE}{KEY}")).unwrap();
        let tls = |certificate: &str, key: Option<&str>| {
            let mut tls = Tls::new(certificate);
            tls.key = key.map(Into::into);

            tls
        };

        assert!(config(&tls("localhost.pem", Some("localhost-key.pem")), &directory).is_ok());
        assert!(config(&tls("combined.pem", None), &directory).is_ok());
        let error = config(&tls("localhost.pem", None), &directory).unwrap_err().to_string();
        assert!(error.contains("set `REVERB_SERVER_TLS_KEY`"), "{error}");
        let error = config(&tls("missing.pem", None), &directory).unwrap_err().to_string();
        assert!(error.contains("failed to read the TLS certificate"), "{error}");

        // The file of certificate authorities has to hold at least one...
        let asking = |authorities: &str| {
            let mut tls = tls("combined.pem", None);
            tls.client_ca = Some(authorities.into());

            tls
        };
        std::fs::write(directory.join("ca.pem"), include_str!("testdata/ca.pem")).unwrap();
        assert!(config(&asking("ca.pem"), &directory).is_ok());
        let error = config(&asking("localhost-key.pem"), &directory)
            .unwrap_err()
            .to_string();
        assert!(error.contains("holds no certificate authority"), "{error}");
        let error = config(&asking("missing.pem"), &directory).unwrap_err().to_string();
        assert!(
            error.contains("failed to read the TLS certificate authorities"),
            "{error}"
        );

        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn knows_the_hostnames_its_certificate_covers() {
        let mut tls = Tls::new("src/reverb/testdata/localhost.pem");
        tls.key = Some("src/reverb/testdata/localhost-key.pem".into());
        let certified = config(&tls, Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap();

        assert!(certified.covers("localhost"));
        assert!(certified.covers("127.0.0.1"));
        assert!(!certified.covers("ws.example.com"));
        assert!(!certified.covers("::1"));
        // A name as a URL writes it is the name without its brackets or its last dot...
        assert!(certified.covers("localhost."));
        assert!(!certified.covers("ws.example.com."));
        assert!(!certified.covers("[::1]"));
        assert!(!certified.covers("[2001:db8::1]"));
        // and a name no certificate could cover isn't this check's to warn about...
        assert!(certified.covers("not a hostname"));
    }
}
