use crate::config::Config;
use axum_server::tls_rustls::RustlsConfig;
use rustls::{
    ClientConfig, DigitallySignedStruct, SignatureScheme,
    client::{
        WebPkiServerVerifier,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    pki_types::{CertificateDer, ServerName, UnixTime},
};
use rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use std::{collections::BTreeMap, fs::File, io::BufReader, path::Path, sync::Arc, time::Duration};

pub struct Channels {
    pub public: Option<RustlsConfig>,
    pub peer: Option<RustlsConfig>,
    pub pg: Option<pgwire::tokio::TlsAcceptor>,
    pub client: PeerClients,
}
pub(crate) fn server(
    certificate: &Path,
    key: &Path,
    trust: Option<&Path>,
) -> anyhow::Result<ServerConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?;
    let builder = if let Some(ca) = trust {
        let mut roots = RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut BufReader::new(File::open(ca)?)) {
            roots.add(cert?)?
        }
        builder.with_client_cert_verifier(
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider).build()?,
        )
    } else {
        builder.with_no_client_auth()
    };
    let certs = rustls_pemfile::certs(&mut BufReader::new(File::open(certificate)?))
        .collect::<std::io::Result<Vec<_>>>()?;
    let private = rustls_pemfile::private_key(&mut BufReader::new(File::open(key)?))?
        .ok_or_else(|| anyhow::anyhow!("TLS key not found"))?;
    Ok(builder.with_single_cert(certs, private)?)
}

/// Keep separate connection pools per expected Raft member. Peers may
/// share a host and certificate authority, including during replacement.
#[derive(Clone)]
pub struct PeerClients(Arc<Pool>);

enum Pool {
    Loopback(reqwest::Client),
    Secure(BTreeMap<u64, reqwest::Client>),
}

impl PeerClients {
    pub(crate) fn for_node(&self, id: u64, local: bool) -> std::io::Result<&reqwest::Client> {
        match (self.0.as_ref(), local) {
            (Pool::Loopback(client), true) => Ok(client),
            (Pool::Secure(peers), false) => peers
                .get(&id)
                .ok_or_else(|| std::io::Error::other("no trusted certificate for target peer")),
            _ => Err(std::io::Error::other("peer transport profile mismatch")),
        }
    }
}

#[derive(Debug)]
struct Destination {
    verifier: Arc<WebPkiServerVerifier>,
    fingerprint: String,
}

impl ServerCertVerifier for Destination {
    fn verify_server_cert(
        &self,
        end: &CertificateDer<'_>,
        chain: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        // Preserve the full CA chain, time, usage and address checks.
        let verified = self
            .verifier
            .verify_server_cert(end, chain, name, ocsp, now)?;
        if crate::auth::token_hash(end.as_ref()) != self.fingerprint {
            return Err(rustls::Error::General("unexpected peer identity".into()));
        }
        Ok(verified)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        sig: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.verifier.verify_tls12_signature(message, cert, sig)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        sig: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.verifier.verify_tls13_signature(message, cert, sig)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.verifier.supported_verify_schemes()
    }
}

impl Channels {
    pub fn new(cfg: &Config) -> anyhow::Result<Self> {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let build_client = || {
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                // Opening a peer connection must not keep requests stuck on a
                // dead leader for longer than the minimum election timeout.
                .connect_timeout(Duration::from_millis(500))
                .tcp_nodelay(true)
        };
        if cfg.local() {
            return Ok(Self {
                public: None,
                peer: None,
                pg: None,
                client: PeerClients(Arc::new(Pool::Loopback(build_client().build()?))),
            });
        }
        let t = cfg
            .tls
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("TLS configuration required"))?;
        let mut peer = server(&t.peer_certificate, &t.peer_key, Some(&t.peer_ca))?;
        let leaf = rustls_pemfile::certs(&mut BufReader::new(File::open(&t.peer_certificate)?))
            .next()
            .transpose()?
            .ok_or_else(|| anyhow::anyhow!("missing peer certificate"))?;
        if t.peer_fingerprints.get(&cfg.node_id) != Some(&crate::auth::token_hash(leaf.as_ref())) {
            anyhow::bail!("peer certificate does not match configured node ID")
        }
        let mut public_ca = RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut BufReader::new(File::open(&t.ca)?)) {
            public_ca.add(cert?)?
        }
        if public_ca.is_empty() {
            anyhow::bail!("missing public CA")
        }
        let mut public = server(&t.certificate, &t.private_key, None)?;
        let mut pg = public.clone();
        pg.alpn_protocols = vec![b"postgresql".to_vec()];
        peer.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        public.alpn_protocols = peer.alpn_protocols.clone();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut peer_ca = RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut BufReader::new(File::open(&t.peer_ca)?)) {
            peer_ca.add(cert?)?;
        }
        let verifier =
            WebPkiServerVerifier::builder_with_provider(Arc::new(peer_ca), provider.clone())
                .build()?;
        let chain = rustls_pemfile::certs(&mut BufReader::new(File::open(&t.peer_certificate)?))
            .collect::<std::io::Result<Vec<_>>>()?;
        let key = rustls_pemfile::private_key(&mut BufReader::new(File::open(&t.peer_key)?))?
            .ok_or_else(|| anyhow::anyhow!("TLS peer key missing"))?;
        let mut clients = BTreeMap::new();
        for (&id, fingerprint) in &t.peer_fingerprints {
            let client = ClientConfig::builder_with_provider(provider.clone())
                .with_safe_default_protocol_versions()?
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(Destination {
                    verifier: verifier.clone(),
                    fingerprint: fingerprint.clone(),
                }))
                .with_client_auth_cert(chain.clone(), key.clone_key())?;
            clients.insert(
                id,
                build_client()
                    .https_only(true)
                    .use_preconfigured_tls(client)
                    .build()?,
            );
        }
        let client = PeerClients(Arc::new(Pool::Secure(clients)));
        Ok(Self {
            public: Some(RustlsConfig::from_config(Arc::new(public))),
            peer: Some(RustlsConfig::from_config(Arc::new(peer))),
            pg: Some(Arc::new(pg).into()),
            client,
        })
    }
}

/// A mutually authenticated peer certificate must belong to the claimed
/// source member. The marker is attached by the TLS acceptor, not a header.
#[derive(Clone)]
pub struct ClientCertificate(pub String);
#[derive(Clone)]
struct PeerAcceptor(axum_server::tls_rustls::RustlsAcceptor);

type PeerStream = tokio_rustls::server::TlsStream<tokio::net::TcpStream>;
impl axum_server::accept::Accept<tokio::net::TcpStream, axum::Router> for PeerAcceptor {
    type Service = axum::Router;
    type Stream = PeerStream;
    type Future =
        futures::future::BoxFuture<'static, std::io::Result<(Self::Stream, Self::Service)>>;
    fn accept(&self, stream: tokio::net::TcpStream, service: axum::Router) -> Self::Future {
        let accepted = self.0.accept(stream, service);
        Box::pin(async move {
            let (socket, router) = accepted.await?;
            let cert = socket
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|v| v.first())
                .ok_or_else(|| std::io::Error::other("missing peer credential"))?;
            let proof = ClientCertificate(crate::auth::token_hash(cert.as_ref()));
            Ok((socket, router.layer(axum::Extension(proof))))
        })
    }
}
pub async fn peers(
    listener: tokio::net::TcpListener,
    tls: Option<RustlsConfig>,
    router: axum::Router,
) -> std::io::Result<()> {
    if let Some(tls) = tls {
        let accept = PeerAcceptor(axum_server::tls_rustls::RustlsAcceptor::new(tls));
        axum_server::from_tcp(listener.into_std()?)?
            .acceptor(accept)
            .serve(router.into_make_service())
            .await
    } else {
        axum::serve(listener, router).await
    }
}
