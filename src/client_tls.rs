//! Client-facing TLS termination.
//!
//! The proxy can terminate TLS from PostgreSQL clients: it answers the
//! `SSLRequest` with `S`, runs a rustls **server** handshake over the TCP
//! socket, and then speaks the wire protocol over the encrypted stream.
//! Optionally it requires and verifies a client certificate (mTLS).
//!
//! Backend connections stay plain `TcpStream` (or use the separate backend
//! TLS in `backend::tls`); this module is only about the client side.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::server::TlsStream;
use tokio_rustls::TlsAcceptor;

use crate::config::TlsConfig;

/// A client connection that may or may not be TLS-wrapped. Implements
/// `AsyncRead`/`AsyncWrite` by delegating to the active variant, so the
/// whole session loop can be written against one stream type regardless of
/// whether the client negotiated TLS.
pub enum ClientStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl ClientStream {
    /// True when the client stream completed a TLS handshake.
    pub fn is_tls(&self) -> bool {
        matches!(self, ClientStream::Tls(_))
    }

    /// Write all of `buf` and hand it to the network.
    ///
    /// A TLS stream reports a write as done once rustls holds it, also when
    /// the socket took only part of it, and sends the rest when the stream is
    /// used again. Without the flush the end of a large response would wait
    /// in the proxy while the client waits for it. This method is chosen over
    /// [`AsyncWriteExt::write_all`] wherever the type is known; code that is
    /// generic over the stream has to flush.
    pub(crate) async fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match self {
            ClientStream::Plain(s) => s.write_all(buf).await,
            ClientStream::Tls(s) => {
                s.write_all(buf).await?;
                s.flush().await
            }
        }
    }

    /// Write multiple slices in order: uses `writev` on plaintext TCP and
    /// coalesced single-record write + flush on TLS.
    pub(crate) async fn write_all_slices(&mut self, slices: &[&[u8]]) -> std::io::Result<()> {
        crate::server::vectored_io::write_all_slices(self, slices).await
    }

    /// The peer certificate subject (DER-encoded leaf), if the client
    /// presented one during an mTLS handshake. Used for identity mapping.
    pub fn peer_cert_present(&self) -> bool {
        self.peer_leaf_certificate().is_some()
    }

    /// The DER-encoded leaf certificate rustls verified during the mTLS
    /// handshake (`[tls] require_client_cert = true`), or `None` on a
    /// plaintext stream or a TLS stream without client authentication.
    pub fn peer_leaf_certificate(&self) -> Option<&[u8]> {
        match self {
            ClientStream::Plain(_) => None,
            ClientStream::Tls(s) => s
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .map(|c| c.as_ref()),
        }
    }
}

impl AsyncRead for ClientStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClientStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            ClientStream::Tls(s) => {
                let s = s.as_mut();
                // The peer may be waiting for what is still in rustls before
                // it sends anything. An error shows again at the next write;
                // what the peer sent before it is still read.
                if s.get_ref().1.wants_write() {
                    let _ = Pin::new(&mut *s).poll_flush(cx);
                }
                Pin::new(s).poll_read(cx, buf)
            }
        }
    }
}

impl AsyncWrite for ClientStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            ClientStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            ClientStream::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClientStream::Plain(s) => Pin::new(s).poll_flush(cx),
            ClientStream::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            ClientStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            ClientStream::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            ClientStream::Plain(s) => Pin::new(s).poll_write_vectored(cx, bufs),
            ClientStream::Tls(s) => Pin::new(s.as_mut()).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            ClientStream::Plain(s) => s.is_write_vectored(),
            ClientStream::Tls(s) => s.is_write_vectored(),
        }
    }
}

/// Build a `TlsAcceptor` from the proxy's `[tls]` config: load the server
/// certificate chain + private key (PEM), and — when `require_client_cert`
/// is set — a client-certificate verifier rooted at `ca_path` (mTLS).
pub fn build_tls_acceptor(tls: &TlsConfig) -> Result<TlsAcceptor, String> {
    use rustls::pki_types::pem::{self, PemObject};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};

    let cert_chain: Vec<CertificateDer<'static>> = {
        let data = std::fs::read(&tls.cert_path)
            .map_err(|e| format!("reading cert {}: {}", tls.cert_path, e))?;
        CertificateDer::pem_slice_iter(&data)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("parsing cert {}: {}", tls.cert_path, e))?
    };
    if cert_chain.is_empty() {
        return Err(format!("no certificates found in {}", tls.cert_path));
    }

    let key: PrivateKeyDer<'static> = {
        let data = std::fs::read(&tls.key_path)
            .map_err(|e| format!("reading key {}: {}", tls.key_path, e))?;
        PrivateKeyDer::from_pem_slice(&data).map_err(|e| match e {
            pem::Error::NoItemsFound => format!("no private key found in {}", tls.key_path),
            e => format!("parsing key {}: {}", tls.key_path, e),
        })?
    };

    let provider = crate::backend::tls::ring_provider();
    let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS protocol versions: {}", e))?;

    let config = if tls.require_client_cert {
        let ca_path = tls
            .ca_path
            .as_ref()
            .ok_or_else(|| "require_client_cert is set but ca_path is missing".to_string())?;
        let ca_data =
            std::fs::read(ca_path).map_err(|e| format!("reading ca {}: {}", ca_path, e))?;
        let mut roots = rustls::RootCertStore::empty();
        for ca in CertificateDer::pem_slice_iter(&ca_data) {
            let ca = ca.map_err(|e| format!("parsing ca {}: {}", ca_path, e))?;
            roots
                .add(ca)
                .map_err(|e| format!("adding ca cert: {}", e))?;
        }
        let verifier =
            rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|e| format!("building client verifier: {}", e))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(cert_chain, key)
            .map_err(|e| format!("server config (mTLS): {}", e))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(cert_chain, key)
            .map_err(|e| format!("server config: {}", e))?
    };

    Ok(TlsAcceptor::from(Arc::new(config)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str) -> String {
        format!("{}/tests/fixtures/tls/{}", env!("CARGO_MANIFEST_DIR"), name)
    }

    fn tls(cert: &str, key: &str) -> TlsConfig {
        TlsConfig {
            enabled: true,
            cert_path: fixture(cert),
            key_path: fixture(key),
            ca_path: None,
            require_client_cert: false,
            ..Default::default()
        }
    }

    fn err(cfg: &TlsConfig) -> String {
        match build_tls_acceptor(cfg) {
            Ok(_) => panic!("expected an error for {cfg:?}"),
            Err(e) => e,
        }
    }

    #[test]
    fn accepts_every_supported_private_key_encoding() {
        // PKCS#8 ("PRIVATE KEY"), SEC1 ("EC PRIVATE KEY"), PKCS#1 ("RSA PRIVATE KEY").
        build_tls_acceptor(&tls("server-ec.pem", "server-ec.pkcs8.pem")).expect("PKCS#8 EC");
        build_tls_acceptor(&tls("server-ec.pem", "server-ec.sec1.pem")).expect("SEC1 EC");
        build_tls_acceptor(&tls("server-rsa.pem", "server-rsa.pkcs1.pem")).expect("PKCS#1 RSA");
    }

    #[test]
    fn missing_files_name_the_path() {
        let e = err(&tls("does-not-exist.pem", "server-ec.pkcs8.pem"));
        assert!(
            e.starts_with("reading cert") && e.contains("does-not-exist.pem"),
            "{e}"
        );
        let e = err(&tls("server-ec.pem", "does-not-exist.pem"));
        assert!(
            e.starts_with("reading key") && e.contains("does-not-exist.pem"),
            "{e}"
        );
    }

    #[test]
    fn files_without_the_expected_pem_items_are_rejected() {
        // A key file is not a certificate chain, and a certificate is not a key.
        let e = err(&tls("server-ec.pkcs8.pem", "server-ec.pkcs8.pem"));
        assert!(e.starts_with("no certificates found"), "{e}");
        let e = err(&tls("server-ec.pem", "server-ec.pem"));
        assert!(e.starts_with("no private key found"), "{e}");
        // Non-PEM content yields no items rather than a parse panic.
        let e = err(&tls("README.md", "server-ec.pkcs8.pem"));
        assert!(e.starts_with("no certificates found"), "{e}");
    }

    #[test]
    fn a_key_that_does_not_match_the_certificate_is_rejected() {
        let e = err(&tls("server-rsa.pem", "server-ec.pkcs8.pem"));
        assert!(e.starts_with("server config"), "{e}");
    }

    /// A client that trusts the authority of the fixtures' certificates.
    fn connector() -> tokio_rustls::TlsConnector {
        use rustls::pki_types::pem::PemObject;
        let mut roots = rustls::RootCertStore::empty();
        let ca = std::fs::read(fixture("ca.pem")).unwrap();
        for cert in rustls::pki_types::CertificateDer::pem_slice_iter(&ca) {
            roots.add(cert.unwrap()).unwrap();
        }
        let config =
            rustls::ClientConfig::builder_with_provider(crate::backend::tls::ring_provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
        tokio_rustls::TlsConnector::from(Arc::new(config))
    }

    /// A TLS connection to a backend moves to another event loop as a plain
    /// one does: its session goes on there, without the loop it left. One the
    /// backend closed does not move.
    #[cfg(feature = "pool-modes")]
    #[test]
    fn a_tls_connection_moves_to_another_event_loop() {
        use tokio::io::AsyncReadExt;
        fn event_loop() -> tokio::runtime::Runtime {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
        }
        let (address_tx, address) = std::sync::mpsc::channel();
        // Answers 1 with 2 and 2 with 3, and closes the connection.
        let backend = std::thread::spawn(move || {
            event_loop().block_on(async {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                address_tx.send(listener.local_addr().unwrap()).unwrap();
                let (tcp, _) = listener.accept().await.unwrap();
                let acceptor = build_tls_acceptor(&tls("server-ec.pem", "server-ec.pkcs8.pem"));
                let mut tls = acceptor.unwrap().accept(tcp).await.unwrap();
                for expected in [1, 2] {
                    assert_eq!(tls.read_u8().await.unwrap(), expected);
                    tls.write_u8(expected + 1).await.unwrap();
                    tls.flush().await.unwrap();
                }
            });
        });
        let home = event_loop();
        let stream = home.block_on(async {
            let tcp = TcpStream::connect(address.recv().unwrap()).await.unwrap();
            let name = "localhost".try_into().unwrap();
            let tls = connector().connect(name, tcp).await.unwrap();
            let mut stream = crate::backend::stream::Stream::Tls(tls);
            stream.write_all(&[1]).await.unwrap();
            assert_eq!(stream.read_u8().await.unwrap(), 2);
            stream
        });

        let borrower = event_loop();
        let _entered = borrower.enter();
        let mut stream = stream.into_current_runtime(true).expect("quiet and open");
        drop(home);
        borrower.block_on(async {
            stream.write_all(&[2]).await.unwrap();
            assert_eq!(stream.read_u8().await.unwrap(), 3);
        });
        backend.join().unwrap();
        assert!(stream.into_current_runtime(true).is_err(), "closed");
    }

    /// The end of a large response, and of a large request, reaches the peer
    /// although its writer turns to reading and never flushes.
    #[tokio::test]
    async fn the_end_of_a_large_tls_write_does_not_stay_in_the_proxy() {
        use tokio::io::AsyncReadExt;
        const LEN: usize = 256 * 1024;

        // Buffers far smaller than a message, so that the sockets are full
        // when its last part is written.
        fn socket() -> tokio::net::TcpSocket {
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            socket.set_send_buffer_size(4096).unwrap();
            socket.set_recv_buffer_size(4096).unwrap();
            socket
        }
        let acceptor = build_tls_acceptor(&tls("server-ec.pem", "server-ec.pkcs8.pem")).unwrap();
        let connector = connector();
        let message = vec![b'x'; LEN];

        // `generic`: the writer only knows `AsyncWrite`.
        for generic in [false, true] {
            let listener = socket();
            listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let listener = listener.listen(1).unwrap();
            let address = listener.local_addr().unwrap();

            let server = async {
                let (tcp, _) = listener.accept().await.unwrap();
                let tls = acceptor.accept(tcp).await.unwrap();
                let mut stream = ClientStream::Tls(Box::new(tls));
                let mut received = vec![0; LEN];
                stream.read_exact(&mut received).await.unwrap();
                if generic {
                    AsyncWriteExt::write_all(&mut stream, &message)
                        .await
                        .unwrap();
                } else {
                    stream.write_all(&message).await.unwrap();
                    let ClientStream::Tls(tls) = &stream else {
                        unreachable!()
                    };
                    assert!(!tls.get_ref().1.wants_write(), "the end was held back");
                }
                // As the session loop does: wait for the next request.
                stream.read_exact(&mut received[..1]).await.unwrap();
            };
            let client = async {
                let tcp = socket().connect(address).await.unwrap();
                let name = "localhost".try_into().unwrap();
                let tls = connector.connect(name, tcp).await.unwrap();
                let mut stream = crate::backend::stream::Stream::Tls(tls);
                if generic {
                    AsyncWriteExt::write_all(&mut stream, &message)
                        .await
                        .unwrap();
                } else {
                    stream.write_all(&message).await.unwrap();
                }
                let mut received = vec![0; LEN];
                stream.read_exact(&mut received).await.unwrap();
                stream.write_all(b"n").await.unwrap();
                // Keep the connection open until the server has read it.
                let _ = stream.read(&mut received).await;
            };
            tokio::time::timeout(std::time::Duration::from_secs(20), async {
                tokio::select! {
                    () = server => {}
                    () = async { client.await; std::future::pending().await } => {}
                }
            })
            .await
            .unwrap_or_else(|_| panic!("the end of a message never arrived (generic: {generic})"));
        }
    }

    #[test]
    fn client_certificate_verification_needs_a_ca() {
        let mut cfg = tls("server-ec.pem", "server-ec.pkcs8.pem");
        cfg.require_client_cert = true;
        let e = err(&cfg);
        assert!(e.contains("ca_path is missing"), "{e}");

        cfg.ca_path = Some(fixture("ca.pem"));
        build_tls_acceptor(&cfg).expect("mTLS with a CA bundle");

        cfg.ca_path = Some(fixture("server-ec.pkcs8.pem"));
        let e = err(&cfg);
        assert!(e.starts_with("building client verifier"), "{e}");
    }

    /// Row 21: `ClientStream::write_all_slices` over real rustls TLS transfers
    /// a 10 MiB multi-slice payload byte-identically and flushes the tail so
    /// rustls holds no unsent ciphertext.
    #[tokio::test]
    async fn tls_write_all_slices_transfers_10_mib_without_held_tail() {
        use tokio::io::AsyncReadExt;

        const TOTAL: usize = 10 * 1024 * 1024;
        const CHUNKS: usize = 64;
        const CHUNK_LEN: usize = TOTAL / CHUNKS;

        let acceptor = build_tls_acceptor(&tls("server-ec.pem", "server-ec.pkcs8.pem")).unwrap();
        let connector = connector();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let tls = acceptor.accept(tcp).await.unwrap();
            let mut stream = ClientStream::Tls(Box::new(tls));
            let hdr = [b'D', 0, 0, 0, 10];
            let mut body = vec![0u8; CHUNK_LEN - hdr.len()];
            for (i, b) in body.iter_mut().enumerate() {
                *b = ((i * 31 + 7) & 0xff) as u8;
            }
            for _ in 0..CHUNKS {
                stream.write_all_slices(&[&hdr, &body]).await.unwrap();
            }
            let ClientStream::Tls(ref inner) = stream else {
                unreachable!()
            };
            assert!(
                !inner.get_ref().1.wants_write(),
                "rustls must not retain unsent tail bytes after write_all_slices"
            );
            // Keep open until client finishes reading.
            let mut eof = [0u8; 1];
            let _ = stream.read(&mut eof).await;
        });

        let tcp = TcpStream::connect(address).await.unwrap();
        let name = "localhost".try_into().unwrap();
        let mut client = connector.connect(name, tcp).await.unwrap();
        let mut received = vec![0u8; TOTAL];
        client.read_exact(&mut received).await.unwrap();
        drop(client);
        server.await.unwrap();

        let mut expected_chunk = Vec::with_capacity(CHUNK_LEN);
        expected_chunk.extend_from_slice(&[b'D', 0, 0, 0, 10]);
        for i in 0..(CHUNK_LEN - 5) {
            expected_chunk.push(((i * 31 + 7) & 0xff) as u8);
        }
        for c in 0..CHUNKS {
            let start = c * CHUNK_LEN;
            assert_eq!(
                &received[start..start + CHUNK_LEN],
                expected_chunk.as_slice(),
                "mismatch in TLS chunk {c}"
            );
        }
    }
}
