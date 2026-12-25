//! A pluggable I/O stream — plain TCP or TLS-wrapped TCP.
//!
//! Used by the backend client so the rest of the module code (auth,
//! query, etc.) stays ignorant of whether TLS is on. Implements
//! `AsyncRead`/`AsyncWrite` by delegating to the inner variant.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;

/// A backend connection stream.
#[allow(clippy::large_enum_variant)]
pub enum Stream {
    Plain(TcpStream),
    Tls(TlsStream<TcpStream>),
}

impl From<TcpStream> for Stream {
    fn from(tcp: TcpStream) -> Self {
        Self::Plain(tcp)
    }
}

impl Stream {
    /// Expose the peer address if available (best-effort — TLS hides it).
    pub fn peer_addr(&self) -> io::Result<std::net::SocketAddr> {
        match self {
            Stream::Plain(s) => s.peer_addr(),
            Stream::Tls(s) => s.get_ref().0.peer_addr(),
        }
    }

    /// Set `TCP_NODELAY` on the underlying TCP socket.
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        match self {
            Stream::Plain(s) => s.set_nodelay(nodelay),
            Stream::Tls(s) => s.get_ref().0.set_nodelay(nodelay),
        }
    }

    /// Move the socket to the current Tokio runtime's event loop (outside a
    /// runtime it stays where it is). A socket is otherwise driven by the
    /// runtime it was opened on for as long as it lives, and every reply on it
    /// wakes that runtime first. With `probe` it is an error that the peer
    /// closed the socket or sent something: the kernel is asked, because the
    /// event loop the socket leaves may not have been told yet.
    #[cfg(feature = "pool-modes")]
    pub(crate) fn into_current_runtime(self, probe: bool) -> io::Result<Self> {
        if tokio::runtime::Handle::try_current().is_err() {
            return Ok(self);
        }
        let register = |tcp: std::net::TcpStream| {
            if probe {
                match tcp.peek(&mut [0]) {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => return Err(e),
                    Ok(_) => return Err(io::ErrorKind::ConnectionAborted.into()),
                }
            }
            TcpStream::from_std(tcp)
        };
        match self {
            Stream::Plain(tcp) => register(tcp.into_std()?).map(Stream::Plain),
            Stream::Tls(mut tls) => {
                // The socket cannot be taken out of its TLS session: a second
                // descriptor of it takes the place of the first.
                let tcp = tls.get_mut().0;
                *tcp = register(socket2::SockRef::from(&*tcp).try_clone()?.into())?;
                Ok(Stream::Tls(tls))
            }
        }
    }

    /// Write all of `buf` and hand it to the network: see
    /// [`crate::client_tls::ClientStream::write_all`]. Without the flush the
    /// end of a large request would wait in the proxy while the relay waits
    /// for the reply.
    pub(crate) async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        match self {
            Stream::Plain(s) => s.write_all(buf).await,
            Stream::Tls(s) => {
                s.write_all(buf).await?;
                s.flush().await
            }
        }
    }

    /// Wait for the underlying TCP socket to become readable.
    pub async fn readable(&self) -> io::Result<()> {
        match self {
            Stream::Plain(s) => s.readable().await,
            Stream::Tls(s) => s.get_ref().0.readable().await,
        }
    }

    /// Non-blocking read into `buf`. Returns `WouldBlock` when no plaintext is
    /// immediately available.
    pub fn try_read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Stream::Plain(s) => s.try_read(buf),
            Stream::Tls(s) => {
                if buf.is_empty() {
                    return Ok(0);
                }
                let waker = std::task::Waker::noop();
                let mut cx = Context::from_waker(waker);
                let mut rb = ReadBuf::new(buf);
                match Pin::new(s).poll_read(&mut cx, &mut rb) {
                    Poll::Ready(Ok(())) => Ok(rb.filled().len()),
                    Poll::Ready(Err(e)) => Err(e),
                    Poll::Pending => Err(io::Error::from(io::ErrorKind::WouldBlock)),
                }
            }
        }
    }

    /// Non-blocking read appending into `buf`. Returns `WouldBlock` when no
    /// plaintext is immediately available.
    pub fn try_read_buf<B: bytes::BufMut>(&mut self, buf: &mut B) -> io::Result<usize> {
        match self {
            Stream::Plain(s) => s.try_read_buf(buf),
            Stream::Tls(s) => {
                let cap = buf.remaining_mut();
                if cap == 0 {
                    return Ok(0);
                }
                let mut scratch = [0u8; 4096];
                let limit = cap.min(scratch.len());
                let waker = std::task::Waker::noop();
                let mut cx = Context::from_waker(waker);
                let mut rb = ReadBuf::new(&mut scratch[..limit]);
                match Pin::new(s).poll_read(&mut cx, &mut rb) {
                    Poll::Ready(Ok(())) => {
                        let filled = rb.filled();
                        buf.put_slice(filled);
                        Ok(filled.len())
                    }
                    Poll::Ready(Err(e)) => Err(e),
                    Poll::Pending => Err(io::Error::from(io::ErrorKind::WouldBlock)),
                }
            }
        }
    }

    /// Return `true` if this connection is encrypted.
    pub fn is_tls(&self) -> bool {
        matches!(self, Stream::Tls(_))
    }

    /// Best-effort, non-blocking liveness probe of the underlying TCP
    /// socket. Peeks (never consumes) at most one byte:
    ///
    /// * `Pending` / `WouldBlock` — socket is quiet: **alive**.
    /// * `Ok(0)` — the peer sent FIN: **dead**.
    /// * `Ok(n > 0)` — unread bytes are already buffered. For an *idle*
    ///   pooled connection this means either an asynchronous server frame
    ///   or protocol desync; handing such a socket out would corrupt the
    ///   next query, so it is reported **dead** (the caller recycles it).
    /// * `Err(_)` — socket in an error state: **dead**.
    ///
    /// Never blocks and never awaits, so it is cheap enough to run on
    /// every checkout.
    pub fn is_probably_alive(&self) -> bool {
        let tcp: &TcpStream = match self {
            Stream::Plain(s) => s,
            Stream::Tls(s) => s.get_ref().0,
        };
        let waker = std::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut scratch = [0u8; 1];
        let mut buf = ReadBuf::new(&mut scratch);
        // `Pending` means nothing readable and no FIN — the socket is quiet
        // and usable. Every `Ready` outcome makes it unusable: `Ok(0)` is
        // FIN, `Ok(n > 0)` is unread/desynced bytes, `Err(_)` is a broken
        // socket.
        tcp.poll_peek(&mut cx, &mut buf).is_pending()
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Stream::Tls(s) => {
                // As in `ClientStream`: the backend may be waiting for what
                // rustls still holds.
                if s.get_ref().1.wants_write() {
                    let _ = Pin::new(&mut *s).poll_flush(cx);
                }
                Pin::new(s).poll_read(cx, buf)
            }
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Stream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Stream::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Plain(s) => Pin::new(s).poll_flush(cx),
            Stream::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Stream::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Stream::Plain(s) => Pin::new(s).poll_write_vectored(cx, bufs),
            Stream::Tls(s) => Pin::new(s).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Stream::Plain(s) => s.is_write_vectored(),
            Stream::Tls(s) => s.is_write_vectored(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    /// A quiet, connected socket is alive; once the peer closes it the
    /// probe must report dead. This is the primitive the connection pool
    /// uses to avoid handing out a socket the backend closed while idle.
    #[tokio::test]
    async fn test_is_probably_alive_detects_peer_close() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let client = TcpStream::connect(addr).await.expect("connect");
        let (server, _) = listener.accept().await.expect("accept");

        let stream = Stream::Plain(client);
        assert!(
            stream.is_probably_alive(),
            "quiet connected socket must read as alive"
        );

        drop(server);
        // Give the FIN time to arrive on the loopback interface.
        for _ in 0..50 {
            if !stream.is_probably_alive() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            !stream.is_probably_alive(),
            "socket closed by the peer must read as dead"
        );
    }
}
