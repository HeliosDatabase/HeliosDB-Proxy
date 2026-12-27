//! Zero-copy vectored writes for PostgreSQL wire frames and multi-slice batches.
//!
//! On plaintext TCP sockets (`is_write_vectored() == true`) this uses
//! `writev(2)` via [`AsyncWriteExt::write_vectored`] with stack-allocated
//! [`IoSlice`] arrays — zero heap allocations and zero payload copies.
//!
//! On streams that do not support native vectored writes (notably TLS
//! `TlsStream`, where `write_vectored` writes only the first non-empty slice
//! and would split a 5-byte PG frame header into its own TLS record), small
//! adjacent slices are coalesced into TLS-record-sized chunks (`<= 16 KiB`)
//! before writing and flushing so header + payload travel in a single TLS
//! record.

use std::io::{self, IoSlice};
use std::time::Duration;

use tokio::io::{AsyncWrite, AsyncWriteExt};

use super::tr::FaultPhase;
use crate::ProxyError;

/// Maximum single TLS 1.3 record payload size (16 KiB). Coalescing multiple
/// small slices up to this threshold avoids splitting a header and payload
/// across two TLS records while avoiding large temporary allocations.
const TLS_COALESCE_LIMIT: usize = 16 * 1024;

/// Maximum stack-allocated [`IoSlice`] entries on the vectored fast path.
const MAX_STACK_IOVECS: usize = 8;

/// Write all bytes across `slices` in order, using `writev(2)` when the writer
/// natively supports vectored I/O and coalescing small slices otherwise.
///
/// Does not call `flush()` on vectored (plaintext) writers; flushes after
/// coalesced writes on non-vectored (TLS) writers so buffered ciphertext is
/// handed to the kernel promptly.
pub(crate) async fn write_all_slices<W: AsyncWrite + Unpin>(
    writer: &mut W,
    slices: &[&[u8]],
) -> io::Result<()> {
    let mut non_empty = 0usize;
    let mut single: &[u8] = &[];
    let mut total = 0usize;
    for s in slices {
        if !s.is_empty() {
            non_empty += 1;
            single = s;
            total += s.len();
        }
    }
    if non_empty == 0 {
        return Ok(());
    }
    if non_empty == 1 {
        writer.write_all(single).await?;
        if !writer.is_write_vectored() {
            writer.flush().await?;
        }
        return Ok(());
    }
    if writer.is_write_vectored() {
        write_all_vectored_native(writer, slices).await
    } else {
        write_all_coalesced(writer, slices, total).await
    }
}

/// Write a PostgreSQL wire message (`[tag, u32_be(len + 4), payload]`) without
/// allocating a combined buffer or copying `payload` on vectored sockets.
pub(crate) async fn write_pg_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    tag: Option<u8>,
    payload: &[u8],
) -> io::Result<()> {
    let len = u32::try_from(payload.len().saturating_add(4))
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "PG frame exceeds u32 length"))?;
    let len_bytes = len.to_be_bytes();
    if let Some(tag_byte) = tag {
        let header = [
            tag_byte,
            len_bytes[0],
            len_bytes[1],
            len_bytes[2],
            len_bytes[3],
        ];
        write_all_slices(writer, &[&header, payload]).await
    } else {
        write_all_slices(writer, &[&len_bytes, payload]).await
    }
}

/// Write a PostgreSQL wire frame using a single stack-buffered `write_all`
/// for small payloads (`<= 251` bytes, e.g. point `SELECT`/`UPDATE` queries)
/// to avoid `writev(2)` setup overhead, falling back to zero-copy
/// [`write_pg_frame`] for larger payloads.
pub(crate) async fn write_pg_frame_small_or_vectored<W: AsyncWrite + Unpin>(
    writer: &mut W,
    tag: Option<u8>,
    payload: &[u8],
) -> io::Result<()> {
    let hdr_len = if tag.is_some() { 5 } else { 4 };
    if payload.len() <= 256 - hdr_len {
        let len = (payload.len() + 4) as u32;
        let len_bytes = len.to_be_bytes();
        let mut stack = [0u8; 256];
        if let Some(tag_byte) = tag {
            stack[0] = tag_byte;
            stack[1..5].copy_from_slice(&len_bytes);
        } else {
            stack[0..4].copy_from_slice(&len_bytes);
        }
        let total = hdr_len + payload.len();
        stack[hdr_len..total].copy_from_slice(payload);
        writer.write_all(&stack[..total]).await?;
        if !writer.is_write_vectored() {
            writer.flush().await?;
        }
        return Ok(());
    }
    write_pg_frame(writer, tag, payload).await
}

/// Write an extended-protocol batch (optionally preceded by pipelined
/// `Close`/`Parse` frames and/or an unnamed `Parse` frame) in a single
/// vectored write on TCP or coalesced TLS write.
///
/// When `unprobed` is true (a pooled socket leased without `test_on_acquire`),
/// failure on the very first syscall (0 bytes written) reports
/// [`FaultPhase::NotDelivered`] so the caller retries cleanly on a fresh dial.
/// Any failure after bytes have started leaving the proxy reports
/// [`FaultPhase::OutcomeUnknown`].
pub(super) async fn write_extended_slices<W: AsyncWrite + Unpin>(
    writer: &mut W,
    slices: &[&[u8]],
    unprobed: bool,
    write_timeout: Duration,
) -> std::result::Result<(), (ProxyError, FaultPhase)> {
    let total: usize = slices.iter().map(|s| s.len()).sum();
    if total == 0 {
        return Ok(());
    }
    if unprobed {
        // First write attempt: if the peer closed the parked socket while idle,
        // 0 bytes are delivered and `FaultPhase::NotDelivered` allows a clean
        // redial retry.
        let first_res = if writer.is_write_vectored() {
            let mut iov = [IoSlice::new(&[]); MAX_STACK_IOVECS];
            let mut count = 0usize;
            for s in slices {
                if !s.is_empty() && count < MAX_STACK_IOVECS {
                    iov[count] = IoSlice::new(s);
                    count += 1;
                }
            }
            tokio::time::timeout(write_timeout, writer.write_vectored(&iov[..count])).await
        } else {
            let first = slices
                .iter()
                .copied()
                .find(|s| !s.is_empty())
                .unwrap_or(&[]);
            tokio::time::timeout(write_timeout, writer.write(first)).await
        };
        let written = match first_res {
            Ok(Ok(0)) => {
                return Err((
                    ProxyError::Network("Backend write error: write zero".into()),
                    FaultPhase::NotDelivered,
                ));
            }
            Ok(Ok(n)) => n,
            Ok(Err(e)) => {
                return Err((
                    ProxyError::Network(format!("Backend write error: {e}")),
                    FaultPhase::NotDelivered,
                ));
            }
            Err(_) => {
                return Err((
                    ProxyError::timeout_wait("Backend write timeout"),
                    FaultPhase::NotDelivered,
                ));
            }
        };
        if written >= total {
            if !writer.is_write_vectored() {
                let flushed = tokio::time::timeout(write_timeout, writer.flush()).await;
                return match flushed {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(e)) => Err((
                        ProxyError::Network(format!("Backend write error: {e}")),
                        FaultPhase::OutcomeUnknown,
                    )),
                    Err(_) => Err((
                        ProxyError::timeout_wait("Backend write timeout"),
                        FaultPhase::OutcomeUnknown,
                    )),
                };
            }
            return Ok(());
        }
        // Advance past `written` bytes and finish the remaining slices.
        let mut rem_slices: [&[u8]; MAX_STACK_IOVECS] = [&[]; MAX_STACK_IOVECS];
        let mut rem_count = 0usize;
        let mut skip = written;
        for s in slices {
            if skip >= s.len() {
                skip -= s.len();
                continue;
            }
            let tail = &s[skip..];
            skip = 0;
            if !tail.is_empty() && rem_count < MAX_STACK_IOVECS {
                rem_slices[rem_count] = tail;
                rem_count += 1;
            }
        }
        let finish = async {
            write_all_slices(writer, &rem_slices[..rem_count]).await?;
            if !writer.is_write_vectored() {
                writer.flush().await?;
            }
            Ok::<(), io::Error>(())
        };
        return match tokio::time::timeout(write_timeout, finish).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err((
                ProxyError::Network(format!("Backend write error: {e}")),
                FaultPhase::OutcomeUnknown,
            )),
            Err(_) => Err((
                ProxyError::timeout_wait("Backend write timeout"),
                FaultPhase::OutcomeUnknown,
            )),
        };
    }

    let write = async {
        write_all_slices(writer, slices).await?;
        if !writer.is_write_vectored() {
            writer.flush().await?;
        }
        Ok::<(), io::Error>(())
    };
    match tokio::time::timeout(write_timeout, write).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err((
            ProxyError::Network(format!("Backend write error: {e}")),
            FaultPhase::OutcomeUnknown,
        )),
        Err(_) => Err((
            ProxyError::timeout_wait("Backend write timeout"),
            FaultPhase::OutcomeUnknown,
        )),
    }
}

/// Native `writev` loop handling arbitrary partial writes across slices.
async fn write_all_vectored_native<W: AsyncWrite + Unpin>(
    writer: &mut W,
    slices: &[&[u8]],
) -> io::Result<()> {
    let mut idx = 0usize;
    let mut offset = 0usize;
    while idx < slices.len() {
        if offset >= slices[idx].len() {
            idx += 1;
            offset = 0;
            continue;
        }
        let mut iov = [IoSlice::new(&[]); MAX_STACK_IOVECS];
        let mut count = 0usize;
        let mut scan = idx;
        let mut scan_off = offset;
        while scan < slices.len() && count < MAX_STACK_IOVECS {
            let s = &slices[scan][scan_off..];
            scan += 1;
            scan_off = 0;
            if !s.is_empty() {
                iov[count] = IoSlice::new(s);
                count += 1;
            }
        }
        if count == 0 {
            break;
        }
        let n = writer.write_vectored(&iov[..count]).await?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write whole vectored buffer",
            ));
        }
        let mut advance = n;
        while advance > 0 && idx < slices.len() {
            let rem = slices[idx].len() - offset;
            if advance < rem {
                offset += advance;
                advance = 0;
            } else {
                advance -= rem;
                idx += 1;
                offset = 0;
            }
        }
    }
    Ok(())
}

/// Coalescing path for non-vectored streams (e.g. TLS). Out-of-line so it
/// does not inflate the state machine of hot relay futures.
#[inline(never)]
async fn write_all_coalesced<W: AsyncWrite + Unpin>(
    writer: &mut W,
    slices: &[&[u8]],
    total: usize,
) -> io::Result<()> {
    if total <= TLS_COALESCE_LIMIT {
        let mut combined = Vec::with_capacity(total);
        for s in slices {
            combined.extend_from_slice(s);
        }
        writer.write_all(&combined).await?;
    } else {
        // Large multi-slice write (e.g. 10 MiB result set over TLS): coalesce
        // small leading/adjacent fragments into TLS-record chunks and write
        // large slices straight through without copying them.
        let mut chunk = Vec::new();
        for s in slices {
            if s.is_empty() {
                continue;
            }
            if s.len() >= TLS_COALESCE_LIMIT {
                if !chunk.is_empty() {
                    writer.write_all(&chunk).await?;
                    chunk.clear();
                }
                writer.write_all(s).await?;
            } else {
                if chunk.len() + s.len() > TLS_COALESCE_LIMIT && !chunk.is_empty() {
                    writer.write_all(&chunk).await?;
                    chunk.clear();
                }
                if chunk.capacity() == 0 {
                    chunk.reserve(TLS_COALESCE_LIMIT.min(total));
                }
                chunk.extend_from_slice(s);
            }
        }
        if !chunk.is_empty() {
            writer.write_all(&chunk).await?;
        }
    }
    writer.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncReadExt, AsyncWrite};
    use tokio::net::{TcpListener, TcpStream};

    struct CountingWriter {
        vectored: bool,
        max_chunk: usize,
        out: Vec<u8>,
        write_calls: usize,
        vectored_calls: usize,
        flush_calls: usize,
    }

    impl CountingWriter {
        fn new(vectored: bool, max_chunk: usize) -> Self {
            Self {
                vectored,
                max_chunk,
                out: Vec::new(),
                write_calls: 0,
                vectored_calls: 0,
                flush_calls: 0,
            }
        }
    }

    impl AsyncWrite for CountingWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.write_calls += 1;
            let n = buf.len().min(self.max_chunk);
            self.out.extend_from_slice(&buf[..n]);
            Poll::Ready(Ok(n))
        }

        fn poll_write_vectored(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            bufs: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            self.vectored_calls += 1;
            let mut budget = self.max_chunk;
            let mut written = 0usize;
            for b in bufs {
                if budget == 0 {
                    break;
                }
                let take = b.len().min(budget);
                self.out.extend_from_slice(&b[..take]);
                written += take;
                budget -= take;
            }
            Poll::Ready(Ok(written))
        }

        fn is_write_vectored(&self) -> bool {
            self.vectored
        }

        fn poll_flush(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.flush_calls += 1;
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn vectored_pg_frame_uses_single_writev_call() {
        let mut w = CountingWriter::new(true, 64 * 1024);
        write_pg_frame(&mut w, Some(b'Q'), b"SELECT 1\0")
            .await
            .unwrap();
        assert_eq!(w.vectored_calls, 1);
        assert_eq!(w.write_calls, 0);
        let expected_len = (4 + b"SELECT 1\0".len()) as u32;
        let mut expected = vec![b'Q'];
        expected.extend_from_slice(&expected_len.to_be_bytes());
        expected.extend_from_slice(b"SELECT 1\0");
        assert_eq!(w.out, expected);
    }

    #[tokio::test]
    async fn vectored_handles_tiny_partial_writes_and_many_slices() {
        let mut w = CountingWriter::new(true, 3);
        let parts: Vec<&[u8]> = vec![
            b"",
            b"abc",
            b"defg",
            b"",
            b"h",
            b"ijklmnop",
            b"qrst",
            b"uv",
            b"wx",
            b"yz0123456789",
        ];
        write_all_slices(&mut w, &parts).await.unwrap();
        assert_eq!(w.out, b"abcdefghijklmnopqrstuvwxyz0123456789");
        assert!(w.vectored_calls > 1);
    }

    #[tokio::test]
    async fn non_vectored_coalesces_header_and_payload_and_flushes() {
        let mut w = CountingWriter::new(false, 64 * 1024);
        write_pg_frame(&mut w, Some(b'Q'), b"SELECT 42\0")
            .await
            .unwrap();
        // Header + payload must be coalesced into ONE write_all + ONE flush
        // rather than splitting a 5-byte TLS record.
        assert_eq!(w.write_calls, 1);
        assert_eq!(w.vectored_calls, 0);
        assert_eq!(w.flush_calls, 1);
        assert_eq!(w.out[0], b'Q');
        assert_eq!(&w.out[5..], b"SELECT 42\0");
    }

    #[tokio::test]
    async fn large_10mb_payload_roundtrips_over_plaintext_tcp_and_non_vectored() {
        // 10 MiB result split into 1024-byte frames (Row 21 large-result check).
        let chunk = vec![b'X'; 4096];
        let total_chunks = 2560; // 10 MiB
        let total_bytes = chunk.len() * total_chunks;

        // 1) Plaintext loopback TCP with vectored writes.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let reader_task = tokio::spawn(async move {
            let (mut srv, _) = listener.accept().await.unwrap();
            let mut got = 0usize;
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                let n = srv.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                got += n;
            }
            got
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        let prefix = [b'D', 0, 0, 16, 4];
        for _ in 0..total_chunks {
            write_all_slices(&mut client, &[&prefix, &chunk])
                .await
                .unwrap();
        }
        client.shutdown().await.unwrap();
        let got = reader_task.await.unwrap();
        assert_eq!(got, total_bytes + total_chunks * prefix.len());

        // 2) Non-vectored (TLS-like) 10 MiB multi-slice coalescing.
        let mut tls_like = CountingWriter::new(false, 1024 * 1024);
        let big = vec![b'Y'; 5 * 1024 * 1024];
        write_all_slices(&mut tls_like, &[b"HDR", &big, b"MID", &big, b"END"])
            .await
            .unwrap();
        assert_eq!(tls_like.out.len(), 3 + big.len() + 3 + big.len() + 3);
        assert_eq!(tls_like.flush_calls, 1);
    }

    #[tokio::test]
    async fn small_or_vectored_uses_stack_write_for_small_and_writev_for_large() {
        let mut small = CountingWriter::new(true, 64 * 1024);
        write_pg_frame_small_or_vectored(&mut small, Some(b'Q'), b"SELECT 1\0")
            .await
            .unwrap();
        assert_eq!(small.write_calls, 1);
        assert_eq!(small.vectored_calls, 0);
        let expected_len = (4 + b"SELECT 1\0".len()) as u32;
        let mut expected = vec![b'Q'];
        expected.extend_from_slice(&expected_len.to_be_bytes());
        expected.extend_from_slice(b"SELECT 1\0");
        assert_eq!(small.out, expected);

        let big_payload = vec![b'a'; 300];
        let mut large = CountingWriter::new(true, 64 * 1024);
        write_pg_frame_small_or_vectored(&mut large, Some(b'Q'), &big_payload)
            .await
            .unwrap();
        assert_eq!(large.write_calls, 0);
        assert_eq!(large.vectored_calls, 1);
        assert_eq!(large.out.len(), 5 + big_payload.len());
    }
}
