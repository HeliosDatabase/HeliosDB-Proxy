//! Test-only fake PostgreSQL backend for the gateway result-cap tests.
//!
//! It completes the startup handshake (AuthenticationOk, ReadyForQuery) and
//! answers every simple `Query` with `rows` one-column DataRows whose cells
//! are `cell_len` bytes, then CommandComplete and ReadyForQuery. The row
//! count and cell size are read per query, so a test changes them between
//! requests while the gateway reuses one pooled connection. Cells are written
//! in chunks, so a test can serve a result far larger than it holds in memory.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

/// A running fake backend. Dropping it stops the listener and its connections.
pub(crate) struct FakePg {
    pub(crate) port: u16,
    /// Rows the next query returns.
    pub(crate) rows: Arc<AtomicUsize>,
    /// Bytes in each cell of the next query's rows.
    pub(crate) cell_len: Arc<AtomicUsize>,
    /// Client connections accepted so far (one means the connection was reused).
    pub(crate) connections: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl Drop for FakePg {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Scripted response returned by [`FakePg::spawn_scripted`].
#[cfg(any(feature = "query-cache", feature = "graphql-gateway"))]
pub(crate) enum FakeResponse {
    /// Return a `RowDescription`, `DataRow`s, and `CommandComplete(tag)`.
    Rows {
        columns: Vec<(&'static str, u32)>,
        rows: Vec<Vec<Option<String>>>,
        tag: &'static str,
    },
}

#[cfg(any(feature = "query-cache", feature = "graphql-gateway"))]
impl FakePg {
    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    /// Spawn a scripted fake PostgreSQL backend handling both Simple (`'Q'`) and
    /// Extended (`'P'`/`'B'`/`'D'`/`'E'`/`'S'`) queries.
    pub(crate) async fn spawn_scripted<F>(handler: F) -> FakePg
    where
        F: Fn(&str, &[Option<String>]) -> FakeResponse + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let rows = Arc::new(AtomicUsize::new(0));
        let cell_len = Arc::new(AtomicUsize::new(0));
        let connections = Arc::new(AtomicUsize::new(0));
        let handler = Arc::new(handler);
        let conns_for_loop = connections.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                conns_for_loop.fetch_add(1, Ordering::SeqCst);
                let h = handler.clone();
                tokio::spawn(async move {
                    let _ = serve_scripted_connection(stream, &*h).await;
                });
            }
        });
        FakePg {
            port,
            rows,
            cell_len,
            connections,
            task,
        }
    }
}

/// Start a fake backend on a free loopback port.
pub(crate) async fn spawn(rows: usize, cell_len: usize) -> FakePg {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let rows = Arc::new(AtomicUsize::new(rows));
    let cell_len = Arc::new(AtomicUsize::new(cell_len));
    let connections = Arc::new(AtomicUsize::new(0));
    let task = tokio::spawn(accept_loop(
        listener,
        rows.clone(),
        cell_len.clone(),
        connections.clone(),
    ));
    FakePg {
        port,
        rows,
        cell_len,
        connections,
        task,
    }
}

async fn accept_loop(
    listener: TcpListener,
    rows: Arc<AtomicUsize>,
    cell_len: Arc<AtomicUsize>,
    connections: Arc<AtomicUsize>,
) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        connections.fetch_add(1, Ordering::SeqCst);
        let (rows, cell_len) = (rows.clone(), cell_len.clone());
        tokio::spawn(async move {
            let _ = serve_connection(stream, &rows, &cell_len).await;
        });
    }
}

/// Bytes of a cell the fake writes at a time.
const CELL_CHUNK_BYTES: usize = 64 * 1024;

fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

async fn serve_connection(
    mut stream: TcpStream,
    rows: &AtomicUsize,
    cell_len: &AtomicUsize,
) -> std::io::Result<()> {
    // StartupMessage: length (including itself), then the body, no tag.
    let len = stream.read_u32().await? as usize;
    let mut startup = vec![0u8; len.saturating_sub(4)];
    stream.read_exact(&mut startup).await?;
    stream.write_all(&frame(b'R', &0u32.to_be_bytes())).await?;
    stream.write_all(&frame(b'Z', b"I")).await?;
    loop {
        let tag = match stream.read_u8().await {
            Ok(t) => t,
            Err(_) => return Ok(()),
        };
        let len = stream.read_u32().await? as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        stream.read_exact(&mut body).await?;
        match tag {
            b'X' => return Ok(()),
            b'Q' => {
                let n = rows.load(Ordering::SeqCst);
                let cell_len = cell_len.load(Ordering::SeqCst);
                // RowDescription: one text column named `v`.
                let mut desc = Vec::new();
                desc.extend_from_slice(&1u16.to_be_bytes());
                desc.extend_from_slice(b"v\0");
                desc.extend_from_slice(&0u32.to_be_bytes());
                desc.extend_from_slice(&0u16.to_be_bytes());
                desc.extend_from_slice(&25u32.to_be_bytes());
                desc.extend_from_slice(&(-1i16).to_be_bytes());
                desc.extend_from_slice(&(-1i32).to_be_bytes());
                desc.extend_from_slice(&0u16.to_be_bytes());
                stream.write_all(&frame(b'T', &desc)).await?;
                // Each DataRow is written in chunks: a huge cell is never
                // held whole, by the test or by the fake.
                let chunk = vec![b'x'; CELL_CHUNK_BYTES];
                for _ in 0..n {
                    let mut head = Vec::new();
                    head.push(b'D');
                    head.extend_from_slice(&((2 + 4 + cell_len + 4) as u32).to_be_bytes());
                    head.extend_from_slice(&1u16.to_be_bytes());
                    head.extend_from_slice(&(cell_len as u32).to_be_bytes());
                    stream.write_all(&head).await?;
                    let mut left = cell_len;
                    while left > 0 {
                        let take = left.min(chunk.len());
                        stream.write_all(&chunk[..take]).await?;
                        left -= take;
                    }
                }
                let mut tail = frame(b'C', format!("SELECT {n}\0").as_bytes());
                tail.extend_from_slice(&frame(b'Z', b"I"));
                stream.write_all(&tail).await?;
            }
            _ => {}
        }
    }
}

#[cfg(any(feature = "query-cache", feature = "graphql-gateway"))]
fn encode_fake_rows(
    columns: &[(&'static str, u32)],
    rows: &[Vec<Option<String>>],
    tag: &str,
    out: &mut Vec<u8>,
) {
    if !columns.is_empty() {
        let mut desc = Vec::new();
        desc.extend_from_slice(&(columns.len() as u16).to_be_bytes());
        for &(name, oid) in columns {
            desc.extend_from_slice(name.as_bytes());
            desc.push(0);
            desc.extend_from_slice(&0u32.to_be_bytes());
            desc.extend_from_slice(&0u16.to_be_bytes());
            desc.extend_from_slice(&oid.to_be_bytes());
            desc.extend_from_slice(&(-1i16).to_be_bytes());
            desc.extend_from_slice(&(-1i32).to_be_bytes());
            desc.extend_from_slice(&0u16.to_be_bytes());
        }
        out.extend_from_slice(&frame(b'T', &desc));
        for row in rows {
            let mut dr = Vec::new();
            dr.extend_from_slice(&(row.len() as u16).to_be_bytes());
            for cell in row {
                match cell {
                    None => dr.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(text) => {
                        dr.extend_from_slice(&(text.len() as i32).to_be_bytes());
                        dr.extend_from_slice(text.as_bytes());
                    }
                }
            }
            out.extend_from_slice(&frame(b'D', &dr));
        }
    }
    let mut tag_bytes = tag.as_bytes().to_vec();
    tag_bytes.push(0);
    out.extend_from_slice(&frame(b'C', &tag_bytes));
}

#[cfg(any(feature = "query-cache", feature = "graphql-gateway"))]
async fn serve_scripted_connection<F>(mut stream: TcpStream, handler: &F) -> std::io::Result<()>
where
    F: Fn(&str, &[Option<String>]) -> FakeResponse + Send + Sync,
{
    let first_len = stream.read_u32().await? as usize;
    if first_len == 8 {
        let code = stream.read_u32().await?;
        if code == 80_877_103 {
            // SSLRequest -> decline ('N') and read real StartupMessage
            stream.write_all(b"N").await?;
            let real_len = stream.read_u32().await? as usize;
            let mut startup = vec![0u8; real_len.saturating_sub(4)];
            stream.read_exact(&mut startup).await?;
        } else {
            let mut rest = vec![0u8; first_len.saturating_sub(8)];
            stream.read_exact(&mut rest).await?;
        }
    } else {
        let mut startup = vec![0u8; first_len.saturating_sub(4)];
        stream.read_exact(&mut startup).await?;
    }
    stream.write_all(&frame(b'R', &0u32.to_be_bytes())).await?;
    stream.write_all(&frame(b'Z', b"I")).await?;

    let mut last_sql = String::new();
    let mut last_params: Vec<Option<String>> = Vec::new();
    let mut ext_reply = Vec::new();

    loop {
        let tag = match stream.read_u8().await {
            Ok(t) => t,
            Err(_) => return Ok(()),
        };
        let len = stream.read_u32().await? as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        stream.read_exact(&mut body).await?;
        match tag {
            b'X' => return Ok(()),
            b'Q' => {
                let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
                let sql = String::from_utf8_lossy(&body[..end]);
                let FakeResponse::Rows {
                    columns,
                    rows,
                    tag: cmd_tag,
                } = handler(&sql, &[]);
                let mut out = Vec::new();
                encode_fake_rows(&columns, &rows, cmd_tag, &mut out);
                out.extend_from_slice(&frame(b'Z', b"I"));
                stream.write_all(&out).await?;
            }
            b'P' => {
                // stmt_name\0 + query\0 + param_types...
                if let Some(stmt_end) = body.iter().position(|&b| b == 0) {
                    let after_stmt = &body[stmt_end + 1..];
                    let q_end = after_stmt
                        .iter()
                        .position(|&b| b == 0)
                        .unwrap_or(after_stmt.len());
                    last_sql = String::from_utf8_lossy(&after_stmt[..q_end]).into_owned();
                }
                ext_reply.extend_from_slice(&frame(b'1', &[]));
            }
            b'B' => {
                last_params.clear();
                // portal\0 + stmt\0 + u16 num_fmt + fmts + u16 num_params + params...
                if let Some(p_end) = body.iter().position(|&b| b == 0) {
                    let after_p = &body[p_end + 1..];
                    if let Some(s_end) = after_p.iter().position(|&b| b == 0) {
                        let mut cur = &after_p[s_end + 1..];
                        if cur.len() >= 2 {
                            let n_fmt = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                            let skip = 2 + n_fmt * 2;
                            if cur.len() >= skip + 2 {
                                cur = &cur[skip..];
                                let n_params = u16::from_be_bytes([cur[0], cur[1]]) as usize;
                                cur = &cur[2..];
                                for _ in 0..n_params {
                                    if cur.len() < 4 {
                                        break;
                                    }
                                    let plen = i32::from_be_bytes([cur[0], cur[1], cur[2], cur[3]]);
                                    cur = &cur[4..];
                                    if plen < 0 {
                                        last_params.push(None);
                                    } else {
                                        let plen = plen as usize;
                                        if cur.len() < plen {
                                            break;
                                        }
                                        last_params.push(Some(
                                            String::from_utf8_lossy(&cur[..plen]).into_owned(),
                                        ));
                                        cur = &cur[plen..];
                                    }
                                }
                            }
                        }
                    }
                }
                ext_reply.extend_from_slice(&frame(b'2', &[]));
            }
            b'D' => {
                if body.first().copied() == Some(b'S') {
                    ext_reply.extend_from_slice(&frame(b't', &0u16.to_be_bytes()));
                }
            }
            b'E' => {
                let FakeResponse::Rows {
                    columns,
                    rows,
                    tag: cmd_tag,
                } = handler(&last_sql, &last_params);
                encode_fake_rows(&columns, &rows, cmd_tag, &mut ext_reply);
            }
            b'C' => {
                ext_reply.extend_from_slice(&frame(b'3', &[]));
            }
            b'H' => {
                if !ext_reply.is_empty() {
                    stream.write_all(&ext_reply).await?;
                    ext_reply.clear();
                }
            }
            b'S' => {
                ext_reply.extend_from_slice(&frame(b'Z', b"I"));
                stream.write_all(&ext_reply).await?;
                ext_reply.clear();
            }
            _ => {}
        }
    }
}
