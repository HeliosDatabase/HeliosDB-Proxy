//! A client's CancelRequest.
//!
//! The BackendKeyData a client receives at its startup names its session, not
//! a backend connection: with transaction or statement pooling the connection
//! the session started on serves other sessions later, and read/write
//! splitting and sharding run statements on other nodes. A cancel therefore
//! goes to each backend connection the session holds when it arrives, with
//! that connection's own key. A backend that runs nothing ignores it. A
//! session that holds no connection has nothing to cancel.
//!
//! A server closes the connection a CancelRequest came on once it has
//! signalled the process the key names. Until then the backend connection
//! gets no further statement, which the signal would stop: neither of its own
//! session ([`CancelHold::settle`]) nor of another one it is handed to
//! ([`CancelHold::leave`]).

use super::{ClientSession, ProxyServer, ServerState};
use crate::protocol::CancelKeyData;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// The sessions given one BackendKeyData: one, unless the backend hands the
/// same key to several (`ServerState::cancel_map`).
pub(super) type KeyHolders = Vec<Weak<SessionCancels>>;

/// The backend connections one session holds, as its client's cancels see
/// them.
#[derive(Default)]
pub(super) struct SessionCancels {
    held: parking_lot::Mutex<Held>,
    /// Cancels on their way to any of them, so that a request takes the lock
    /// only while there is one.
    sending: AtomicU32,
    /// Notified when a cancel on its way to one of them has ended.
    ended: tokio::sync::Notify,
}

#[derive(Default)]
struct Held {
    last_id: u64,
    conns: Vec<HeldConn>,
}

struct HeldConn {
    id: u64,
    /// The address the connection is open to: its key names a process of
    /// that server alone, while the node's `host:port` is resolved again for
    /// every dial and can lead elsewhere.
    peer: SocketAddr,
    key: CancelKeyData,
    /// Cancels on their way to it.
    sending: u32,
    /// One was sent and not confirmed in time: it may still arrive.
    unconfirmed: bool,
    /// The session is giving the connection back: no further cancel.
    leaving: bool,
}

impl SessionCancels {
    /// Have the client's cancels reach the connection to `peer` whose
    /// backend reported `key`, for as long as the result lives.
    pub(super) fn hold(self: &Arc<Self>, peer: SocketAddr, key: CancelKeyData) -> CancelHold {
        let mut held = self.held.lock();
        held.last_id += 1;
        let id = held.last_id;
        held.conns.push(HeldConn {
            id,
            peer,
            key,
            sending: 0,
            unconfirmed: false,
            leaving: false,
        });
        CancelHold {
            cancels: Arc::clone(self),
            id,
        }
    }

    /// A cancel for every connection held now, or for those with the key
    /// `only`.
    fn start(
        self: &Arc<Self>,
        only: Option<&CancelKeyData>,
    ) -> Vec<(SocketAddr, CancelKeyData, Sending)> {
        let mut held = self.held.lock();
        let conns = held.conns.iter_mut().filter(|c| !c.leaving);
        conns
            .filter(|c| only.is_none_or(|key| c.key == *key))
            .map(|c| {
                c.sending += 1;
                self.sending.fetch_add(1, Ordering::AcqRel);
                let sending = Sending {
                    cancels: Arc::clone(self),
                    id: c.id,
                    unconfirmed: false,
                };
                (c.peer, c.key.clone(), sending)
            })
            .collect()
    }

    #[cfg(all(test, feature = "pool-modes"))]
    fn held(&self) -> Vec<CancelKeyData> {
        let held = self.held.lock();
        held.conns.iter().map(|c| c.key.clone()).collect()
    }
}

/// A held connection's entry ([`SessionCancels::hold`]). It is kept with the
/// connection and ends with it.
pub(super) struct CancelHold {
    cancels: Arc<SessionCancels>,
    id: u64,
}

impl CancelHold {
    /// Lock-free check that no cancel request is currently being sent for any
    /// backend connection held by this session.
    #[inline]
    pub(super) fn is_idle(&self) -> bool {
        self.cancels.sending.load(Ordering::Acquire) == 0
    }

    /// Attempt to end the held entry synchronously when no cancel is in flight.
    /// Returns `Ok(true)` if cleanly removed, `Ok(false)` if an unconfirmed
    /// cancel may still arrive (connection must be closed), or `Err(self)` if
    /// a cancel is currently in flight and the caller must await
    /// [`Self::leave`].
    #[cfg(feature = "pool-modes")]
    pub(super) fn try_leave_sync(mut self) -> std::result::Result<bool, Self> {
        let outcome = {
            let mut held = self.cancels.held.lock();
            let Some(at) = held.conns.iter().position(|c| c.id == self.id) else {
                drop(held);
                self.id = 0;
                return Ok(true);
            };
            if held.conns[at].sending == 0 {
                let ok = !held.conns[at].unconfirmed;
                held.conns.swap_remove(at);
                Some(ok)
            } else {
                held.conns[at].leaving = true;
                None
            }
        };
        if let Some(ok) = outcome {
            self.id = 0;
            Ok(ok)
        } else {
            Err(self)
        }
    }

    /// Wait until no cancel is on its way to the connection, which is bounded
    /// by `[limits] backend_cancel_timeout_ms` for each. A cancel goes to all
    /// the connections of a session: once the one that ran a statement has
    /// answered, the client sends its next one, perhaps to another of them.
    pub(super) async fn settle(&self) {
        while self.cancels.sending.load(Ordering::Acquire) > 0 {
            let ended = self.cancels.ended.notified();
            {
                let held = self.cancels.held.lock();
                let mut conns = held.conns.iter();
                if !conns.any(|c| c.id == self.id && c.sending > 0) {
                    return;
                }
            }
            ended.await;
        }
    }

    /// End the entry before the connection serves another session. No cancel
    /// starts for it from here on; one on its way is waited for, which is
    /// bounded by `[limits] backend_cancel_timeout_ms` for each. `false`: one
    /// was sent and may still arrive, so the connection must be closed.
    #[cfg(feature = "pool-modes")]
    pub(super) async fn leave(self) -> bool {
        loop {
            let ended = self.cancels.ended.notified();
            {
                let mut held = self.cancels.held.lock();
                let Some(conn) = held.conns.iter_mut().find(|c| c.id == self.id) else {
                    return true;
                };
                conn.leaving = true;
                if conn.sending == 0 {
                    return !conn.unconfirmed;
                }
            }
            ended.await;
        }
    }
}

impl Drop for CancelHold {
    fn drop(&mut self) {
        if self.id == 0 {
            return;
        }
        let mut held = self.cancels.held.lock();
        if let Some(at) = held.conns.iter().position(|c| c.id == self.id) {
            held.conns.swap_remove(at);
        }
    }
}

/// One cancel on its way to a held connection; it has ended once this is
/// dropped.
struct Sending {
    cancels: Arc<SessionCancels>,
    id: u64,
    unconfirmed: bool,
}

impl Drop for Sending {
    fn drop(&mut self) {
        {
            let mut held = self.cancels.held.lock();
            if let Some(conn) = held.conns.iter_mut().find(|c| c.id == self.id) {
                conn.sending -= 1;
                conn.unconfirmed |= self.unconfirmed;
            }
        }
        self.cancels.sending.fetch_sub(1, Ordering::AcqRel);
        self.cancels.ended.notify_waiters();
    }
}

/// How sending a CancelRequest ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CancelSent {
    /// The server closed the connection: it has signalled the process.
    Confirmed,
    /// Sent, but the server kept the connection open past the timeout: the
    /// signal may still come.
    Unconfirmed,
    /// Not sent.
    Failed,
}

impl ProxyServer {
    /// Record that `session`'s client was given `key`. At `[limits]
    /// max_cancel_keys` the oldest key makes room: that of an ended session
    /// if one of the oldest few is.
    pub(super) fn register_cancel_key(
        state: &ServerState,
        key: CancelKeyData,
        session: &ClientSession,
    ) {
        /// How many keys of live sessions are passed over in one search.
        const PASS_OVER: u32 = 8;
        {
            let mut order = state.cancel_order.lock();
            let mut passed = 0;
            while state.cancel_map.len() >= state.limits.max_cancel_keys {
                let Some(oldest) = order.pop_front() else {
                    // The map holds keys the queue does not: stay bounded.
                    state.cancel_map.clear();
                    break;
                };
                let live = passed < PASS_OVER
                    && state
                        .cancel_map
                        .get(&oldest)
                        .is_some_and(|holders| holders.iter().any(|s| s.strong_count() > 0));
                if live {
                    passed += 1;
                    order.push_back(oldest);
                } else {
                    state.cancel_map.remove(&oldest);
                }
            }
            order.push_back(key.clone());
        }
        let mut holders = state.cancel_map.entry(key).or_default();
        holders.retain(|s| s.strong_count() > 0);
        holders.push(Arc::downgrade(&session.cancels));
    }

    /// Serve a client's CancelRequest: end the wait for a tenant query permit
    /// `key` names, or cancel what its session runs. Returns once the
    /// backends have taken it (or `[limits] backend_cancel_timeout_ms` is
    /// over), so the client's own connection closes no earlier than a
    /// server's would.
    pub(super) async fn forward_cancel_request(state: &Arc<ServerState>, key: &CancelKeyData) {
        if state.tenant_slots.cancel_query_wait_v32(key) {
            tracing::debug!(
                target: "helios::tenant",
                pid = key.pid,
                "cancel request ended a tenant active-query wait"
            );
            // The statement never reached a backend.
            return;
        }
        let Some(holders) = state.cancel_map.get(key).map(|e| e.clone()) else {
            tracing::debug!(pid = key.pid, "cancel request for unknown key; ignoring");
            return;
        };
        // Sessions given the same key by one server cannot be told apart, by
        // that server either: it gets one request for all of them. Their
        // connections to other servers get none.
        let sessions: Vec<_> = holders.iter().filter_map(Weak::upgrade).collect();
        let only = (sessions.len() > 1).then_some(key);
        let mut requests: Vec<(SocketAddr, CancelKeyData, Vec<Sending>)> = Vec::new();
        for (peer, key, sending) in sessions.iter().flat_map(|session| session.start(only)) {
            match requests.iter_mut().find(|r| r.0 == peer && r.1 == key) {
                Some(request) => request.2.push(sending),
                None => requests.push((peer, key, vec![sending])),
            }
        }
        if requests.is_empty() {
            tracing::debug!(
                pid = key.pid,
                "cancel request for a session that holds no backend connection; ignoring"
            );
            return;
        }
        let timeout = state.limits.backend_cancel_timeout;
        let mut sends = tokio::task::JoinSet::new();
        for (peer, key, mut sending) in requests {
            sends.spawn(async move {
                // Until the server confirms it: the task may be dropped.
                sending.iter_mut().for_each(|s| s.unconfirmed = true);
                let sent = Self::send_cancel_request_v32(peer, &key, timeout).await;
                let unconfirmed = sent == CancelSent::Unconfirmed;
                sending.iter_mut().for_each(|s| s.unconfirmed = unconfirmed);
            });
        }
        while sends.join_next().await.is_some() {}
    }

    /// Send a v3.0 or v3.2 `CancelRequest` to `addr` and wait until the
    /// server closes the connection.
    pub(super) async fn send_cancel_request_v32<A>(
        addr: A,
        key: &CancelKeyData,
        timeout: Duration,
    ) -> CancelSent
    where
        A: tokio::net::ToSocketAddrs + std::fmt::Display + Copy,
    {
        let msg = key.encode_cancel_frame();
        let mut written = false;
        let sent = tokio::time::timeout(timeout, async {
            let mut conn = TcpStream::connect(addr).await?;
            let _ = conn.set_nodelay(true);
            conn.write_all(&msg).await?;
            written = true;
            let _ = conn.shutdown().await;
            let mut rest = [0u8; 64];
            while conn.read(&mut rest).await? > 0 {}
            Ok::<(), std::io::Error>(())
        })
        .await;
        match sent {
            Ok(Ok(())) => CancelSent::Confirmed,
            Ok(Err(e)) if written => {
                tracing::debug!(node = %addr, error = %e, "CancelRequest sent; the backend reset its connection");
                CancelSent::Confirmed
            }
            Ok(Err(e)) => {
                tracing::warn!(node = %addr, error = %e, "could not send a CancelRequest");
                CancelSent::Failed
            }
            Err(_) if written => {
                tracing::debug!(node = %addr, "CancelRequest sent; the backend did not close its connection in time");
                CancelSent::Unconfirmed
            }
            Err(_) => {
                tracing::warn!(node = %addr, ?timeout, "could not send a CancelRequest in time");
                CancelSent::Failed
            }
        }
    }
}

#[cfg(all(test, feature = "pool-modes"))]
mod tests {
    use super::*;

    fn key(pid: u32) -> CancelKeyData {
        CancelKeyData::from_legacy(pid, pid + 1000)
    }

    /// A connection leaves its session once no cancel is on its way to it,
    /// takes no new one meanwhile, and is refused to others after a cancel
    /// that was not confirmed.
    #[tokio::test]
    async fn a_connection_leaves_once_no_cancel_is_on_its_way() {
        let cancels = Arc::new(SessionCancels::default());
        let peer = "127.0.0.1:5432".parse().unwrap();
        assert!(cancels.hold(peer, key(1)).leave().await);

        let first = cancels.hold(peer, key(1));
        let second = cancels.hold(peer, key(2));
        let mut sending = cancels.start(None);
        assert_eq!(sending.len(), 2);
        let mut leave = std::pin::pin!(first.leave());
        let waits = tokio::time::timeout(Duration::from_millis(20), &mut leave).await;
        assert!(waits.is_err(), "a cancel is still on its way");
        let again: Vec<_> = cancels.start(None).into_iter().map(|c| c.1).collect();
        assert_eq!(again, [key(2)]);
        sending[1].2.unconfirmed = true;
        drop(sending);
        assert!(leave.await);
        assert_eq!(cancels.held(), [key(2)]);
        assert!(!second.leave().await);
        assert!(cancels.held().is_empty());
    }

    /// The next statement on a connection waits for a cancel on its way there,
    /// not for one on its way to another connection.
    #[tokio::test]
    async fn a_statement_waits_for_the_cancels_on_their_way_to_its_connection() {
        let cancels = Arc::new(SessionCancels::default());
        let peer = "127.0.0.1:5432".parse().unwrap();
        let first = cancels.hold(peer, key(1));
        let second = cancels.hold(peer, key(2));
        first.settle().await;
        let sending = cancels.start(Some(&key(1)));
        assert_eq!(sending.len(), 1);
        second.settle().await;
        let mut settle = std::pin::pin!(first.settle());
        let waits = tokio::time::timeout(Duration::from_millis(20), &mut settle).await;
        assert!(waits.is_err(), "a cancel is still on its way");
        drop(sending);
        settle.await;
    }
}
