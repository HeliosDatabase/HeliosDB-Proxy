//! Single-flight coalescing for cold shared-cache misses (`PX-P03`,
//! `[cache] single_flight` + `[cache] single_flight_wait_ms`).
//!
//! The first miss for a scoped `CacheKey` hash leads the backend fetch;
//! concurrent misses for the same hash attach a cancellation-safe
//! [`FlightWait`] without incrementing `misses_total`. As soon as the leader
//! writes its payload to L2 (`QueryPrep::end_flight`, before any optional L3
//! semantic work) — or via `Drop for FlightLead` if the leader aborts or
//! bypasses — all waiting followers wake up and re-check L2.

use dashmap::DashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

#[derive(Debug, Default)]
struct Flight {
    ended: AtomicBool,
    notify: Notify,
}

/// Active in-flight cold misses indexed by `CacheKey::hash_value()`.
#[derive(Debug, Default)]
pub(crate) struct Flights {
    inflight: DashMap<u64, Arc<Flight>>,
}

/// Role assigned to a cold miss joining [`Flights`].
pub(crate) enum Join {
    /// Caller leads the backend fetch and wakes followers on completion/drop.
    Lead(Arc<FlightLead>),
    /// Another task is already fetching this key; wait on its completion.
    Follow(FlightWait),
}

impl Flights {
    pub(crate) fn join(self: &Arc<Self>, key: u64) -> Join {
        match self.inflight.entry(key) {
            dashmap::Entry::Occupied(flight) => Join::Follow(FlightWait {
                flight: Arc::clone(flight.get()),
            }),
            dashmap::Entry::Vacant(slot) => {
                let flight = Arc::new(Flight::default());
                slot.insert(Arc::clone(&flight));
                Join::Lead(Arc::new(FlightLead {
                    flights: Arc::clone(self),
                    key,
                    flight,
                    completed: AtomicBool::new(false),
                }))
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.inflight.len()
    }
}

/// Guard held by the leader of an in-flight cache fill.
pub(crate) struct FlightLead {
    flights: Arc<Flights>,
    key: u64,
    flight: Arc<Flight>,
    completed: AtomicBool,
}

impl FlightLead {
    /// Idempotently mark this flight complete and wake all waiting followers
    /// immediately (called right after L2 insertion in `store_prepared`).
    pub(crate) fn end(&self) {
        if self.completed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.flights
            .inflight
            .remove_if(&self.key, |_, active| Arc::ptr_eq(active, &self.flight));
        self.flight.ended.store(true, Ordering::SeqCst);
        if Arc::strong_count(&self.flight) > 1 {
            self.flight.notify.notify_waiters();
        }
    }
}

impl Drop for FlightLead {
    fn drop(&mut self) {
        self.end();
    }
}

impl std::fmt::Debug for FlightLead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlightLead")
            .field("key", &self.key)
            .finish()
    }
}

/// Cancellation-safe follower handle awaiting [`FlightLead::end`].
#[derive(Debug, Clone)]
pub(crate) struct FlightWait {
    flight: Arc<Flight>,
}

impl FlightWait {
    /// Wait at most `bound` for the leader to finish; returns `true` when
    /// woken by the leader before `bound` elapsed.
    pub(crate) async fn wait(self, bound: Duration) -> bool {
        let notified = self.flight.notify.notified();
        let mut notified = std::pin::pin!(notified);
        notified.as_mut().enable();
        if self.flight.ended.load(Ordering::SeqCst) {
            return true;
        }
        tokio::time::timeout(bound, notified).await.is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn one_leader_per_key_and_immediate_end_wakes_followers_before_drop() {
        let flights = Arc::new(Flights::default());
        let Join::Lead(lead) = flights.join(1) else {
            panic!("first caller must lead");
        };
        let Join::Follow(wait) = flights.join(1) else {
            panic!("second caller must follow");
        };
        assert!(matches!(flights.join(2), Join::Lead(_)));
        assert_eq!(flights.len(), 1);

        let waiter = tokio::spawn(wait.clone().wait(Duration::from_secs(5)));
        tokio::task::yield_now().await;
        // Immediate wakeup while `lead` is still alive:
        lead.end();
        assert!(waiter.await.unwrap());
        assert_eq!(flights.len(), 0);
        // Subsequent wait returns immediately, and dropping `lead` is idempotent.
        assert!(wait.wait(Duration::from_secs(5)).await);
        drop(lead);
        assert!(matches!(flights.join(1), Join::Lead(_)));
    }

    #[tokio::test]
    async fn drop_wakes_every_follower_when_leader_aborts() {
        let flights = Arc::new(Flights::default());
        let Join::Lead(lead) = flights.join(7) else {
            panic!()
        };
        let waiters: Vec<_> = (0..8)
            .map(|_| match flights.join(7) {
                Join::Follow(wait) => tokio::spawn(wait.wait(Duration::from_secs(5))),
                Join::Lead(_) => panic!("expected follower"),
            })
            .collect();
        tokio::task::yield_now().await;
        drop(lead);
        for w in waiters {
            assert!(w.await.unwrap());
        }
    }

    #[tokio::test]
    async fn follower_times_out_at_bound_without_removing_active_leader() {
        let flights = Arc::new(Flights::default());
        let _lead = flights.join(1);
        let Join::Follow(wait) = flights.join(1) else {
            panic!()
        };
        assert!(!wait.wait(Duration::from_millis(20)).await);
        assert_eq!(flights.len(), 1);
    }

    #[test]
    fn stale_leader_never_evicts_newer_flight_for_same_key() {
        let flights = Arc::new(Flights::default());
        let Join::Lead(first) = flights.join(1) else {
            panic!()
        };
        let stale = FlightLead {
            flights: Arc::clone(&flights),
            key: 1,
            flight: Arc::new(Flight::default()),
            completed: AtomicBool::new(false),
        };
        drop(stale);
        assert_eq!(flights.len(), 1);
        drop(first);
        assert_eq!(flights.len(), 0);
    }
}
