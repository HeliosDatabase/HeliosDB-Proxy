//! What the accept loops do when `accept` fails.

use std::io::{Error, ErrorKind};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;

/// How long a loop waits after an error of the proxy itself. Out of file
/// descriptors or memory, the connection stays in the listen queue and the
/// next `accept` fails at once: without a pause the loop takes a whole CPU.
const PAUSE: Duration = Duration::from_millis(50);

/// At most one line of the log per this time tells about such errors.
const LOG_EVERY: Duration = Duration::from_secs(1);

/// The errors of one listener.
pub(crate) struct AcceptErrors {
    listener: &'static str,
    /// When the last line was logged, and how many errors came since.
    logged: Mutex<(Option<Instant>, u64)>,
}

impl AcceptErrors {
    /// `listener` names the listener in the log.
    pub(crate) fn new(listener: &'static str) -> Self {
        Self {
            listener,
            logged: Mutex::new((None, 0)),
        }
    }

    /// Log `error` and wait until `accept` is worth another try.
    pub(crate) async fn settle(&self, error: &Error) {
        if matches!(
            error.kind(),
            ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset | ErrorKind::Interrupted
        ) {
            // That client is gone; the next one may be waiting.
            tracing::debug!(listener = self.listener, %error, "accept error");
            return;
        }
        if let Some(errors) = self.due() {
            tracing::error!(
                listener = self.listener,
                %error,
                errors,
                "cannot accept connections"
            );
        }
        tokio::time::sleep(PAUSE).await;
    }

    /// Count an error; the errors since the last line of the log when the next
    /// line is due.
    fn due(&self) -> Option<u64> {
        let mut logged = self.logged.lock();
        logged.1 += 1;
        if logged.0.is_some_and(|at| at.elapsed() < LOG_EVERY) {
            return None;
        }
        logged.0 = Some(Instant::now());
        Some(std::mem::take(&mut logged.1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn an_error_of_the_proxy_pauses_the_loop() {
        let errors = AcceptErrors::new("test");
        let start = Instant::now();
        // EMFILE: too many open files.
        errors.settle(&Error::from_raw_os_error(24)).await;
        assert_eq!(start.elapsed(), PAUSE);
    }

    #[tokio::test(start_paused = true)]
    async fn errors_are_logged_once_a_second() {
        let errors = AcceptErrors::new("test");
        assert_eq!(errors.due(), Some(1));
        assert_eq!((errors.due(), errors.due()), (None, None));
        tokio::time::advance(LOG_EVERY).await;
        assert_eq!(errors.due(), Some(3), "with the ones not logged");
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_that_left_does_not_hold_up_the_next_one() {
        let errors = AcceptErrors::new("test");
        let start = Instant::now();
        errors
            .settle(&Error::from(ErrorKind::ConnectionAborted))
            .await;
        assert_eq!(start.elapsed(), Duration::ZERO);
    }
}
