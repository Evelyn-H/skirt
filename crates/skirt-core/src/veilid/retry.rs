//! bounded retries for veilid api calls.
//!
//! only transient veilid errors are retried, others fail immediately.

use std::future::Future;
use std::time::{Duration, Instant};

use veilid_core::VeilidAPIError;

/// retry policy for one operation.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RetryPolicy {
    /// max wall clock time for starting another attempt.
    /// an attempt already in flight may run a little past it.
    total: Duration,
    /// max number of attempts.
    max_attempts: Option<u32>,
    /// delay before the second attempt.
    initial_backoff: Duration,
    /// upper bound for the backoff delay.
    max_backoff: Duration,
    /// backoff growth per attempt.
    multiplier: f64,
}

impl RetryPolicy {
    /// route allocation: max three attempts, slightly more spaced out.
    pub(crate) const ALLOC: Self = Self {
        total: Duration::from_secs(15),
        max_attempts: Some(3),
        initial_backoff: Duration::from_millis(500),
        max_backoff: Duration::from_secs(2),
        multiplier: 1.5,
    };

    /// control rpc operations (`app_call`): quick initial retries, no cap, high backoff growth.
    pub(crate) const RPC: Self = Self {
        total: Duration::from_secs(15),
        max_attempts: None,
        initial_backoff: Duration::from_millis(200),
        max_backoff: Duration::from_secs(2),
        multiplier: 2.0,
    };

    /// dht operations: same budget, slower initial backoff and gentler growth.
    pub(crate) const DHT: Self = Self {
        total: Duration::from_secs(15),
        max_attempts: None,
        initial_backoff: Duration::from_millis(500),
        max_backoff: Duration::from_secs(3),
        multiplier: 1.5,
    };
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RetryError {
    /// the error was not retryable.
    #[error(transparent)]
    NonRetryable(#[from] VeilidAPIError),
    /// every retry failed, or the budget ran out.
    /// includes the last error for more detail.
    #[error("gave up after {attempts} attempts: {last}")]
    Exhausted { attempts: u32, last: VeilidAPIError },
}

/// runs `op` until it succeeds, fails with a non-retryable error, or the policy runs out.
pub(crate) async fn with_retry<T, F, Fut>(
    label: &str,
    policy: RetryPolicy,
    mut op: F,
) -> Result<T, RetryError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, VeilidAPIError>>,
{
    let started = Instant::now();
    let mut backoff = policy.initial_backoff;
    let mut attempts: u32 = 0;

    loop {
        attempts += 1;
        match op().await {
            Ok(value) => return Ok(value),
            Err(error) if !is_retryable(&error) => return Err(RetryError::NonRetryable(error)),
            Err(error) => {
                let capped = policy.max_attempts.is_some_and(|max| attempts >= max);
                let spent = started.elapsed() + backoff >= policy.total;
                if capped || spent {
                    tracing::warn!(
                        label,
                        attempts,
                        error = %error,
                        "giving up on retry"
                    );
                    return Err(RetryError::Exhausted {
                        attempts,
                        last: error,
                    });
                }
                tracing::warn!(
                    label,
                    attempt = attempts,
                    delay_ms = backoff.as_millis(),
                    error = %error,
                    "retrying"
                );
                tokio::time::sleep(backoff).await;
                backoff = Duration::from_secs_f64(
                    (backoff.as_secs_f64() * policy.multiplier)
                        .min(policy.max_backoff.as_secs_f64()),
                );
            }
        }
    }
}

/// checks if this is a transient or terminal error.
fn is_retryable(error: &VeilidAPIError) -> bool {
    matches!(
        error,
        VeilidAPIError::TryAgain { .. }
            | VeilidAPIError::Timeout
            | VeilidAPIError::NoConnection { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const FAST: RetryPolicy = RetryPolicy {
        total: Duration::from_secs(5),
        max_attempts: None,
        initial_backoff: Duration::from_millis(1),
        max_backoff: Duration::from_millis(2),
        multiplier: 2.0,
    };

    fn timeout() -> VeilidAPIError {
        VeilidAPIError::Timeout
    }

    #[tokio::test]
    async fn returns_first_success() {
        let mut calls = 0;
        let result: Result<u32, _> = with_retry("test", FAST, || {
            calls += 1;
            async { Ok(7) }
        })
        .await;
        assert_eq!(result.unwrap(), 7);
        assert_eq!(calls, 1);
    }

    #[tokio::test]
    async fn retries_transient_errors() {
        let mut calls = 0;
        let result = with_retry("test", FAST, || {
            calls += 1;
            let third = calls >= 3;
            async move {
                if third {
                    Ok(())
                } else {
                    Err(VeilidAPIError::TryAgain {
                        message: "later".into(),
                    })
                }
            }
        })
        .await;
        assert!(result.is_ok());
        assert_eq!(calls, 3);
    }

    #[tokio::test]
    async fn does_not_retry_hard_errors() {
        let mut calls = 0;
        let result: Result<(), _> = with_retry("test", FAST, || {
            calls += 1;
            async { Err(VeilidAPIError::Shutdown) }
        })
        .await;
        assert!(matches!(result, Err(RetryError::NonRetryable(_))));
        assert_eq!(calls, 1);
    }

    #[tokio::test]
    async fn stops_at_max_attempts() {
        let policy = RetryPolicy {
            max_attempts: Some(3),
            ..FAST
        };
        let mut calls = 0;
        let result: Result<(), _> = with_retry("test", policy, || {
            calls += 1;
            async { Err(timeout()) }
        })
        .await;
        assert!(matches!(
            result,
            Err(RetryError::Exhausted { attempts: 3, .. })
        ));
        assert_eq!(calls, 3);
    }

    #[tokio::test]
    async fn stops_when_budget_is_spent() {
        let policy = RetryPolicy {
            total: Duration::from_millis(5),
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(10),
            ..FAST
        };
        let mut calls = 0;
        let result: Result<(), _> = with_retry("test", policy, || {
            calls += 1;
            async { Err(timeout()) }
        })
        .await;
        assert!(matches!(
            result,
            Err(RetryError::Exhausted { attempts: 1, .. })
        ));
        assert_eq!(calls, 1);
    }
}
