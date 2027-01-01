//! Retry and timeout utilities for transient failures.
//!
//! Trimmed from webtor-rs `webtor/src/retry.rs` (MIT) for the WASM-only
//! Snowflake transport.

use crate::error::{Result, TorError};
use std::future::Future;
use std::time::Duration;
use tracing::{debug, warn};

/// Configuration for retry behavior with exponential backoff
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    /// Maximum number of attempts (including the first one)
    pub max_attempts: u32,
    /// Initial delay between retries
    pub initial_delay: Duration,
    /// Maximum delay between retries (caps exponential growth)
    pub max_delay: Duration,
    /// Multiplier for exponential backoff (typically 2.0)
    pub backoff_factor: f64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_delay: Duration::from_millis(1000),
            max_delay: Duration::from_secs(30),
            backoff_factor: 2.0,
        }
    }
}

impl RetryPolicy {
    /// Policy for network operations (Snowflake broker, WebRTC connections)
    pub fn network() -> Self {
        Self {
            max_attempts: 5,
            initial_delay: Duration::from_millis(2000),
            max_delay: Duration::from_secs(30),
            backoff_factor: 1.5,
        }
    }

    /// Set max attempts
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    /// Calculate delay for a given attempt (1-indexed)
    fn delay_for_attempt(&self, attempt: u32) -> Duration {
        if attempt <= 1 {
            return Duration::ZERO;
        }
        let multiplier = self.backoff_factor.powi((attempt - 2) as i32);
        let delay_ms = (self.initial_delay.as_millis() as f64 * multiplier) as u64;
        Duration::from_millis(delay_ms).min(self.max_delay)
    }
}

/// Execute an async operation with retry and exponential backoff.
pub async fn retry_with_backoff<F, Fut, T>(
    operation_name: &str,
    policy: RetryPolicy,
    is_retryable: impl Fn(&TorError) -> bool,
    mut operation: F,
) -> Result<T>
where
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    debug_assert!(policy.max_attempts > 0, "max_attempts must be >= 1");
    if policy.max_attempts == 0 {
        return Err(TorError::Internal(format!(
            "{}: invalid retry policy (max_attempts = 0)",
            operation_name
        )));
    }

    for attempt in 1..=policy.max_attempts {
        let delay = policy.delay_for_attempt(attempt);
        if !delay.is_zero() {
            debug!(
                "{}: waiting {:?} before attempt {}/{}",
                operation_name, delay, attempt, policy.max_attempts
            );
            sleep(delay).await;
        }

        debug!(
            "{}: attempt {}/{}",
            operation_name, attempt, policy.max_attempts
        );

        match operation(attempt).await {
            Ok(result) => {
                if attempt > 1 {
                    debug!("{}: succeeded on attempt {}", operation_name, attempt);
                }
                return Ok(result);
            }
            Err(e) => {
                let can_retry = attempt < policy.max_attempts && is_retryable(&e);

                if can_retry {
                    warn!(
                        "{}: attempt {}/{} failed (retryable): {}",
                        operation_name, attempt, policy.max_attempts, e
                    );
                } else {
                    if attempt == policy.max_attempts && is_retryable(&e) {
                        warn!(
                            "{}: all {} attempts exhausted, last error: {}",
                            operation_name, policy.max_attempts, e
                        );
                    }
                    return Err(e);
                }
            }
        }
    }

    unreachable!("retry loop should always return from inside the loop")
}

/// Sleep on the browser event loop.
pub async fn sleep(duration: Duration) {
    let ms = duration.as_millis().min(u32::MAX as u128) as u32;
    gloo_timers::future::TimeoutFuture::new(ms).await;
}

/// Execute a future with a timeout, returning TorError::Timeout on expiry.
pub async fn with_timeout<F, T>(duration: Duration, operation_name: &str, future: F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    use futures::future::{select, Either};
    use std::pin::pin;

    let ms = duration.as_millis().min(u32::MAX as u128) as u32;
    let timeout_fut = gloo_timers::future::TimeoutFuture::new(ms);
    let operation_fut = pin!(future);
    let timeout_fut = pin!(timeout_fut);

    match select(operation_fut, timeout_fut).await {
        Either::Left((result, _)) => result,
        Either::Right((_, _)) => Err(TorError::timeout(format!(
            "{} timed out after {:?}",
            operation_name, duration
        ))),
    }
}
