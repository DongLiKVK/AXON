//! Bounded backpressure concurrency limiter, circuit breaker, and guarded provider wrapper.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::types::{
    Provider, ProviderError, ProviderRequest, ProviderResponse, ProviderSourceKind, StreamEvent,
};

/// Bounded concurrency semaphore with RAII permit guards released on drop (including error/panic).
#[derive(Debug)]
pub struct BackpressureLimiter {
    max_in_flight: usize,
    state: Mutex<usize>,
    cv: Condvar,
}

impl BackpressureLimiter {
    pub fn new(max_in_flight: usize) -> Self {
        Self {
            max_in_flight: max_in_flight.max(1),
            state: Mutex::new(0),
            cv: Condvar::new(),
        }
    }

    pub fn max_in_flight(&self) -> usize {
        self.max_in_flight
    }

    pub fn in_flight(&self) -> usize {
        *self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Block until a permit is available or `cancel` is set.
    pub fn acquire<'a>(&'a self, cancel: &AtomicBool) -> Result<PermitGuard<'a>, ProviderError> {
        let mut active = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while *active >= self.max_in_flight {
            if cancel.load(Ordering::Acquire) {
                return Err(ProviderError::Cancelled);
            }
            let (guard, _) = self
                .cv
                .wait_timeout(active, Duration::from_millis(20))
                .unwrap_or_else(|e| e.into_inner());
            active = guard;
        }
        *active += 1;
        Ok(PermitGuard { limiter: self })
    }

    /// Acquire a permit immediately if below capacity, otherwise return `BackpressureExhausted`.
    pub fn try_acquire<'a>(&'a self) -> Result<PermitGuard<'a>, ProviderError> {
        let mut active = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if *active >= self.max_in_flight {
            return Err(ProviderError::BackpressureExhausted);
        }
        *active += 1;
        Ok(PermitGuard { limiter: self })
    }
}

/// RAII permit automatically releasing its slot when dropped.
#[derive(Debug)]
pub struct PermitGuard<'a> {
    limiter: &'a BackpressureLimiter,
}

impl Drop for PermitGuard<'_> {
    fn drop(&mut self) {
        let mut active = self.limiter.state.lock().unwrap_or_else(|e| e.into_inner());
        *active = active.saturating_sub(1);
        self.limiter.cv.notify_one();
    }
}

/// Circuit breaker state exposed for telemetry and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Debug)]
struct BreakerInner {
    state: CircuitState,
    consecutive_failures: u32,
    opened_at: Option<Instant>,
    half_open_probe_in_flight: bool,
}

/// Simple failure-threshold circuit breaker transitioning `Closed -> Open -> HalfOpen -> Closed`.
#[derive(Debug)]
pub struct CircuitBreaker {
    failure_threshold: u32,
    open_duration: Duration,
    inner: Mutex<BreakerInner>,
}

impl CircuitBreaker {
    pub fn new(failure_threshold: u32, open_duration_ms: u64) -> Self {
        Self {
            failure_threshold: failure_threshold.max(1),
            open_duration: Duration::from_millis(open_duration_ms.max(1)),
            inner: Mutex::new(BreakerInner {
                state: CircuitState::Closed,
                consecutive_failures: 0,
                opened_at: None,
                half_open_probe_in_flight: false,
            }),
        }
    }

    pub fn state(&self) -> CircuitState {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match inner.state {
            CircuitState::Open => {
                if inner
                    .opened_at
                    .is_some_and(|t| t.elapsed() >= self.open_duration)
                {
                    CircuitState::HalfOpen
                } else {
                    CircuitState::Open
                }
            }
            other => other,
        }
    }

    pub fn consecutive_failures(&self) -> u32 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .consecutive_failures
    }

    /// Check whether a call is currently permitted. Returns a probe flag if entering `HalfOpen`.
    pub fn before_call(&self) -> Result<bool, ProviderError> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match inner.state {
            CircuitState::Closed => Ok(false),
            CircuitState::Open => {
                let elapsed = inner.opened_at.map(|t| t.elapsed()).unwrap_or_default();
                if elapsed >= self.open_duration {
                    inner.state = CircuitState::HalfOpen;
                    inner.half_open_probe_in_flight = true;
                    Ok(true)
                } else {
                    let retry_after_ms =
                        self.open_duration.saturating_sub(elapsed).as_millis() as u64;
                    Err(ProviderError::CircuitOpen {
                        failures: inner.consecutive_failures,
                        retry_after_ms: retry_after_ms.max(1),
                    })
                }
            }
            CircuitState::HalfOpen => {
                if inner.half_open_probe_in_flight {
                    Err(ProviderError::CircuitOpen {
                        failures: inner.consecutive_failures,
                        retry_after_ms: 10,
                    })
                } else {
                    inner.half_open_probe_in_flight = true;
                    Ok(true)
                }
            }
        }
    }

    pub fn record_success(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.state = CircuitState::Closed;
        inner.consecutive_failures = 0;
        inner.opened_at = None;
        inner.half_open_probe_in_flight = false;
    }

    pub fn record_failure(&self, is_probe: bool, counts_toward_trip: bool) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if is_probe {
            inner.half_open_probe_in_flight = false;
        }
        if !counts_toward_trip {
            return;
        }
        inner.consecutive_failures = inner.consecutive_failures.saturating_add(1);
        if is_probe || inner.consecutive_failures >= self.failure_threshold {
            inner.state = CircuitState::Open;
            inner.opened_at = Some(Instant::now());
        }
    }
}

fn should_trip_breaker(err: &ProviderError) -> bool {
    match err {
        ProviderError::Timeout
        | ProviderError::StreamTruncated { .. }
        | ProviderError::Network(_) => true,
        ProviderError::HttpStatus { status, .. } => *status >= 500 || *status == 429,
        ProviderError::Cancelled
        | ProviderError::AdapterDisabled
        | ProviderError::PaidTierForbidden { .. }
        | ProviderError::ProtocolError(_)
        | ProviderError::CircuitOpen { .. }
        | ProviderError::BackpressureExhausted => false,
    }
}

/// Provider wrapper enforcing backpressure concurrency limits and circuit breaking.
#[derive(Debug)]
pub struct GuardedProvider<P: Provider> {
    inner: P,
    limiter: Arc<BackpressureLimiter>,
    breaker: Arc<CircuitBreaker>,
}

impl<P: Provider> GuardedProvider<P> {
    pub fn new(inner: P, limiter: Arc<BackpressureLimiter>, breaker: Arc<CircuitBreaker>) -> Self {
        Self {
            inner,
            limiter,
            breaker,
        }
    }

    pub fn limiter(&self) -> &Arc<BackpressureLimiter> {
        &self.limiter
    }

    pub fn breaker(&self) -> &Arc<CircuitBreaker> {
        &self.breaker
    }
}

impl<P: Provider> Provider for GuardedProvider<P> {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn source_kind(&self) -> ProviderSourceKind {
        self.inner.source_kind()
    }

    fn invoke(
        &self,
        req: &ProviderRequest,
        cancel: &AtomicBool,
        on_event: &mut dyn FnMut(&StreamEvent),
    ) -> Result<ProviderResponse, ProviderError> {
        let is_probe = self.breaker.before_call()?;
        let _permit = match self.limiter.acquire(cancel) {
            Ok(p) => p,
            Err(e) => {
                self.breaker.record_failure(is_probe, false);
                return Err(e);
            }
        };
        match self.inner.invoke(req, cancel, on_event) {
            Ok(resp) => {
                self.breaker.record_success();
                Ok(resp)
            }
            Err(err) => {
                self.breaker
                    .record_failure(is_probe, should_trip_breaker(&err));
                Err(err)
            }
        }
    }
}
