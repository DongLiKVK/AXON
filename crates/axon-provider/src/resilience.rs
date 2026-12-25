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
        loop {
            if cancel.load(Ordering::Acquire) {
                if *active < self.max_in_flight {
                    self.cv.notify_one();
                }
                return Err(ProviderError::Cancelled);
            }
            if *active < self.max_in_flight {
                *active += 1;
                return Ok(PermitGuard { limiter: self });
            }
            let (guard, _) = self
                .cv
                .wait_timeout(active, Duration::from_millis(20))
                .unwrap_or_else(|e| e.into_inner());
            active = guard;
        }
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
                        u64::try_from(self.open_duration.saturating_sub(elapsed).as_millis())
                            .unwrap_or(u64::MAX);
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
            inner.half_open_probe_in_flight = false;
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

struct ProbeGuard<'a> {
    breaker: &'a CircuitBreaker,
    active: bool,
}

impl<'a> ProbeGuard<'a> {
    fn new(breaker: &'a CircuitBreaker, is_probe: bool) -> Self {
        Self {
            breaker,
            active: is_probe,
        }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for ProbeGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.breaker.record_failure(true, false);
        }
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
        let mut probe_guard = ProbeGuard::new(&self.breaker, is_probe);
        let _permit = self.limiter.acquire(cancel)?;
        match self.inner.invoke(req, cancel, on_event) {
            Ok(resp) => {
                probe_guard.disarm();
                self.breaker.record_success();
                Ok(resp)
            }
            Err(err) => {
                probe_guard.disarm();
                self.breaker
                    .record_failure(is_probe, should_trip_breaker(&err));
                Err(err)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::UsageReport;
    use std::collections::VecDeque;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::thread;

    enum ScriptedOutcome {
        Ok(&'static str),
        Err(ProviderError),
        Panic(&'static str),
    }

    struct ScriptedProvider {
        outcomes: Mutex<VecDeque<ScriptedOutcome>>,
    }

    impl ScriptedProvider {
        fn new(outcomes: Vec<ScriptedOutcome>) -> Self {
            Self {
                outcomes: Mutex::new(outcomes.into()),
            }
        }
    }

    impl Provider for ScriptedProvider {
        fn name(&self) -> &str {
            "scripted"
        }

        fn source_kind(&self) -> ProviderSourceKind {
            ProviderSourceKind::Mock
        }

        fn invoke(
            &self,
            req: &ProviderRequest,
            _cancel: &AtomicBool,
            _on_event: &mut dyn FnMut(&StreamEvent),
        ) -> Result<ProviderResponse, ProviderError> {
            let next = self
                .outcomes
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_front()
                .expect("scripted outcome");
            match next {
                ScriptedOutcome::Ok(text) => Ok(ProviderResponse {
                    request_id: req.request_id.clone(),
                    response_id: "resp-1".into(),
                    model: req.model.clone(),
                    source_kind: ProviderSourceKind::Mock,
                    text: text.into(),
                    finish_reason: "stop".into(),
                    usage: UsageReport::unknown("mock"),
                    latency_ms: 1,
                    deduplicated_chunks: 0,
                    stream_events: Vec::new(),
                }),
                ScriptedOutcome::Err(err) => Err(err),
                ScriptedOutcome::Panic(msg) => panic!("{msg}"),
            }
        }
    }

    #[test]
    fn breaker_half_open_probe_failure_reopens_and_blocks_until_expiry() {
        let breaker = CircuitBreaker::new(2, 40);
        assert_eq!(breaker.state(), CircuitState::Closed);

        assert!(!breaker.before_call().unwrap());
        breaker.record_failure(false, true);
        assert_eq!(breaker.state(), CircuitState::Closed);
        assert_eq!(breaker.consecutive_failures(), 1);

        assert!(!breaker.before_call().unwrap());
        breaker.record_failure(false, true);
        assert_eq!(breaker.state(), CircuitState::Open);
        assert_eq!(breaker.consecutive_failures(), 2);

        thread::sleep(Duration::from_millis(50));
        assert_eq!(breaker.state(), CircuitState::HalfOpen);
        assert!(breaker.before_call().unwrap());
        assert!(matches!(
            breaker.before_call(),
            Err(ProviderError::CircuitOpen { failures: 2, .. })
        ));

        // Half-open probe failure must immediately re-open the breaker and block callers.
        breaker.record_failure(true, true);
        assert_eq!(breaker.state(), CircuitState::Open);
        assert_eq!(breaker.consecutive_failures(), 3);
        assert!(matches!(
            breaker.before_call(),
            Err(ProviderError::CircuitOpen { failures: 3, .. })
        ));

        // After the new open window expires, a successful probe closes and resets the breaker.
        thread::sleep(Duration::from_millis(50));
        assert_eq!(breaker.state(), CircuitState::HalfOpen);
        assert!(breaker.before_call().unwrap());
        breaker.record_success();
        assert_eq!(breaker.state(), CircuitState::Closed);
        assert_eq!(breaker.consecutive_failures(), 0);
    }

    #[test]
    fn backpressure_permit_saturation_blocks_and_releases_on_drop_and_cancel() {
        let limiter = Arc::new(BackpressureLimiter::new(2));
        let pre_cancelled = AtomicBool::new(true);
        assert!(matches!(
            limiter.acquire(&pre_cancelled),
            Err(ProviderError::Cancelled)
        ));
        assert_eq!(limiter.in_flight(), 0);

        let p1 = limiter.try_acquire().unwrap();
        let p2 = limiter.try_acquire().unwrap();
        assert_eq!(limiter.in_flight(), 2);
        assert!(matches!(
            limiter.try_acquire(),
            Err(ProviderError::BackpressureExhausted)
        ));
        assert!(matches!(
            limiter.acquire(&pre_cancelled),
            Err(ProviderError::Cancelled)
        ));
        assert_eq!(limiter.in_flight(), 2);

        let limiter_t = limiter.clone();
        let acquired = Arc::new(AtomicBool::new(false));
        let acquired_t = acquired.clone();
        let waiter = thread::spawn(move || {
            let cancel = AtomicBool::new(false);
            let permit = limiter_t.acquire(&cancel).unwrap();
            acquired_t.store(true, Ordering::Release);
            drop(permit);
        });

        thread::sleep(Duration::from_millis(25));
        assert!(!acquired.load(Ordering::Acquire));

        drop(p1);
        waiter.join().unwrap();
        assert!(acquired.load(Ordering::Acquire));
        assert_eq!(limiter.in_flight(), 1);

        drop(p2);
        assert_eq!(limiter.in_flight(), 0);
    }

    #[test]
    fn guarded_provider_releases_permit_and_half_open_probe_on_panic_and_error() {
        let limiter = Arc::new(BackpressureLimiter::new(1));
        let breaker = Arc::new(CircuitBreaker::new(1, 30));
        let provider = GuardedProvider::new(
            ScriptedProvider::new(vec![
                ScriptedOutcome::Err(ProviderError::HttpStatus {
                    status: 503,
                    body: "busy".into(),
                }),
                ScriptedOutcome::Panic("probe panic"),
                ScriptedOutcome::Err(ProviderError::Timeout),
                ScriptedOutcome::Ok("recovered"),
            ]),
            limiter.clone(),
            breaker.clone(),
        );
        let req = ProviderRequest::simple("r1", "mock", "hello");
        let cancel = AtomicBool::new(false);

        // Initial 503 trips breaker and releases permit.
        let err = provider.invoke(&req, &cancel, &mut |_| {}).unwrap_err();
        assert!(matches!(err, ProviderError::HttpStatus { status: 503, .. }));
        assert_eq!(limiter.in_flight(), 0);
        assert_eq!(breaker.state(), CircuitState::Open);

        // Wait for HalfOpen; probe panics -> permit AND probe slot must both be released.
        thread::sleep(Duration::from_millis(40));
        assert_eq!(breaker.state(), CircuitState::HalfOpen);
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            let _ = provider.invoke(&req, &cancel, &mut |_| {});
        }));
        assert!(panicked.is_err());
        assert_eq!(limiter.in_flight(), 0);
        assert_eq!(breaker.state(), CircuitState::HalfOpen);

        // Next half-open probe fails with Timeout -> breaker re-opens and permit is released.
        let err = provider.invoke(&req, &cancel, &mut |_| {}).unwrap_err();
        assert!(matches!(err, ProviderError::Timeout));
        assert_eq!(limiter.in_flight(), 0);
        assert_eq!(breaker.state(), CircuitState::Open);

        // After open duration elapses again, probe succeeds -> breaker closes.
        thread::sleep(Duration::from_millis(40));
        let resp = provider.invoke(&req, &cancel, &mut |_| {}).unwrap();
        assert_eq!(resp.text, "recovered");
        assert_eq!(limiter.in_flight(), 0);
        assert_eq!(breaker.state(), CircuitState::Closed);
    }
}
