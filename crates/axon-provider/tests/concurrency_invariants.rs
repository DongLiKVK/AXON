//! Concurrent calls race for real permits and probes. Deadlines are observed
//! through the public API because the breaker owns a private Instant.
use axon_provider::{BackpressureLimiter, CircuitBreaker, CircuitState, ProviderError};
use std::sync::{Barrier, atomic::AtomicBool};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn permit_limit_is_exact_even_when_all_callers_arrive_together() {
    const WORKERS: usize = 8;
    for requested in 0..=WORKERS + 1 {
        let limiter = BackpressureLimiter::new(requested);
        let cap = requested.max(1);
        assert_eq!(limiter.max_in_flight(), cap);
        let rendezvous = Barrier::new(WORKERS + 1);
        let (observed, winners) = thread::scope(|scope| {
            let workers: Vec<_> = (0..WORKERS)
                .map(|_| {
                    scope.spawn(|| {
                        rendezvous.wait();
                        let permit = limiter.try_acquire();
                        // Hold successful permits until every caller has tried.
                        rendezvous.wait();
                        rendezvous.wait();
                        match permit {
                            Ok(_guard) => 1,
                            Err(ProviderError::BackpressureExhausted) => 0,
                            Err(e) => panic!("unexpected error {e:?}"),
                        }
                    })
                })
                .collect();
            rendezvous.wait();
            rendezvous.wait();
            let observed = limiter.in_flight();
            rendezvous.wait();
            (
                observed,
                workers
                    .into_iter()
                    .map(|h| h.join().unwrap())
                    .sum::<usize>(),
            )
        });
        assert_eq!(winners, cap.min(WORKERS));
        assert_eq!(observed, winners);
        assert_eq!(limiter.in_flight(), 0);
    }
}

#[test]
fn unwind_returns_every_permit() {
    let limiter = BackpressureLimiter::new(3);
    let cancel = AtomicBool::new(false);
    thread::scope(|scope| {
        let failed = scope
            .spawn(|| {
                let _first = limiter.acquire(&cancel).unwrap();
                let _second = limiter.try_acquire().unwrap();
                let _third = limiter.acquire(&cancel).unwrap();
                panic!("injected unwind");
            })
            .join()
            .unwrap_err();
        assert_eq!(failed.downcast_ref::<&str>(), Some(&"injected unwind"));
    });
    assert_eq!(limiter.in_flight(), 0);
    let permits: Vec<_> = (0..3).map(|_| limiter.try_acquire().unwrap()).collect();
    assert!(matches!(
        limiter.try_acquire(),
        Err(ProviderError::BackpressureExhausted)
    ));
    assert!(matches!(
        limiter.acquire(&AtomicBool::new(true)),
        Err(ProviderError::Cancelled)
    ));
    drop(permits);
    assert_eq!(limiter.in_flight(), 0);
}

#[test]
fn closed_threshold_and_reset_exhaustive_small_histories() {
    for threshold in 0..=4u32 {
        // Every length-five sequence of success, counted and uncounted error.
        for mut word in 0..3usize.pow(5) {
            let breaker = CircuitBreaker::new(threshold, 60_000);
            let mut failures = 0;
            for _ in 0..5 {
                assert!(!breaker.before_call().unwrap());
                match word % 3 {
                    0 => {
                        breaker.record_success();
                        failures = 0;
                    }
                    1 => {
                        breaker.record_failure(false, true);
                        failures += 1;
                    }
                    _ => breaker.record_failure(false, false),
                }
                word /= 3;
                assert_eq!(breaker.consecutive_failures(), failures);
                if failures == threshold.max(1) {
                    assert_eq!(breaker.state(), CircuitState::Open);
                    assert!(
                        matches!(breaker.before_call(),Err(ProviderError::CircuitOpen{failures:f,retry_after_ms:1..=60_000}) if f==failures)
                    );
                    break;
                }
                assert_eq!(breaker.state(), CircuitState::Closed);
            }
        }
    }
}

fn await_probe(b: &CircuitBreaker, duration: Duration, earliest: Instant, latest: Instant) {
    // Bracket opened_at and the call. An OS context switch straddling
    // the deadline permits either answer. Outside it there is only one.
    loop {
        let before = Instant::now();
        let result = b.before_call();
        let after = Instant::now();
        match result {
            Ok(true) => {
                assert!(after >= earliest + duration, "probe was granted too early");
                assert_eq!(b.state(), CircuitState::HalfOpen);
                return;
            }
            Err(ProviderError::CircuitOpen { retry_after_ms, .. }) => {
                assert!(before < latest + duration, "probe was refused after expiry");
                assert!((1..=duration.as_millis() as u64).contains(&retry_after_ms));
                thread::sleep(Duration::from_millis(retry_after_ms));
            }
            other => panic!("unexpected result {other:?}"),
        }
    }
}

#[test]
fn expiry_one_probe_and_every_probe_outcome() {
    for ms in [0, 1, 3, 10] {
        let duration = Duration::from_millis(ms.max(1));
        for counted in [false, true] {
            let b = CircuitBreaker::new(1, ms);
            let start = Instant::now();
            b.record_failure(false, true);
            await_probe(&b, duration, start, Instant::now());
            assert!(matches!(
                b.before_call(),
                Err(ProviderError::CircuitOpen { failures: 1, .. })
            ));
            let again = Instant::now();
            b.record_failure(true, counted);
            if counted {
                assert_eq!(b.consecutive_failures(), 2);
                await_probe(&b, duration, again, Instant::now());
            } else {
                assert_eq!(b.consecutive_failures(), 1);
                assert_eq!(b.state(), CircuitState::HalfOpen);
                assert!(b.before_call().unwrap());
            }
            b.record_success();
            assert_eq!(b.state(), CircuitState::Closed);
            assert_eq!(b.consecutive_failures(), 0);
            assert!(!b.before_call().unwrap());
        }
    }
}

#[test]
fn half_open_concurrent_probe_is_exclusive() {
    let b = CircuitBreaker::new(1, 1);
    b.record_failure(false, true);
    let start = Barrier::new(8);
    let after = Instant::now() + Duration::from_millis(1);
    while Instant::now() < after {
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(b.state(), CircuitState::HalfOpen);
    let probes = thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    match b.before_call() {
                        Ok(true) => 1,
                        Err(ProviderError::CircuitOpen { .. }) => 0,
                        other => panic!("unexpected result {other:?}"),
                    }
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|h| h.join().unwrap())
            .sum::<usize>()
    });
    assert_eq!(probes, 1);
    b.record_success();
    assert_eq!(b.state(), CircuitState::Closed);
}
