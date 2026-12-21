use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CircuitBreakerState {
    Closed,
    Open,
    HalfOpen,
}

/// Permission to send one request to Redis, issued by [`CircuitBreaker::admit`].
///
/// The generation ties the request's outcome to the breaker state it was
/// admitted under: an outcome that arrives after the state has changed is
/// ignored, so a slow request from before the breaker opened cannot close it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Ticket {
    generation: u64,
    probe: bool,
}

#[derive(Debug)]
pub(crate) struct CircuitBreaker {
    state: CircuitBreakerState,
    generation: u64,
    failure_count: u32,
    opened_at: Option<Instant>,
    probe_in_flight: bool,
    failure_threshold: u32,
    open_timeout: Duration,
}

impl CircuitBreaker {
    pub(crate) fn new(failure_threshold: u32, open_timeout: Duration) -> Self {
        Self {
            state: CircuitBreakerState::Closed,
            generation: 0,
            failure_count: 0,
            opened_at: None,
            probe_in_flight: false,
            failure_threshold: failure_threshold.max(1),
            open_timeout,
        }
    }

    /// Decide whether a request may go to Redis. `None` means use the fallback.
    pub(crate) fn admit(&mut self) -> Option<Ticket> {
        match self.state {
            CircuitBreakerState::Closed => Some(self.ticket(false)),
            CircuitBreakerState::Open => {
                if self.open_timeout_elapsed() {
                    self.transition(CircuitBreakerState::HalfOpen);
                    self.probe_in_flight = true;
                    Some(self.ticket(true))
                } else {
                    None
                }
            }
            CircuitBreakerState::HalfOpen => {
                if self.probe_in_flight {
                    None
                } else {
                    self.probe_in_flight = true;
                    Some(self.ticket(true))
                }
            }
        }
    }

    pub(crate) fn on_success(&mut self, ticket: Ticket) {
        if ticket.generation != self.generation {
            return;
        }
        match self.state {
            CircuitBreakerState::Closed => self.failure_count = 0,
            CircuitBreakerState::HalfOpen if ticket.probe => {
                self.transition(CircuitBreakerState::Closed)
            }
            _ => {}
        }
    }

    pub(crate) fn on_failure(&mut self, ticket: Ticket) {
        if ticket.generation != self.generation {
            return;
        }
        match self.state {
            CircuitBreakerState::Closed => {
                self.failure_count += 1;
                if self.failure_count >= self.failure_threshold {
                    self.transition(CircuitBreakerState::Open);
                }
            }
            CircuitBreakerState::HalfOpen if ticket.probe => {
                self.transition(CircuitBreakerState::Open)
            }
            _ => {}
        }
    }

    /// The request was dropped before it finished (e.g. the caller's future
    /// was cancelled). Frees the probe slot so another request can probe.
    pub(crate) fn on_abandoned(&mut self, ticket: Ticket) {
        if ticket.generation == self.generation
            && ticket.probe
            && self.state == CircuitBreakerState::HalfOpen
        {
            self.probe_in_flight = false;
        }
    }

    /// State as callers would experience it now: an open breaker whose
    /// timeout has elapsed reports half-open, since the next request probes.
    pub(crate) fn effective_state(&self) -> CircuitBreakerState {
        if self.state == CircuitBreakerState::Open && self.open_timeout_elapsed() {
            CircuitBreakerState::HalfOpen
        } else {
            self.state
        }
    }

    fn open_timeout_elapsed(&self) -> bool {
        self.opened_at
            .is_some_and(|t| t.elapsed() >= self.open_timeout)
    }

    fn ticket(&self, probe: bool) -> Ticket {
        Ticket {
            generation: self.generation,
            probe,
        }
    }

    fn transition(&mut self, to: CircuitBreakerState) {
        self.state = to;
        self.generation += 1;
        self.failure_count = 0;
        self.probe_in_flight = false;
        self.opened_at = (to == CircuitBreakerState::Open).then(Instant::now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const THRESHOLD: u32 = 5;
    const TIMEOUT: Duration = Duration::from_secs(30);

    fn breaker() -> CircuitBreaker {
        CircuitBreaker::new(THRESHOLD, TIMEOUT)
    }

    fn fail_n(cb: &mut CircuitBreaker, n: u32) {
        for _ in 0..n {
            let t = cb.admit().expect("closed breaker admits");
            cb.on_failure(t);
        }
    }

    fn open_then_expire(cb: &mut CircuitBreaker) {
        fail_n(cb, THRESHOLD);
        assert_eq!(cb.state, CircuitBreakerState::Open);
        cb.opened_at = Some(Instant::now() - TIMEOUT - Duration::from_secs(1));
    }

    #[test]
    fn opens_after_threshold() {
        let mut cb = breaker();
        fail_n(&mut cb, THRESHOLD - 1);
        assert_eq!(cb.state, CircuitBreakerState::Closed);
        fail_n(&mut cb, 1);
        assert_eq!(cb.state, CircuitBreakerState::Open);
        assert!(cb.admit().is_none());
    }

    #[test]
    fn success_resets_failure_count_when_closed() {
        let mut cb = breaker();
        fail_n(&mut cb, THRESHOLD - 1);
        let t = cb.admit().unwrap();
        cb.on_success(t);
        fail_n(&mut cb, THRESHOLD - 1);
        assert_eq!(cb.state, CircuitBreakerState::Closed);
    }

    #[test]
    fn admits_single_probe_after_timeout() {
        let mut cb = breaker();
        open_then_expire(&mut cb);
        assert_eq!(cb.effective_state(), CircuitBreakerState::HalfOpen);

        let probe = cb.admit().expect("first request probes");
        assert_eq!(cb.state, CircuitBreakerState::HalfOpen);
        assert!(cb.admit().is_none(), "only one probe at a time");

        cb.on_success(probe);
        assert_eq!(cb.state, CircuitBreakerState::Closed);
    }

    #[test]
    fn failed_probe_reopens() {
        let mut cb = breaker();
        open_then_expire(&mut cb);
        let probe = cb.admit().unwrap();
        cb.on_failure(probe);
        assert_eq!(cb.state, CircuitBreakerState::Open);
        assert!(cb.admit().is_none());
    }

    #[test]
    fn abandoned_probe_frees_the_slot() {
        let mut cb = breaker();
        open_then_expire(&mut cb);
        let probe = cb.admit().unwrap();
        cb.on_abandoned(probe);

        let next = cb.admit().expect("another request may probe");
        cb.on_success(next);
        assert_eq!(cb.state, CircuitBreakerState::Closed);
    }

    #[test]
    fn late_success_from_before_opening_is_ignored() {
        let mut cb = breaker();
        let slow = cb.admit().unwrap(); // admitted while closed
        fail_n(&mut cb, THRESHOLD);
        assert_eq!(cb.state, CircuitBreakerState::Open);

        cb.on_success(slow);
        assert_eq!(cb.state, CircuitBreakerState::Open);
    }

    #[test]
    fn late_failure_does_not_reopen_a_recovered_breaker() {
        let mut cb = breaker();
        let slow = cb.admit().unwrap();
        open_then_expire(&mut cb);
        let probe = cb.admit().unwrap();
        cb.on_success(probe);
        assert_eq!(cb.state, CircuitBreakerState::Closed);

        cb.on_failure(slow);
        assert_eq!(cb.failure_count, 0);
    }
}
