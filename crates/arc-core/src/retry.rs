//! # Transient-error retry
//!
//! [`RetryPolicy`] decides how often, and after how long a pause, the
//! [`CommandBus`](crate::command_bus::CommandBus) runs a command again when it failed only
//! because the database lost a race with another writer
//! ([`EventStoreError::Transient`](crate::event_store::EventStoreError::Transient): SQLite
//! `BUSY`/`LOCKED`, PostgreSQL 40001, 40P01 or 55P03). Each attempt reloads the aggregate,
//! runs its `handle` again and appends again, so `handle` may run more than once for one
//! dispatch and should be free of side effects.
//!
//! A [`ConcurrencyConflict`](crate::event_store::EventStoreError::ConcurrencyConflict) is
//! never retried, nor is any other error.
//!
//! Pauses grow exponentially with "equal jitter": before retry `n` (counted from 0) the bus
//! sleeps between `d / 2` and `d`, where `d = min(base * 2^n, max_delay)`. Retrying stops after
//! `max_retries` retries, or earlier when the next pause would end past `budget` measured from
//! the first attempt.

use std::future::Future;
use std::hash::{BuildHasher, RandomState};
use std::time::Duration;

use thiserror::Error;
use tokio::time::Instant;

use crate::command_bus::CommandBusResult;

/// Retries after the first attempt, by default.
pub const DEFAULT_MAX_RETRIES: u32 = 5;
/// The pause before the first retry is at most this, by default.
pub const DEFAULT_BASE_DELAY: Duration = Duration::from_millis(10);
/// No pause is longer than this, by default.
pub const DEFAULT_MAX_DELAY: Duration = Duration::from_millis(500);
/// No retry starts a pause that would end later than this after the first attempt, by default.
pub const DEFAULT_BUDGET: Duration = Duration::from_millis(15_000);

/// Retries after the first attempt (`0..=20`; `0` turns retrying off).
pub const ENV_ATTEMPTS: &str = "ARC_BUSY_RETRY_ATTEMPTS";
/// Longest pause in milliseconds (`1..=10000`, at least the 10 ms base).
pub const ENV_MAX_MS: &str = "ARC_BUSY_RETRY_MAX_MS";
/// Milliseconds from the first attempt after which no retry starts (`1..=600000`). The last
/// attempt can add up to the database's busy or lock timeout.
pub const ENV_BUDGET_MS: &str = "ARC_BUSY_RETRY_BUDGET_MS";

const MAX_RETRIES_LIMIT: u32 = 20;
const MAX_DELAY_LIMIT_MS: u64 = 10_000;
const BUDGET_LIMIT_MS: u64 = 600_000;

/// An invalid retry setting.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid {setting}={value}: {reason}")]
pub struct RetryConfigError {
    /// The setting's environment variable name.
    pub setting: &'static str,
    /// The value given.
    pub value: String,
    /// What is wrong with it.
    pub reason: String,
}

impl RetryConfigError {
    fn new(setting: &'static str, value: impl ToString, reason: impl Into<String>) -> Self {
        Self {
            setting,
            value: value.to_string(),
            reason: reason.into(),
        }
    }
}

/// How the command bus retries a command that failed with a transient database error.
///
/// [`RetryPolicy::default`] is on: 5 retries, 10 ms base, 500 ms cap, 15 s budget.
///
/// Pausing between attempts needs a Tokio runtime with the time driver enabled (for example `enable_all()`); on a runtime without it the first pause panics, so build the runtime that way or use `RetryPolicy::disabled()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Retries after the first attempt; `0` turns retrying off.
    pub max_retries: u32,
    /// The longest pause before the first retry; it doubles for each later one.
    pub base: Duration,
    /// No pause is longer than this.
    pub max_delay: Duration,
    /// Retrying stops when the next pause would end later than this after the first attempt.
    /// The last attempt itself can run past it (up to the database's busy or lock timeout).
    pub budget: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: DEFAULT_MAX_RETRIES,
            base: DEFAULT_BASE_DELAY,
            max_delay: DEFAULT_MAX_DELAY,
            budget: DEFAULT_BUDGET,
        }
    }
}

impl RetryPolicy {
    /// No retries: every command runs once.
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            max_retries: 0,
            ..Self::default()
        }
    }

    /// Whether any retry can happen.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.max_retries > 0
    }

    /// The policy from validated settings: `attempts` retries (`0..=20`), pauses capped at
    /// `max_delay_ms` (`1..=10000`, at least the 10 ms base) and a `budget_ms` retry budget
    /// (`1..=600000`).
    ///
    /// # Errors
    ///
    /// A value out of range.
    pub fn from_settings(
        attempts: u32,
        max_delay_ms: u64,
        budget_ms: u64,
    ) -> Result<Self, RetryConfigError> {
        if attempts > MAX_RETRIES_LIMIT {
            return Err(RetryConfigError::new(
                ENV_ATTEMPTS,
                attempts,
                format!("must be 0..={MAX_RETRIES_LIMIT} (0 turns retrying off)"),
            ));
        }
        let base_ms = DEFAULT_BASE_DELAY.as_millis() as u64;
        if !(1..=MAX_DELAY_LIMIT_MS).contains(&max_delay_ms) || max_delay_ms < base_ms {
            return Err(RetryConfigError::new(
                ENV_MAX_MS,
                max_delay_ms,
                format!("must be {base_ms}..={MAX_DELAY_LIMIT_MS} milliseconds"),
            ));
        }
        if !(1..=BUDGET_LIMIT_MS).contains(&budget_ms) {
            return Err(RetryConfigError::new(
                ENV_BUDGET_MS,
                budget_ms,
                format!("must be 1..={BUDGET_LIMIT_MS} milliseconds"),
            ));
        }
        Ok(Self {
            max_retries: attempts,
            base: DEFAULT_BASE_DELAY,
            max_delay: Duration::from_millis(max_delay_ms),
            budget: Duration::from_millis(budget_ms),
        })
    }

    /// The policy from `ARC_BUSY_RETRY_ATTEMPTS`, `ARC_BUSY_RETRY_MAX_MS` and
    /// `ARC_BUSY_RETRY_BUDGET_MS`; an unset or empty variable keeps its default.
    ///
    /// # Errors
    ///
    /// A value that is not a whole number, or is out of range (see [`Self::from_settings`]).
    pub fn from_env() -> Result<Self, RetryConfigError> {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    /// [`Self::from_env`] reading variables through `var`.
    ///
    /// # Errors
    ///
    /// As [`Self::from_env`].
    pub fn from_vars(var: impl Fn(&str) -> Option<String>) -> Result<Self, RetryConfigError> {
        fn read<T: std::str::FromStr>(
            var: &impl Fn(&str) -> Option<String>,
            name: &'static str,
            default: T,
        ) -> Result<T, RetryConfigError> {
            match var(name) {
                Some(value) if !value.trim().is_empty() => value
                    .trim()
                    .parse()
                    .map_err(|_| RetryConfigError::new(name, value, "not a whole number")),
                _ => Ok(default),
            }
        }
        Self::from_settings(
            read(&var, ENV_ATTEMPTS, DEFAULT_MAX_RETRIES)?,
            read(&var, ENV_MAX_MS, DEFAULT_MAX_DELAY.as_millis() as u64)?,
            read(&var, ENV_BUDGET_MS, DEFAULT_BUDGET.as_millis() as u64)?,
        )
    }

    /// The pause ceiling before retry `retry` (counted from 0): `min(base * 2^retry, max_delay)`.
    #[must_use]
    pub fn backoff(&self, retry: u32) -> Duration {
        let factor = 1u32.checked_shl(retry).unwrap_or(u32::MAX);
        self.base.saturating_mul(factor).min(self.max_delay)
    }

    /// The jittered pause before retry `retry`: uniformly between half of
    /// [`backoff`](Self::backoff) and all of it.
    #[must_use]
    pub fn delay(&self, retry: u32) -> Duration {
        let ceiling = self.backoff(retry).as_nanos() as u64;
        let half = ceiling / 2;
        let span = ceiling - half;
        let random = RandomState::new().hash_one(retry);
        Duration::from_nanos(half + random % (span + 1))
    }

    /// The pause before retry number `retries` (counted from 0), or `None` when the policy
    /// allows no further retry: it is [disabled](Self::disabled), `max_retries` retries were
    /// made, or the pause would end past the `budget` measured from `started`
    /// (the time of the first attempt, a `tokio::time::Instant`). Sleeping for the returned pause
    /// needs a Tokio runtime with the time driver enabled (for example `enable_all()`); on a runtime without it the first pause panics, so build the runtime that way or use `RetryPolicy::disabled()`. For callers that run their own retry loop, such as a
    /// whole database transaction; [`run`](Self::run) uses it too.
    #[must_use]
    pub fn next_retry(&self, retries: u32, started: Instant) -> Option<Duration> {
        if !self.is_enabled() || retries >= self.max_retries {
            return None;
        }
        let delay = self.delay(retries);
        (started.elapsed() + delay <= self.budget).then_some(delay)
    }

    /// Run `attempt` until it succeeds, fails with a non-transient error, or the policy (or
    /// `allowed`, asked before each retry) stops it. Returns the last result. The names are for
    /// the logs. Retrying needs a Tokio runtime with the time driver enabled (for example `enable_all()`); on a runtime without it the first pause panics, so build the runtime that way or use `RetryPolicy::disabled()`.
    ///
    /// # Errors
    ///
    /// The last attempt's error.
    pub async fn run<T, F, Fut>(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        allowed: impl Fn() -> bool,
        mut attempt: F,
    ) -> CommandBusResult<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = CommandBusResult<T>>,
    {
        let started = Instant::now();
        let mut retries = 0u32;
        loop {
            let error = match attempt().await {
                Ok(value) => return Ok(value),
                Err(error) => error,
            };
            if !error.is_transient() || !self.is_enabled() {
                return Err(error);
            }
            if !allowed() {
                tracing::debug!(
                    retry_skipped = "guard",
                    aggregate_type,
                    aggregate_id,
                    %error,
                    "transient error not retried"
                );
                return Err(error);
            }
            let Some(delay) = self.next_retry(retries, started) else {
                tracing::error!(
                    aggregate_type,
                    aggregate_id,
                    attempts = retries + 1,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    %error,
                    "command failed with a transient database error; retries exhausted"
                );
                return Err(error);
            };
            retries += 1;
            let delay_ms = delay.as_millis() as u64;
            if retries == 1 {
                tracing::warn!(
                    aggregate_type,
                    aggregate_id,
                    attempt = retries,
                    max_retries = self.max_retries,
                    delay_ms,
                    %error,
                    "transient database error; retrying the command"
                );
            } else {
                tracing::debug!(
                    aggregate_type,
                    aggregate_id,
                    attempt = retries,
                    max_retries = self.max_retries,
                    delay_ms,
                    %error,
                    "transient database error; retrying the command"
                );
            }
            tokio::time::sleep(delay).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command_bus::CommandBusError;
    use crate::event_store::EventStoreError;
    use std::cell::Cell;
    use std::collections::HashMap;

    fn transient() -> CommandBusError {
        CommandBusError::AppendFailed {
            aggregate_id: "a".into(),
            source: EventStoreError::transient("database is locked"),
        }
    }

    #[test]
    fn jitter_stays_within_half_and_full_backoff_and_never_above_the_cap() {
        let policy = RetryPolicy::default();
        for retry in 0..8 {
            let ceiling = policy.backoff(retry);
            assert!(ceiling <= policy.max_delay);
            let mut distinct = std::collections::HashSet::new();
            for _ in 0..10_000 {
                let delay = policy.delay(retry);
                assert!(delay >= ceiling / 2, "{delay:?} < half of {ceiling:?}");
                assert!(delay <= ceiling, "{delay:?} > {ceiling:?}");
                distinct.insert(delay);
            }
            assert!(distinct.len() > 100, "jitter varies: {}", distinct.len());
        }
        assert_eq!(policy.backoff(0), Duration::from_millis(10));
        assert_eq!(policy.backoff(3), Duration::from_millis(80));
        assert_eq!(policy.backoff(6), Duration::from_millis(500));
        assert_eq!(policy.backoff(40), Duration::from_millis(500));
    }

    fn vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |name| map.get(name).cloned()
    }

    #[test]
    fn from_vars_defaults_parses_and_rejects() {
        assert_eq!(
            RetryPolicy::from_vars(vars(&[])),
            Ok(RetryPolicy::default())
        );
        assert_eq!(
            RetryPolicy::from_vars(vars(&[(ENV_ATTEMPTS, " ")])),
            Ok(RetryPolicy::default())
        );
        let off = RetryPolicy::from_vars(vars(&[(ENV_ATTEMPTS, "0")])).unwrap();
        assert!(!off.is_enabled());
        let custom = RetryPolicy::from_vars(vars(&[
            (ENV_ATTEMPTS, "20"),
            (ENV_MAX_MS, "10"),
            (ENV_BUDGET_MS, "250"),
        ]))
        .unwrap();
        assert_eq!(custom.max_retries, 20);
        assert_eq!(custom.max_delay, Duration::from_millis(10));
        assert_eq!(custom.budget, Duration::from_millis(250));

        for (name, value) in [
            (ENV_ATTEMPTS, "21"),
            (ENV_ATTEMPTS, "-1"),
            (ENV_ATTEMPTS, "five"),
            (ENV_MAX_MS, "0"),
            (ENV_MAX_MS, "9"),
            (ENV_MAX_MS, "10001"),
            (ENV_MAX_MS, "1.5"),
            (ENV_BUDGET_MS, "0"),
            (ENV_BUDGET_MS, "600001"),
            (ENV_BUDGET_MS, "junk"),
        ] {
            let error = RetryPolicy::from_vars(vars(&[(name, value)])).unwrap_err();
            assert_eq!(error.setting, name, "{name}={value}");
            assert_eq!(error.value, value);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn run_sleeps_between_attempts_on_the_tokio_clock() {
        let policy = RetryPolicy::default();
        let calls = Cell::new(0);
        let started = Instant::now();
        let result = policy
            .run(
                "T",
                "a",
                || true,
                || {
                    calls.set(calls.get() + 1);
                    let fail = calls.get() <= 3;
                    async move {
                        if fail {
                            Err(transient())
                        } else {
                            Ok(())
                        }
                    }
                },
            )
            .await;
        assert!(result.is_ok());
        assert_eq!(calls.get(), 4);
        // Three pauses: at least 5 + 10 + 20 ms, at most 10 + 20 + 40 ms.
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_millis(35), "{elapsed:?}");
        assert!(elapsed <= Duration::from_millis(70), "{elapsed:?}");
    }

    #[test]
    fn next_retry_stops_at_the_cap_the_budget_and_a_disabled_policy() {
        let policy = RetryPolicy::default();
        let started = Instant::now();
        for retry in 0..policy.max_retries {
            let delay = policy.next_retry(retry, started).expect("within the cap");
            assert!(delay <= policy.max_delay, "{delay:?}");
        }
        assert_eq!(policy.next_retry(policy.max_retries, started), None);
        assert_eq!(RetryPolicy::disabled().next_retry(0, started), None);
    }

    #[tokio::test(start_paused = true)]
    async fn next_retry_stops_when_the_pause_would_pass_the_budget() {
        let policy = RetryPolicy {
            max_retries: 20,
            budget: Duration::from_millis(100),
            ..RetryPolicy::default()
        };
        let started = Instant::now();
        assert!(policy.next_retry(0, started).is_some());
        tokio::time::advance(Duration::from_millis(99)).await;
        assert_eq!(policy.next_retry(10, started), None);
        tokio::time::advance(Duration::from_millis(500)).await;
        assert_eq!(policy.next_retry(0, started), None);
    }

    #[tokio::test(start_paused = true)]
    async fn budget_stops_before_the_retry_limit() {
        let policy = RetryPolicy {
            max_retries: 20,
            budget: Duration::from_millis(100),
            ..RetryPolicy::default()
        };
        let calls = Cell::new(0);
        let started = Instant::now();
        let result: CommandBusResult<()> = policy
            .run(
                "T",
                "a",
                || true,
                || {
                    calls.set(calls.get() + 1);
                    async { Err(transient()) }
                },
            )
            .await;
        assert!(result.unwrap_err().is_transient());
        assert!(calls.get() < 21, "the budget stopped it: {}", calls.get());
        assert!(calls.get() >= 3, "{}", calls.get());
        assert!(started.elapsed() <= Duration::from_millis(100));
    }

    #[tokio::test(start_paused = true)]
    async fn guard_and_disabled_policy_run_once() {
        for (policy, allowed) in [
            (RetryPolicy::default(), false),
            (RetryPolicy::disabled(), true),
        ] {
            let calls = Cell::new(0);
            let result: CommandBusResult<()> = policy
                .run(
                    "T",
                    "a",
                    || allowed,
                    || {
                        calls.set(calls.get() + 1);
                        async { Err(transient()) }
                    },
                )
                .await;
            assert!(result.is_err());
            assert_eq!(calls.get(), 1);
        }
    }
}
