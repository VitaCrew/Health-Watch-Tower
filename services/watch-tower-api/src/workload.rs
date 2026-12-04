use std::{
    collections::HashMap,
    fmt,
    future::Future,
    sync::{Arc, LazyLock, Mutex, Weak},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit};
use tokio::time::{timeout_at, Instant};

pub(crate) const QUERY_STATEMENT_TIMEOUT: &str = "SET LOCAL statement_timeout='3s'";

#[derive(Debug)]
pub(crate) struct BudgetExceeded;

impl fmt::Display for BudgetExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Query exceeded its execution budget; narrow the time range or expressions")
    }
}

impl std::error::Error for BudgetExceeded {}

pub(crate) async fn bounded_query<T, F: Future<Output = anyhow::Result<T>>>(
    query: impl FnOnce(Instant) -> F,
) -> anyhow::Result<T> {
    let deadline = Instant::now() + Duration::from_secs(5);
    timeout_at(deadline, query(deadline))
        .await
        .map_err(|_| BudgetExceeded)?
        .map_err(|error| {
            if watch_tower_core::state_machine::is_evaluation_limit(&error)
                || crate::storage_failure::postgres_error(&error).and_then(|error| error.code())
                    == Some(&tokio_postgres::error::SqlState::QUERY_CANCELED)
            {
                BudgetExceeded.into()
            } else {
                error
            }
        })
}

static INTERACTIVE: Semaphore = Semaphore::const_new(2);
static BACKFILL: Semaphore = Semaphore::const_new(2);
static BACKFILL_PRESSURE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);
static SCOPES: LazyLock<Mutex<HashMap<Vec<u8>, Weak<Semaphore>>>> = LazyLock::new(Default::default);

#[derive(Debug)]
pub(crate) struct Busy;

impl fmt::Display for Busy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("source or workload is busy; retry in one second")
    }
}
impl std::error::Error for Busy {}

pub(crate) fn observe_commit(elapsed: std::time::Duration, retryable_error: bool) {
    use std::sync::atomic::Ordering::Relaxed;
    let high = retryable_error || elapsed >= std::time::Duration::from_millis(250);
    let _ = BACKFILL_PRESSURE.try_update(Relaxed, Relaxed, |pressure| {
        Some(next_pressure(pressure, high))
    });
}

fn next_pressure(previous: u8, high: bool) -> u8 {
    if high {
        previous.saturating_add(2).min(6)
    } else {
        previous.saturating_sub(1)
    }
}

#[cfg(test)]
#[test]
fn backfill_pressure_limits_then_recovers() {
    let mut score = next_pressure(0, true);
    assert!(score < 3);
    score = next_pressure(score, true);
    assert!(score >= 3);
    score = next_pressure(score, false);
    assert!(score >= 3);
    score = next_pressure(score, false);
    assert!(score < 3);
}

pub(crate) fn effective_backfill_limit() -> u64 {
    if BACKFILL_PRESSURE.load(std::sync::atomic::Ordering::Relaxed) >= 3 {
        1
    } else {
        2
    }
}

pub(crate) fn acquire(
    backfill: bool,
    key: &[u8],
) -> Result<(SemaphorePermit<'static>, OwnedSemaphorePermit), Busy> {
    let global = if backfill { &BACKFILL } else { &INTERACTIVE };
    let permits = if backfill && effective_backfill_limit() == 1 {
        2
    } else {
        1
    };
    let global = global.try_acquire_many(permits).map_err(|_| Busy)?;
    let scoped = {
        let mut scopes = SCOPES.lock().expect("workload mutex");
        if let Some(scope) = scopes.get(key).and_then(Weak::upgrade) {
            scope
        } else {
            scopes.retain(|_, scope| scope.strong_count() > 0);
            let scope = Arc::new(Semaphore::new(1));
            scopes.insert(key.to_owned(), Arc::downgrade(&scope));
            scope
        }
    };
    let local = scoped.try_acquire_owned().map_err(|_| Busy)?;
    Ok((global, local))
}
