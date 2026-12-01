use std::io;

use deadpool_postgres::PoolError;

pub(crate) const MAX_RULE_ATTEMPTS: i32 = 8;
pub(crate) const RULE_RETRY_EXHAUSTED: &str = "rule_retry_exhausted";

pub(crate) fn rule_failure_reason(
    completed_attempts: i32,
    retryable: bool,
    terminal_reason: &'static str,
) -> Option<&'static str> {
    if !retryable {
        Some(terminal_reason)
    } else if completed_attempts >= MAX_RULE_ATTEMPTS {
        Some(RULE_RETRY_EXHAUSTED)
    } else {
        None
    }
}

pub(crate) fn postgres_error(error: &anyhow::Error) -> Option<&tokio_postgres::Error> {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<tokio_postgres::Error>())
}

pub(crate) fn retryable(error: &anyhow::Error) -> bool {
    if error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<PoolError>(),
            Some(PoolError::Timeout(_))
        )
    }) {
        return true;
    }
    let Some(postgres) = postgres_error(error) else {
        return false;
    };
    if let Some(code) = postgres.code() {
        return matches!(
            code.code(),
            "08000" | "08001" | "08003" | "08006" | "08007" // Connection failures.
            | "40001" | "40003" | "40P01" // Transaction failures safe to retry after deduplication.
            | "53300" | "55P03" | "57014" | "57P01" | "57P02" | "57P03"
        );
    }
    postgres.is_closed()
        || error.chain().any(|cause| {
            cause.downcast_ref::<io::Error>().is_some_and(|error| {
                matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionRefused
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::NotConnected
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::UnexpectedEof
                )
            })
        })
}
