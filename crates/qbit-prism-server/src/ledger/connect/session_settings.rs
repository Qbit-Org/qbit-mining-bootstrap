//! The session settings every ledger connection is opened with. The connect
//! and the start-up validation that `run` and `check-config` share load them
//! through one parser (#881).
use super::{acquire, Ledger};
use std::time::Duration;

const MAX_TIMEOUT_MS: u64 = 600_000;

pub(crate) struct LedgerSessionSettings {
    pub(crate) statement_timeout_ms: u64,
    pub(crate) lock_timeout_ms: u64,
    pub(crate) probe_idle: Duration,
}

impl Ledger {
    pub(crate) fn ledger_session_settings_from_env() -> anyhow::Result<LedgerSessionSettings> {
        let millis = |name: &str, default| {
            ledger_session_millis_from(name, std::env::var(name).ok().as_deref(), default)
        };
        Ok(LedgerSessionSettings {
            statement_timeout_ms: millis("PRISM_DATABASE_STATEMENT_TIMEOUT_MS", 15_000)?,
            lock_timeout_ms: millis("PRISM_DATABASE_LOCK_TIMEOUT_MS", 5_000)?,
            probe_idle: acquire::probe_idle_setting()?,
        })
    }
}

/// Unlike `config::number`, an empty value is refused and nothing is trimmed:
/// 3.1.2 refuses both, so accepting one would stop a rollback.
fn ledger_session_millis_from(
    name: &str,
    value: Option<&str>,
    default: u64,
) -> anyhow::Result<u64> {
    let millis = match value {
        Some(raw) => raw.parse().map_err(|error| {
            anyhow::anyhow!("{name} must be an integer number of milliseconds: {error}")
        })?,
        None => default,
    };
    anyhow::ensure!(
        (1..=MAX_TIMEOUT_MS).contains(&millis),
        "{name} must be between 1 and {MAX_TIMEOUT_MS} milliseconds"
    );
    Ok(millis)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ledger_session_millis_bounds_and_rejections() {
        let parse = |value| ledger_session_millis_from("PRISM_TIMEOUT", value, 5_000);
        assert_eq!(parse(None).unwrap(), 5_000);
        assert_eq!(parse(Some("1")).unwrap(), 1);
        assert_eq!(parse(Some("600000")).unwrap(), 600_000);
        for value in ["0", "600001"] {
            assert_eq!(
                parse(Some(value)).unwrap_err().to_string(),
                "PRISM_TIMEOUT must be between 1 and 600000 milliseconds"
            );
        }
        for value in ["", " 5", "-1", "1.5", "sentinel", "18446744073709551616"] {
            let error = parse(Some(value)).unwrap_err().to_string();
            assert!(
                error.starts_with("PRISM_TIMEOUT must be an integer number of milliseconds"),
                "{value:?}: {error}"
            );
            assert!(!error.contains("sentinel"), "{error}");
        }
    }
}
