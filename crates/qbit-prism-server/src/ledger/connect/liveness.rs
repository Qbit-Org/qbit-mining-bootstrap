//! #886: how long a PostgreSQL connection may go silent before either end
//! gives up on it.
//!
//! A database primary lost without a reset (powered off, or fenced by a rule
//! that drops its packets) leaves every established connection to it silent.
//! Without TCP keepalive or a user timeout the frontend notices only when the
//! kernel gives up retransmitting unacknowledged data (`tcp_retries2`, at
//! least 924.6 s by default), and a connection waiting for the reply to a
//! request the server had acknowledged never notices. Meanwhile it holds its
//! pool slot and, for a share append, its admission permit: SQLx's release
//! ping waits on the dead socket without a bound.
//!
//! [`Ledger::install_tcp_liveness`] sets one [`TcpLiveness`] for every TCP
//! connection this process opens with SQLx (vendored sqlx-core, patch 0005):
//! keepalive probes after [`IDLE`] of silence, every [`INTERVAL`], and a
//! [`USER_TIMEOUT`] after which unacknowledged data, the probes included,
//! drops the connection. A dead connection then fails within about
//! [`USER_TIMEOUT`] and the pool replaces it. A healthy statement that runs
//! long is unaffected: the server's kernel answers the probes while the
//! backend works.
//!
//! The server needs the same bound the other way round. A connection this
//! end dropped after a stall longer than [`USER_TIMEOUT`] may leave its
//! backend `idle in transaction`, holding its locks (`ORDER_LOCK` for a
//! share append), until the server's own keepalive notices: two hours and
//! more by default. [`SERVER_SETTINGS`] are the matching session settings,
//! which every connection of a ledger's pool (`Ledger::connect` and its
//! siblings) sets on connect, as the peer sync does on its sessions
//! (`peer_sync::engine::PEER_SESSION_OPTIONS`). The process's other pools
//! (health, LISTEN, read-only inspection, public reads) set only the client
//! side: their sessions hold no transaction open.
use super::Ledger;
use sqlx_core::net::TcpLiveness;
use std::time::Duration;

/// Silence before the first keepalive probe.
pub(super) const IDLE: Duration = Duration::from_secs(5);
/// Time between keepalive probes.
pub(super) const INTERVAL: Duration = Duration::from_secs(2);
/// Unanswered probes before the connection is dropped where no user timeout
/// applies; on Linux the user timeout decides.
pub(super) const COUNT: u32 = 3;
/// How long sent data, keepalive probes included, may stay unacknowledged.
/// Below the pool's acquire timeout, so a checkout whose probe of an idle
/// connection meets one that died silently (SQLx probes at most one per
/// checkout, then connects afresh) still opens a replacement in time, and
/// below the default share-commit deadline, so a found block's append
/// attempt fails while its retry can still run.
pub(super) const USER_TIMEOUT: Duration = Duration::from_secs(10);

/// What [`Ledger::install_tcp_liveness`] installs.
pub(super) const LIVENESS: TcpLiveness = TcpLiveness {
    idle: IDLE,
    interval: INTERVAL,
    count: COUNT,
    user_timeout: USER_TIMEOUT,
};

/// The server's session settings with the same bounds, as `set_config`
/// takes them: `tcp_keepalives_idle` and `tcp_keepalives_interval` in
/// seconds, `tcp_user_timeout` in milliseconds. A session over a Unix
/// socket ignores them.
pub(super) const SERVER_SETTINGS: [(&str, &str); 4] = [
    ("tcp_keepalives_idle", "5"),
    ("tcp_keepalives_interval", "2"),
    ("tcp_keepalives_count", "3"),
    ("tcp_user_timeout", "10000"),
];

impl Ledger {
    /// Install the TCP keepalive and user timeout (see the module) for every
    /// PostgreSQL connection this process opens from now on. Every command
    /// calls it before it connects, and every ledger connect calls it again;
    /// it is idempotent.
    pub fn install_tcp_liveness() {
        static INSTALL: std::sync::Once = std::sync::Once::new();
        INSTALL.call_once(|| match sqlx_core::net::set_tcp_liveness(LIVENESS) {
            Ok(()) => tracing::info!(
                keepalive_idle_s = IDLE.as_secs(),
                keepalive_interval_s = INTERVAL.as_secs(),
                keepalive_count = COUNT,
                user_timeout_ms = USER_TIMEOUT.as_millis() as u64,
                "PostgreSQL TCP connections: keepalive and user timeout"
            ),
            Err(installed) => {
                tracing::warn!(
                    ?installed,
                    "PostgreSQL TCP liveness was already set otherwise"
                )
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The bounds are ordered as the module says, and the server's settings
    /// state the same values as the client's.
    #[test]
    fn the_tcp_bounds_sit_inside_the_acquire_and_share_deadlines() {
        assert!(IDLE + INTERVAL < USER_TIMEOUT);
        assert!(USER_TIMEOUT < super::super::ACQUIRE_TIMEOUT);
        let share_commit_timeout = Duration::from_secs(15);
        assert!(USER_TIMEOUT < share_commit_timeout);
        assert_eq!(
            SERVER_SETTINGS,
            [
                ("tcp_keepalives_idle", IDLE.as_secs().to_string().as_str()),
                (
                    "tcp_keepalives_interval",
                    INTERVAL.as_secs().to_string().as_str()
                ),
                ("tcp_keepalives_count", COUNT.to_string().as_str()),
                (
                    "tcp_user_timeout",
                    USER_TIMEOUT.as_millis().to_string().as_str()
                ),
            ]
        );
    }
}
