//! #886 against a real PostgreSQL: a ledger connect installs the process's
//! TCP keepalive and user timeout by itself, and every ledger session, a
//! tool's and the operator's alike, asks the server for the same, so either
//! end drops a connection whose other end went silent.
//!
//! The process-wide setting can be installed only once, so this is the only
//! test in its binary: before the first connect nothing has installed it.
//! `tests/sqlx_tcp_liveness.rs` checks that a connection sqlx opens once it is
//! installed carries the options, read back from the kernel; this test cannot
//! find its own sockets that way, since the server may see the client's
//! address translated (a container's port mapping).
use anyhow::{ensure, Context, Result};
use qbit_prism_server::ledger::Ledger;
use qbit_prism_test_gate as gate;
use sqlx_core::net::{tcp_liveness, TcpLiveness};
use std::time::Duration;

/// One pooled session's TCP settings, read back through the server's own
/// show hooks (the socket's values).
async fn session_settings(ledger: &Ledger) -> Result<Vec<(String, String)>> {
    let mut connection = ledger.pool.acquire().await?;
    let tcp: Option<i32> = sqlx::query_scalar("SELECT inet_server_port()")
        .fetch_one(&mut *connection)
        .await?;
    ensure!(
        tcp.is_some(),
        "the ledger connected over a Unix socket, where the TCP settings read 0: \
         point PRISM_TEST_DATABASE_URL at a TCP address"
    );
    Ok(sqlx::query_as(
        "SELECT name, setting FROM pg_settings WHERE name IN \
         ('tcp_keepalives_idle','tcp_keepalives_interval','tcp_keepalives_count','tcp_user_timeout') \
         ORDER BY name",
    )
    .fetch_all(&mut *connection)
    .await?)
}

#[tokio::test]
async fn postgres_a_ledger_connect_installs_the_tcp_liveness_and_asks_the_server_for_the_same(
) -> Result<()> {
    let Some(url) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    ensure!(
        tcp_liveness().is_none(),
        "something in this test binary installed the TCP liveness before any ledger connect"
    );
    // A tool's connect registers no frontend, so the shared database keeps no
    // instance row of this test's.
    let tool = Ledger::connect_tool(&url, "tcp-liveness-test".into(), 2, true, None).await?;
    let operator = match Ledger::connect_operator(&url, false).await {
        Ok(operator) => operator,
        Err(error) => {
            tool.pool.close().await;
            return Err(error);
        }
    };
    let checked = async {
        ensure!(
            tcp_liveness()
                == Some(TcpLiveness {
                    idle: Duration::from_secs(5),
                    interval: Duration::from_secs(2),
                    count: 3,
                    user_timeout: Duration::from_secs(10),
                }),
            "the ledger connect did not install the TCP liveness: {:?}",
            tcp_liveness()
        );
        let expected: Vec<(String, String)> = [
            ("tcp_keepalives_count", "3"),
            ("tcp_keepalives_idle", "5"),
            ("tcp_keepalives_interval", "2"),
            ("tcp_user_timeout", "10000"),
        ]
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
        for (label, ledger) in [("tool", &tool), ("operator", &operator)] {
            let settings = session_settings(ledger)
                .await
                .with_context(|| format!("the {label} connect"))?;
            ensure!(
                settings == expected,
                "the {label} session's settings: {settings:?}"
            );
        }
        Ok(())
    }
    .await;
    tool.pool.close().await;
    operator.pool.close().await;
    checked
}
