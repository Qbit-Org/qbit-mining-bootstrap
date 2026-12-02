//! #886 against a real PostgreSQL: a ledger connection, a frontend's and the
//! operator's alike, asks the server for the same keepalive and user timeout
//! its own socket carries, so either end drops a connection whose other end
//! went silent. `tests/sqlx_tcp_liveness.rs` checks the client side without
//! a server; this checks that a ledger connect installs it by itself.
use super::Ledger;
use anyhow::{ensure, Context, Result};
use qbit_prism_test_gate as gate;

/// The server's view of one pooled session: its TCP settings, read back
/// through the server's own show hooks (the socket's values), and the
/// session's two ports.
async fn session(ledger: &Ledger) -> Result<(Vec<(String, String)>, u16, u16)> {
    let mut connection = ledger.pool.acquire().await?;
    let ports: (Option<i32>, Option<i32>) =
        sqlx::query_as("SELECT inet_client_port(), inet_server_port()")
            .fetch_one(&mut *connection)
            .await?;
    let (Some(client), Some(server)) = ports else {
        anyhow::bail!(
            "the ledger connected over a Unix socket, where the TCP settings read 0: \
             point PRISM_TEST_DATABASE_URL at a TCP address"
        );
    };
    let settings = sqlx::query_as(
        "SELECT name, setting FROM pg_settings WHERE name IN \
         ('tcp_keepalives_idle','tcp_keepalives_interval','tcp_keepalives_count','tcp_user_timeout') \
         ORDER BY name",
    )
    .fetch_all(&mut *connection)
    .await?;
    Ok((settings, u16::try_from(client)?, u16::try_from(server)?))
}

/// Whether this process's TCP socket from local port `client` to peer port
/// `server` carries keepalive with the user timeout, read from the kernel.
#[cfg(target_os = "linux")]
fn client_socket_is_bounded(client: u16, server: u16) -> Result<bool> {
    fn port(fd: libc::c_int, peer: bool) -> Option<u16> {
        // SAFETY: the storage outlives each call, and its length is passed;
        // the family read decides which address type fills it.
        unsafe {
            let mut storage: libc::sockaddr_storage = std::mem::zeroed();
            let mut length = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
            let pointer = std::ptr::addr_of_mut!(storage).cast::<libc::sockaddr>();
            let read = if peer {
                libc::getpeername(fd, pointer, &mut length)
            } else {
                libc::getsockname(fd, pointer, &mut length)
            };
            if read != 0 {
                return None;
            }
            match libc::c_int::from(storage.ss_family) {
                libc::AF_INET => Some(u16::from_be(
                    (*std::ptr::addr_of!(storage).cast::<libc::sockaddr_in>()).sin_port,
                )),
                libc::AF_INET6 => Some(u16::from_be(
                    (*std::ptr::addr_of!(storage).cast::<libc::sockaddr_in6>()).sin6_port,
                )),
                _ => None,
            }
        }
    }
    fn option(fd: libc::c_int, level: libc::c_int, name: libc::c_int) -> Result<libc::c_int> {
        let mut value: libc::c_int = 0;
        let mut length = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: `value` outlives the call, and its size is passed.
        let read = unsafe {
            libc::getsockopt(
                fd,
                level,
                name,
                std::ptr::addr_of_mut!(value).cast(),
                &mut length,
            )
        };
        ensure!(read == 0, "getsockopt: {}", std::io::Error::last_os_error());
        Ok(value)
    }
    let found: Vec<libc::c_int> = std::fs::read_dir("/proc/self/fd")?
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse().ok())
        .filter(|&fd| port(fd, false) == Some(client) && port(fd, true) == Some(server))
        .collect();
    ensure!(
        found.len() == 1,
        "sockets from port {client} to {server}: {found:?}"
    );
    let fd = found[0];
    Ok(option(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE)? != 0
        && option(fd, libc::IPPROTO_TCP, libc::TCP_KEEPIDLE)? == 5
        && option(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL)? == 2
        && option(fd, libc::IPPROTO_TCP, libc::TCP_USER_TIMEOUT)? == 10_000)
}

#[tokio::test]
async fn postgres_a_ledger_session_asks_the_server_for_the_same_keepalives_and_user_timeout(
) -> Result<()> {
    let Some(url) = gate::database_url(gate::site!())? else {
        return Ok(());
    };
    let expected: Vec<(String, String)> = [
        ("tcp_keepalives_count", "3"),
        ("tcp_keepalives_idle", "5"),
        ("tcp_keepalives_interval", "2"),
        ("tcp_user_timeout", "10000"),
    ]
    .iter()
    .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
    .collect();
    let frontend = Ledger::connect(&url, "tcp-liveness-test".into(), 2, true).await?;
    let operator = Ledger::connect_operator(&url, false).await?;
    for (label, ledger) in [("frontend", &frontend), ("operator", &operator)] {
        let (settings, client, server) = session(ledger)
            .await
            .with_context(|| format!("the {label} connect"))?;
        ensure!(
            settings == expected,
            "the {label} session's settings: {settings:?}"
        );
        #[cfg(target_os = "linux")]
        ensure!(
            client_socket_is_bounded(client, server)?,
            "the {label} connection's own socket lacks the keepalive or user timeout"
        );
        #[cfg(not(target_os = "linux"))]
        let _ = (client, server);
    }
    frontend.pool.close().await;
    operator.pool.close().await;
    Ok(())
}
