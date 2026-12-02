//! #886: once `Ledger::install_tcp_liveness` has run, every TCP connection
//! sqlx opens in the process carries TCP keepalive and a user timeout: the
//! vendored sqlx-core's `connect_tcp` applies them (patch 0005).
//!
//! The kernel's timers themselves cannot be driven here: a peer in this
//! process, or a relay in front of one, has its kernel acknowledge data and
//! answer keepalive probes whatever the program does, so only dropped
//! packets would show them firing. What this checks is that sqlx's own socket
//! carries the options, read back from the kernel. The test finds that socket
//! among the process's descriptors by its two addresses, against a socket
//! that answers only a startup, so no PostgreSQL is needed.
#![cfg(target_os = "linux")]

use qbit_prism_server::ledger::Ledger;
use sqlx::postgres::{PgConnectOptions, PgSslMode};
use sqlx::ConnectOptions;
use std::io;
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const AUTHENTICATION_OK: &[u8] = b"R\0\0\0\x08\0\0\0\0";
const READY_FOR_QUERY: &[u8] = b"Z\0\0\0\x05I";

/// Accepts one connection and answers its startup, then hands the accepted
/// socket back, still open.
async fn accept_one(listener: TcpListener) -> io::Result<TcpStream> {
    let (mut socket, _) = listener.accept().await?;
    // The startup message has no type byte: a length that counts itself,
    // then the parameters.
    let length = socket.read_u32().await? as usize;
    socket
        .read_exact(&mut vec![0; length.saturating_sub(4)])
        .await?;
    socket.write_all(AUTHENTICATION_OK).await?;
    socket.write_all(READY_FOR_QUERY).await?;
    Ok(socket)
}

/// What the kernel reports for one TCP socket.
#[derive(Debug, PartialEq, Eq)]
struct TcpOptions {
    keepalive: bool,
    idle_seconds: libc::c_int,
    interval_seconds: libc::c_int,
    count: libc::c_int,
    user_timeout_ms: libc::c_uint,
}

fn address(fd: libc::c_int, peer: bool) -> Option<SocketAddr> {
    // SAFETY: the storage outlives the call, and its length is passed.
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let mut length = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
    let pointer = std::ptr::addr_of_mut!(storage).cast::<libc::sockaddr>();
    let read = if peer {
        unsafe { libc::getpeername(fd, pointer, &mut length) }
    } else {
        unsafe { libc::getsockname(fd, pointer, &mut length) }
    };
    if read != 0 || libc::c_int::from(storage.ss_family) != libc::AF_INET {
        return None;
    }
    // SAFETY: an AF_INET address fills a sockaddr_in.
    let inet = unsafe { *std::ptr::addr_of!(storage).cast::<libc::sockaddr_in>() };
    Some(SocketAddr::from((
        u32::from_be(inet.sin_addr.s_addr).to_be_bytes(),
        u16::from_be(inet.sin_port),
    )))
}

fn option<T: Default>(fd: libc::c_int, level: libc::c_int, name: libc::c_int) -> T {
    let mut value = T::default();
    let mut length = std::mem::size_of::<T>() as libc::socklen_t;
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
    assert_eq!(
        read,
        0,
        "getsockopt({level}, {name}) on fd {fd}: {}",
        io::Error::last_os_error()
    );
    value
}

/// The options of this process's TCP socket from `local` to `peer`.
fn options_of(local: SocketAddr, peer: SocketAddr) -> TcpOptions {
    let found: Vec<libc::c_int> = std::fs::read_dir("/proc/self/fd")
        .expect("this process's descriptors")
        .filter_map(|entry| entry.ok()?.file_name().to_str()?.parse().ok())
        .filter(|&fd| address(fd, false) == Some(local) && address(fd, true) == Some(peer))
        .collect();
    assert_eq!(found.len(), 1, "sockets from {local} to {peer}: {found:?}");
    let fd = found[0];
    TcpOptions {
        keepalive: option::<libc::c_int>(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE) != 0,
        idle_seconds: option(fd, libc::IPPROTO_TCP, libc::TCP_KEEPIDLE),
        interval_seconds: option(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL),
        count: option(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT),
        user_timeout_ms: option(fd, libc::IPPROTO_TCP, libc::TCP_USER_TIMEOUT),
    }
}

#[tokio::test]
async fn a_sqlx_connection_carries_the_tcp_keepalive_and_user_timeout() {
    Ledger::install_tcp_liveness();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let server = listener.local_addr().unwrap();
    let accepting = tokio::spawn(accept_one(listener));
    let connection = PgConnectOptions::new()
        .host("127.0.0.1")
        .port(server.port())
        .username("prism")
        .database("prism")
        .ssl_mode(PgSslMode::Disable)
        .connect()
        .await
        .expect("sqlx connects to the startup-only socket");
    let accepted = accepting.await.unwrap().unwrap();
    let client = accepted.peer_addr().unwrap();

    assert_eq!(
        options_of(client, server),
        TcpOptions {
            keepalive: true,
            idle_seconds: 5,
            interval_seconds: 2,
            count: 3,
            user_timeout_ms: 10_000,
        },
        "sqlx's socket"
    );
    // The control: the accepted end, which sqlx did not open, keeps the
    // kernel's defaults, so the scan above read sqlx's socket.
    let accepted_options = options_of(server, client);
    assert!(
        !accepted_options.keepalive && accepted_options.user_timeout_ms == 0,
        "the accepted socket: {accepted_options:?}"
    );
    drop(connection);
    drop(accepted);
}
