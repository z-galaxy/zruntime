//! Async sockets on a [`Runtime`].
//!
//! The module has TCP sockets (`TcpListener` and `TcpStream`), a UDP socket (`UdpSocket`) and, on
//! unix platforms, unix-domain sockets in the `unix` module (`UnixListener`, `UnixStream` and
//! `UnixDatagram`). The families are behind the `tcp`, `udp` and `unix` cargo features, none on by
//! default.
//!
//! # The runtime
//!
//! A socket is created on a runtime. Its constructor takes the runtime as the first argument, and
//! the runtime's reactor watches the socket from then on.
//!
//! The socket's operations make progress while a thread is running [`Runtime::block_on`] on that
//! runtime. A runtime from `SharedRuntime::current` also has a helper thread, which drives the
//! runtime when no thread is running `block_on` on it.
//!
//! The socket's type carries the flavour of its runtime. A socket made on a [`LocalRuntime`] is,
//! for example, a `TcpStream<Local>` (`Local` is the default). It stays on the thread that made it.
//! A socket made on a [`SharedRuntime`] is a `TcpStream<Shared>`. It can be sent to and used from
//! any thread.
//!
//! # Operations
//!
//! Sockets are in non-blocking mode. When an operation would block, the task waits until the
//! runtime reports the socket ready, and other tasks run on the thread in the meantime. Connecting
//! is such an operation too, so `connect` never blocks the thread.
//!
//! TCP and UDP sockets take socket addresses. `resolve` looks up the addresses of a host name. A
//! lookup blocks until the resolver of the system answers, so it runs on another thread.
//! `TcpStream::connect_host` looks a host name up, then tries its addresses in turn.
//!
//! `TcpStream` and `UnixStream` implement the `AsyncRead` and `AsyncWrite` traits of
//! [`futures-io`], so the extension traits of [`futures`] work on them. A shared reference to a
//! stream implements the traits too, so a reader and a writer can share one stream. To move the two
//! to tasks of their own, split the stream with its `into_split` method, which gives each a half of
//! it. Closing a stream shuts down its write half, and the peer then reads the end of the stream.
//!
//! The streams and the datagram sockets can also run an operation of the caller's on the std
//! socket, for what their own methods do not do, such as passing file descriptors over a
//! unix-domain socket with `recvmsg` and `sendmsg`: `read_with` and `write_with` run it until it no
//! longer fails with [`WouldBlock`](std::io::ErrorKind::WouldBlock), waiting for the socket to be
//! ready in between, and `poll_read_with` and `poll_write_with` are their polling versions.
//!
//! # Several tasks on one socket
//!
//! Any number of tasks can wait in the async methods of one socket at once, through shared
//! references. These are the methods that accept, peek, receive or send, in either direction, and
//! `read_with` and `write_with`. When the socket becomes ready, the waiting tasks wake. A task that
//! finds another task took the data first waits again.
//!
//! Two paths allow only one waiting task per direction: the `AsyncRead` and `AsyncWrite`
//! implementations of a stream, together with the `poll_read_with` and `poll_write_with` that the
//! streams and the datagram sockets have, and the `Incoming` stream of a listener. If a second task
//! waits in the same direction through one of them, it replaces the first, which is then never
//! woken. Tasks that share a direction there must take turns, for example behind a lock. A task
//! waiting in an async method never replaces a task waiting through one of these paths, nor the
//! other way round.
//!
//! # Limits on Windows
//!
//! On Windows, a runtime watches at most 1023 sockets at a time. A server there can hold at most
//! that many sockets on one runtime, its listener included.
//!
//! # Limits on WASI
//!
//! WASI has no unix-domain sockets, so the `unix` module is not there. Whether a program may use
//! the network at all is for the host to say, and where it does not, the TCP and UDP operations
//! that need it fail with the host's refusal.
//!
//! On `wasm32-wasip2`, the sockets work as they do on unix. The runtime watches them with
//! `poll(2)`, and a connect does not block the thread. The lookup of a host name does block it,
//! because WASI cannot start another thread for the lookup. The host has to grant lookups too.
//!
//! A vectored read or write there uses only the first of its buffers that is not empty.
//!
//! `wasm32-wasip1` cannot create a socket: `TcpStream::connect` and `TcpListener::bind` fail there
//! with [`Unsupported`](std::io::ErrorKind::Unsupported). What the TCP sockets can do there is run
//! on one that the host opened before the program started and handed in as a file descriptor. Make
//! a std socket from the descriptor, for example with `FromRawFd::from_raw_fd`, and pass it to
//! `TcpStream::from_std` or `TcpListener::from_std`.
//!
//! UDP is not available on `wasm32-wasip1` at all: every operation of std's UDP socket fails there
//! with `Unsupported`, so `UdpSocket::bind` and `UdpSocket::from_std` do too, even on a socket that
//! the host handed in.
//!
//! [`futures-io`]: https://docs.rs/futures-io
//! [`futures`]: https://docs.rs/futures
//! [`LocalRuntime`]: crate::LocalRuntime
//! [`Runtime`]: crate::Runtime
//! [`Runtime::block_on`]: crate::Runtime::block_on
//! [`SharedRuntime`]: crate::SharedRuntime

#[cfg(any(feature = "tcp", all(feature = "unix", unix)))]
use std::io;
#[cfg(any(
    all(any(unix, target_os = "wasi"), feature = "tcp"),
    all(unix, feature = "unix")
))]
use std::os::fd::AsFd as AsSource;
#[cfg(all(windows, feature = "tcp"))]
use std::os::windows::io::AsSocket as AsSource;

#[cfg(any(
    all(feature = "tcp", not(all(target_os = "wasi", target_env = "p1"))),
    all(feature = "unix", unix)
))]
mod connect;
#[cfg(any(feature = "tcp", feature = "udp"))]
mod resolve;
#[cfg(feature = "tcp")]
mod tcp;
#[cfg(feature = "udp")]
mod udp;
#[cfg(all(feature = "unix", unix))]
pub mod unix;
#[cfg(any(feature = "tcp", all(feature = "unix", unix)))]
mod vectored;

#[cfg(any(feature = "tcp", feature = "udp"))]
pub use resolve::resolve;
#[cfg(feature = "tcp")]
pub use tcp::{Incoming, ReadHalf, ReuniteError, TcpListener, TcpStream, WriteHalf};
#[cfg(feature = "udp")]
pub use udp::UdpSocket;

/// Makes a write to `socket`, once its peer has gone, fail rather than raise `SIGPIPE`, on
/// Apple's platforms, and does nothing elsewhere.
///
/// Apple added `MSG_NOSIGNAL` in macOS 11 and iOS 14. Since std does not pass that flag on Apple's
/// platforms, we set `SO_NOSIGPIPE` on the socket. std and zocket set the option on the sockets
/// they make, but std's `pair` sets it on neither socket, and a socket handed to a `from_std` may
/// come from elsewhere. A listener passes the option on to the connections made to it.
///
/// By default, those platforms let no option of a socket be set once both its directions are shut,
/// as they are when its peer has gone, so this sets the option only on a socket that lacks it.
#[cfg(any(feature = "tcp", all(feature = "unix", unix)))]
pub(crate) fn set_nosigpipe<S>(socket: &S) -> io::Result<()>
where
    S: AsSource,
{
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "tvos",
        target_os = "visionos",
        target_os = "watchos"
    ))]
    {
        use std::os::fd::AsRawFd;

        if nosigpipe(socket)? {
            return Ok(());
        }

        let on: libc::c_int = 1;
        // SAFETY: `SO_NOSIGPIPE` reads an `int` from the value that the call points to, which `on`
        // is, and which lives across the call, and the descriptor that `socket` lends is open for
        // as long as the borrow lasts.
        let set = unsafe {
            libc::setsockopt(
                socket.as_fd().as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                (&raw const on).cast(),
                size_of_val(&on) as libc::socklen_t,
            )
        };
        crate::sys::cvt(set)?;

        Ok(())
    }
    #[cfg(not(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "tvos",
        target_os = "visionos",
        target_os = "watchos"
    )))]
    {
        let _ = socket;

        Ok(())
    }
}

/// Whether `socket` has the `SO_NOSIGPIPE` option, which [`set_nosigpipe`] sets.
#[cfg(all(
    any(feature = "tcp", feature = "unix"),
    any(
        target_os = "macos",
        target_os = "ios",
        target_os = "tvos",
        target_os = "visionos",
        target_os = "watchos"
    )
))]
pub(crate) fn nosigpipe<S>(socket: &S) -> io::Result<bool>
where
    S: AsSource,
{
    use std::os::fd::AsRawFd;

    let mut on: libc::c_int = 0;
    let mut len = size_of_val(&on) as libc::socklen_t;
    // SAFETY: `SO_NOSIGPIPE` writes an `int` to where the call points, which `on` is, and the
    // length of it to `len`, which holds the size of `on` until then. Both live across the call,
    // and the descriptor that `socket` lends is open for as long as the borrow lasts.
    let got = unsafe {
        libc::getsockopt(
            socket.as_fd().as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_NOSIGPIPE,
            (&raw mut on).cast(),
            &raw mut len,
        )
    };
    crate::sys::cvt(got)?;

    Ok(on != 0)
}
