//! Tests of writes that raise no `SIGPIPE`, in a process that the signal would end, and so are a
//! binary of their own.
//!
//! What handles a signal is set for the process as a whole, and the Rust runtime that starts a test
//! binary has `SIGPIPE` ignored. There a write that raises the signal fails with `BrokenPipe`, as
//! one that does not. These tests give the signal its default handling back, so that a write that
//! raises it ends the process, and with it the tests.

#![cfg(all(any(feature = "tcp", feature = "unix"), unix))]

use std::{
    io::{self, IoSlice},
    net::Shutdown,
};

use futures::{AsyncWrite, AsyncWriteExt};
use ntest::timeout;
use zruntime::LocalRuntime;

/// A write to a TCP stream whose write half is shut down fails, and raises no signal.
#[cfg(feature = "tcp")]
#[test]
#[timeout(15000)]
fn a_failed_write_to_a_tcp_stream_raises_no_signal() {
    use std::net::Ipv4Addr;

    use zruntime::net::{TcpListener, TcpStream};

    restore_sigpipe();
    let runtime = LocalRuntime::new().unwrap();
    let listener = TcpListener::bind(&runtime, (Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = listener.local_addr().unwrap();

    runtime.block_on(async {
        let stream = TcpStream::connect(&runtime, address).await.unwrap();
        stream.shutdown(Shutdown::Write).unwrap();

        fails_with_broken_pipe(stream).await;
    });
}

/// A write to a unix stream whose write half is shut down fails, and raises no signal.
#[cfg(feature = "unix")]
#[test]
#[timeout(15000)]
fn a_failed_write_to_a_unix_stream_raises_no_signal() {
    use zruntime::net::unix::UnixStream;

    restore_sigpipe();
    let runtime = LocalRuntime::new().unwrap();
    let (stream, _peer) = UnixStream::pair(&runtime).unwrap();
    stream.shutdown(Shutdown::Write).unwrap();

    runtime.block_on(fails_with_broken_pipe(stream));
}

/// Gives `SIGPIPE` its default handling, which ends the process.
fn restore_sigpipe() {
    // SAFETY: The default handling of a signal calls no code of this process.
    let previous = unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
    assert_ne!(previous, libc::SIG_ERR);
}

/// Asserts that a write to `stream`, and a vectored one, fail with `BrokenPipe`.
async fn fails_with_broken_pipe<S>(mut stream: S)
where
    S: AsyncWrite + Unpin,
{
    let error = stream.write(b"hello").await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);

    let bufs = [IoSlice::new(b"he"), IoSlice::new(b"llo")];
    let error = stream.write_vectored(&bufs).await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
}
