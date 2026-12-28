//! The vectored reads and writes of the stream sockets, whose writes must not raise `SIGPIPE`.

#[cfg(unix)]
use std::{
    io::{self, IoSlice},
    os::fd::AsFd,
};

// On WASI, std reads into and writes only the first buffer that is not empty.
pub(super) use crate::vectored::read;
// A write raises no signal on Windows and WASI, so std's vectored write will do there.
#[cfg(not(unix))]
pub(super) use crate::vectored::write;

/// Writes the bytes of `buffers`, in order, to the stream socket `socket`, in one call.
///
/// This is zocket's `Socket::send`, which sends with `MSG_NOSIGNAL` where the platform has it: a
/// write to a peer that has gone must be an error and never a `SIGPIPE`. std's vectored write sends
/// with the flag only from a release later than this crate's MSRV.
#[cfg(unix)]
pub(super) fn write(socket: impl AsFd, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
    // The empty buffers at the start do not count toward the limit below, for the reason that
    // `crate::vectored` gives.
    let Some(first) = buffers.iter().position(|buffer| !buffer.is_empty()) else {
        return Ok(0);
    };
    let buffers = &buffers[first..];
    // zocket hands the system all the buffers that it gets, as it cannot drop any for a datagram
    // socket. A write to a stream may take only some of the bytes, so the buffers past the limit
    // can wait for the next one.
    let num_buffers = buffers.len().min(MAX_BUFFERS);

    zocket::Socket::new(socket).send(&zocket::Message::vectored(&buffers[..num_buffers]))
}

/// The most buffers that one write hands to the system.
///
/// The system fails a call with more than `IOV_MAX` buffers with `EMSGSIZE`. The limit is 1024 on
/// the platforms listed here. POSIX has every system take 16 at least, so the others get that many.
#[cfg(unix)]
const MAX_BUFFERS: usize = if cfg!(any(
    target_os = "linux",
    target_os = "android",
    target_vendor = "apple",
    target_os = "freebsd",
    target_os = "dragonfly",
    target_os = "netbsd",
    target_os = "openbsd",
    target_os = "haiku",
)) {
    1024
} else {
    16
};
