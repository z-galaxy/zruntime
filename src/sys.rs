//! What the runtime's calls to the C library share on unix and on WASI: the outcome of a call as
//! an `io::Result`, and the switch of a descriptor to non-blocking mode, which a source has to be
//! in for the reactor to watch it.

use std::{
    io,
    os::fd::{AsRawFd, BorrowedFd},
};

/// Switches `fd` to non-blocking mode, or out of it.
///
/// The mode belongs to the open file description, so every descriptor of it shares the switch.
pub(crate) fn set_nonblocking(fd: BorrowedFd<'_>, nonblocking: bool) -> io::Result<()> {
    let mut value = libc::c_int::from(nonblocking);
    // SAFETY: `FIONBIO` reads the `int` that its argument points to, which lives across the call,
    // and `fd` is open across it.
    cvt(unsafe { libc::ioctl(fd.as_raw_fd(), libc::FIONBIO, &raw mut value) })?;

    Ok(())
}

/// The outcome of a call that fails with -1 and says why in `errno`, as an `io::Result`.
pub(crate) fn cvt<T>(result: T) -> io::Result<T>
where
    T: PartialEq + From<i8>,
{
    if result == T::from(-1) {
        return Err(io::Error::last_os_error());
    }

    Ok(result)
}
