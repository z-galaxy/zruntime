//! The vectored reads and writes of std's handles, made without the empty buffers at their start.
//!
//! On unix, std hands the system the first buffers of a call alone: 1024 of them on most platforms,
//! and 16 on the others. Where all of these are empty, the call returns zero, whatever there is to
//! do for the buffers after them. A caller takes that for the end of the input, or for an output
//! that takes no more.

use std::io::{self, IoSlice, IoSliceMut, Read, Write};

/// Reads from `reader` into `buffers`, in order, in one call.
///
/// Returns zero for `buffers` with no room in them.
pub(crate) fn read<R>(mut reader: R, buffers: &mut [IoSliceMut<'_>]) -> io::Result<usize>
where
    R: Read,
{
    let Some(first) = buffers.iter().position(|buffer| !buffer.is_empty()) else {
        return Ok(0);
    };

    reader.read_vectored(&mut buffers[first..])
}

/// Writes the bytes of `buffers`, in order, to `writer`, in one call.
///
/// Returns zero for `buffers` with no bytes in them.
pub(crate) fn write<W>(mut writer: W, buffers: &[IoSlice<'_>]) -> io::Result<usize>
where
    W: Write,
{
    let Some(first) = buffers.iter().position(|buffer| !buffer.is_empty()) else {
        return Ok(0);
    };

    writer.write_vectored(&buffers[first..])
}
