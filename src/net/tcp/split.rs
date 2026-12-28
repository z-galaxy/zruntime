//! The halves that [`TcpStream::into_split`] splits a stream into.

#[cfg(any(unix, target_os = "wasi"))]
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
#[cfg(windows)]
use std::os::windows::io::{AsRawSocket, AsSocket, BorrowedSocket, RawSocket};
use std::{
    fmt,
    io::{self, IoSlice, IoSliceMut, Read},
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
};

use futures_io::{AsyncRead, AsyncWrite};

use super::TcpStream;
use crate::{AsyncIo, Local, Mode, Runtime, net::vectored};

impl<M> TcpStream<M>
where
    M: Mode,
{
    /// Splits the stream into a half that reads and a half that writes, which can each be moved on
    /// their own: the reader to one task and the writer to another, say.
    ///
    /// The halves share the stream, and its socket stays open until both are dropped.
    /// [`ReadHalf::reunite`] joins them back into the stream. Closing the write half shuts down
    /// the socket's write half, as closing the stream does, and the peer then reads the end of the
    /// stream. Dropping the write half does not. A reader and a writer that need not be moved can
    /// share the stream instead, as a `&TcpStream` reads and writes too.
    ///
    /// The halves run on the stream's runtime, and carry its flavour: those of a
    /// `TcpStream<Shared>` can be sent to and used from any thread, and those of a
    /// `TcpStream<Local>` stay on the thread that made the stream.
    ///
    /// # Example
    ///
    /// The writing half of a stream goes to a task of its own, which sends a message and closes the
    /// half. The reading half stays, and reads the answer.
    ///
    /// ```
    /// use std::net::Ipv4Addr;
    ///
    /// use futures::{AsyncReadExt, AsyncWriteExt};
    /// use zruntime::{
    ///     LocalRuntime,
    ///     net::{TcpListener, TcpStream},
    /// };
    ///
    /// let runtime = LocalRuntime::new()?;
    /// let listener = TcpListener::bind(&runtime, (Ipv4Addr::LOCALHOST, 0))?;
    ///
    /// runtime.block_on(async {
    ///     let client = TcpStream::connect(&runtime, listener.local_addr()?).await?;
    ///     let (mut server, _) = listener.accept().await?;
    ///     let (mut reader, mut writer) = client.into_split();
    ///
    ///     let writing = runtime.spawn("writer", async move {
    ///         writer.write_all(b"ping").await?;
    ///         writer.close().await
    ///     });
    ///
    ///     let mut message = Vec::new();
    ///     server.read_to_end(&mut message).await?;
    ///     assert_eq!(message, b"ping");
    ///     writing.await??;
    ///
    ///     server.write_all(b"pong").await?;
    ///     let mut answer = [0; 4];
    ///     reader.read_exact(&mut answer).await?;
    ///     assert_eq!(&answer, b"pong");
    ///     # Ok::<_, std::io::Error>(())
    /// })?;
    /// # Ok::<_, std::io::Error>(())
    /// ```
    pub fn into_split(self) -> (ReadHalf<M>, WriteHalf<M>) {
        let Self { io, write_shut } = self;
        let (read, write) = io.split();

        (
            ReadHalf { io: read },
            WriteHalf {
                stream: Self {
                    io: write,
                    write_shut,
                },
            },
        )
    }
}

/// The half of a [`TcpStream`] that reads, which [`TcpStream::into_split`] makes.
///
/// It reads as the stream does: through its `AsyncRead` implementation, and through
/// [`read_with`](ReadHalf::read_with) and [`poll_read_with`](ReadHalf::poll_read_with) for
/// operations of the caller's. It shares the stream with the [`WriteHalf`], and the socket stays
/// open until both are dropped. [`reunite`](ReadHalf::reunite) joins the two back into the stream.
///
/// Only one task at a time can wait to read through the `AsyncRead` implementation and
/// `poll_read_with`, as for the stream.
pub struct ReadHalf<M = Local>
where
    M: Mode,
{
    // Not a `TcpStream`: whether the write half is shut down is for the `WriteHalf` alone to know.
    io: AsyncIo<std::net::TcpStream, M>,
}

impl<M> ReadHalf<M>
where
    M: Mode,
{
    /// Joins this half and `write` back into the stream that [`TcpStream::into_split`] split into
    /// them, which goes on as it was.
    ///
    /// # Errors
    ///
    /// Fails where `write` is the write half of another stream, and gives both halves back in the
    /// error, as they were.
    ///
    /// # Example
    ///
    /// A stream is split to write a request from a task of its own, and joined back together to
    /// read the answer.
    ///
    /// ```
    /// use std::net::Ipv4Addr;
    ///
    /// use futures::{AsyncReadExt, AsyncWriteExt};
    /// use zruntime::{
    ///     LocalRuntime,
    ///     net::{TcpListener, TcpStream},
    /// };
    ///
    /// let runtime = LocalRuntime::new()?;
    /// let listener = TcpListener::bind(&runtime, (Ipv4Addr::LOCALHOST, 0))?;
    ///
    /// runtime.block_on(async {
    ///     let client = TcpStream::connect(&runtime, listener.local_addr()?).await?;
    ///     let (mut server, _) = listener.accept().await?;
    ///     let (reader, mut writer) = client.into_split();
    ///
    ///     let writer = runtime
    ///         .spawn("writer", async move {
    ///             writer.write_all(b"ping").await.map(|()| writer)
    ///         })
    ///         .await??;
    ///     let mut client = reader.reunite(writer)?;
    ///
    ///     let mut message = [0; 4];
    ///     server.read_exact(&mut message).await?;
    ///     server.write_all(b"pong").await?;
    ///     client.read_exact(&mut message).await?;
    ///     assert_eq!(&message, b"pong");
    ///     # Ok::<_, Box<dyn std::error::Error>>(())
    /// })?;
    /// # Ok::<_, Box<dyn std::error::Error>>(())
    /// ```
    pub fn reunite(self, write: WriteHalf<M>) -> Result<TcpStream<M>, ReuniteError<M>> {
        let TcpStream { io, write_shut } = write.stream;

        match self.io.reunite(io) {
            Ok(io) => Ok(TcpStream { io, write_shut }),
            Err((read, write)) => Err(ReuniteError(
                Self { io: read },
                WriteHalf {
                    stream: TcpStream {
                        io: write,
                        write_shut,
                    },
                },
            )),
        }
    }

    /// Waits for bytes to arrive, and copies them into `buf` without removing them from the stream,
    /// as [`TcpStream::peek`] does.
    pub async fn peek(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.io.read_with(|stream| stream.peek(buf)).await
    }

    /// Runs `operation` on the stream, waiting for it to be readable where it would block, as
    /// [`TcpStream::read_with`] does.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future gives up the wait, and never leaves an operation half done.
    pub async fn read_with<R>(
        &self,
        operation: impl FnMut(&std::net::TcpStream) -> io::Result<R>,
    ) -> io::Result<R> {
        self.io.read_with(operation).await
    }

    /// The polling version of [`read_with`](ReadHalf::read_with), as [`TcpStream::poll_read_with`]
    /// is.
    pub fn poll_read_with<R>(
        &self,
        cx: &mut Context<'_>,
        operation: impl FnMut(&std::net::TcpStream) -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        self.io.poll_read_with(cx, operation)
    }

    /// The socket address of this end of the connection, as [`TcpStream::local_addr`] gives it.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.get_ref().local_addr()
    }

    /// The socket address of the peer, as [`TcpStream::peer_addr`] gives it.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.io.get_ref().peer_addr()
    }

    /// A handle on the runtime that the half runs on, the one of the stream that it is a half of:
    /// for the timers and the tasks that go with its I/O, such as a timeout on a read.
    pub fn runtime(&self) -> Runtime<M> {
        self.io.runtime()
    }
}

impl<M> AsyncRead for ReadHalf<M>
where
    M: Mode,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        self.io.poll_read_with(cx, |mut stream| stream.read(buf))
    }

    fn poll_read_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        self.io
            .poll_read_with(cx, |stream| vectored::read(stream, bufs))
    }
}

impl<M> fmt::Debug for ReadHalf<M>
where
    M: Mode,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ReadHalf").field(self.io.get_ref()).finish()
    }
}

#[cfg(any(unix, target_os = "wasi"))]
impl<M> AsFd for ReadHalf<M>
where
    M: Mode,
{
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.io.get_ref().as_fd()
    }
}

#[cfg(any(unix, target_os = "wasi"))]
impl<M> AsRawFd for ReadHalf<M>
where
    M: Mode,
{
    fn as_raw_fd(&self) -> RawFd {
        self.io.get_ref().as_raw_fd()
    }
}

#[cfg(windows)]
impl<M> AsSocket for ReadHalf<M>
where
    M: Mode,
{
    fn as_socket(&self) -> BorrowedSocket<'_> {
        self.io.get_ref().as_socket()
    }
}

#[cfg(windows)]
impl<M> AsRawSocket for ReadHalf<M>
where
    M: Mode,
{
    fn as_raw_socket(&self) -> RawSocket {
        self.io.get_ref().as_raw_socket()
    }
}

/// The half of a [`TcpStream`] that writes, which [`TcpStream::into_split`] makes.
///
/// It writes as the stream does: through its `AsyncWrite` implementation, and through
/// [`write_with`](WriteHalf::write_with) and [`poll_write_with`](WriteHalf::poll_write_with) for
/// operations of the caller's. It shares the stream with the [`ReadHalf`], and the socket stays
/// open until both are dropped. [`reunite`](WriteHalf::reunite) joins the two back into the
/// stream.
///
/// Closing the half (for example with the `close` method of `AsyncWriteExt`) shuts down the write
/// half of the socket, as closing the stream does, and the peer then reads the end of the stream.
/// Dropping the half does not.
///
/// Only one task at a time can wait to write through the `AsyncWrite` implementation and
/// `poll_write_with`, as for the stream.
pub struct WriteHalf<M = Local>
where
    M: Mode,
{
    stream: TcpStream<M>,
}

impl<M> WriteHalf<M>
where
    M: Mode,
{
    /// Joins `read` and this half back into the stream that [`TcpStream::into_split`] split into
    /// them, as [`ReadHalf::reunite`] does.
    ///
    /// # Errors
    ///
    /// Fails where `read` is the read half of another stream, and gives both halves back in the
    /// error, as they were.
    pub fn reunite(self, read: ReadHalf<M>) -> Result<TcpStream<M>, ReuniteError<M>> {
        read.reunite(self)
    }

    /// Runs `operation` on the stream, waiting for it to be writable where it would block, as
    /// [`TcpStream::write_with`] does.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future gives up the wait, and never leaves an operation half done.
    pub async fn write_with<R>(
        &self,
        operation: impl FnMut(&std::net::TcpStream) -> io::Result<R>,
    ) -> io::Result<R> {
        self.stream.write_with(operation).await
    }

    /// The polling version of [`write_with`](WriteHalf::write_with), as
    /// [`TcpStream::poll_write_with`] is.
    pub fn poll_write_with<R>(
        &self,
        cx: &mut Context<'_>,
        operation: impl FnMut(&std::net::TcpStream) -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        self.stream.poll_write_with(cx, operation)
    }

    /// The socket address of this end of the connection, as [`TcpStream::local_addr`] gives it.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.stream.local_addr()
    }

    /// The socket address of the peer, as [`TcpStream::peer_addr`] gives it.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.stream.peer_addr()
    }

    /// A handle on the runtime that the half runs on, the one of the stream that it is a half of:
    /// for the timers and the tasks that go with its I/O, such as a timeout on a write.
    pub fn runtime(&self) -> Runtime<M> {
        self.stream.runtime()
    }
}

impl<M> AsyncWrite for WriteHalf<M>
where
    M: Mode,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut &self.stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut &self.stream).poll_write_vectored(cx, bufs)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut &self.stream).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut &self.stream).poll_close(cx)
    }
}

impl<M> fmt::Debug for WriteHalf<M>
where
    M: Mode,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("WriteHalf").field(&self.stream).finish()
    }
}

#[cfg(any(unix, target_os = "wasi"))]
impl<M> AsFd for WriteHalf<M>
where
    M: Mode,
{
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.stream.as_fd()
    }
}

#[cfg(any(unix, target_os = "wasi"))]
impl<M> AsRawFd for WriteHalf<M>
where
    M: Mode,
{
    fn as_raw_fd(&self) -> RawFd {
        self.stream.as_raw_fd()
    }
}

#[cfg(windows)]
impl<M> AsSocket for WriteHalf<M>
where
    M: Mode,
{
    fn as_socket(&self) -> BorrowedSocket<'_> {
        self.stream.as_socket()
    }
}

#[cfg(windows)]
impl<M> AsRawSocket for WriteHalf<M>
where
    M: Mode,
{
    fn as_raw_socket(&self) -> RawSocket {
        self.stream.as_raw_socket()
    }
}

/// The error of [`ReadHalf::reunite`] and [`WriteHalf::reunite`]: the two halves, which are not of
/// one stream, given back as they were.
pub struct ReuniteError<M = Local>(pub ReadHalf<M>, pub WriteHalf<M>)
where
    M: Mode;

impl<M> fmt::Debug for ReuniteError<M>
where
    M: Mode,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ReuniteError")
            .field(&self.0)
            .field(&self.1)
            .finish()
    }
}

impl<M> fmt::Display for ReuniteError<M>
where
    M: Mode,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the halves are of two different streams")
    }
}

impl<M> std::error::Error for ReuniteError<M> where M: Mode {}
