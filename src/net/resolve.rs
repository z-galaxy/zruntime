//! The lookup of host names, since the sockets take addresses alone.

use std::{
    io,
    net::{SocketAddr, ToSocketAddrs},
};

/// Looks up the socket addresses of `host`, a host name and a port.
///
/// `host` is anything that implements std's [`ToSocketAddrs`], such as `"example.com:443"` or the
/// pair `("example.com", 443)`. The lookup can outlive the future, so `host` cannot borrow a name
/// for less than `'static`: pass a `String` instead. An IP address in place of the name needs no
/// lookup, and is returned as it is.
///
/// The addresses are in the order that the system gives them. A host can have both IPv4 and IPv6
/// addresses. To connect a TCP stream to a host name, use `TcpStream::connect_host`.
///
/// A lookup blocks until the resolver of the system answers. So it runs as blocking work on the
/// pool of threads that `zruntime::unblock()` uses, and the thread that polls the future runs its
/// other tasks in the meantime. The future needs no runtime.
///
/// # WASI
///
/// WASI cannot start a thread, so the lookup runs on the thread that polls the future. Every task
/// on that thread waits until it is done. On `wasm32-wasip2`, the host has to grant lookups, as
/// `wasmtime run -S allow-ip-name-lookup` does. `wasm32-wasip1` has none: a host name fails there
/// with [`Unsupported`](io::ErrorKind::Unsupported).
///
/// # Errors
///
/// Fails with the error of the lookup, for example if the system finds no address for the name, or
/// cannot look it up. Fails with [`InvalidInput`](io::ErrorKind::InvalidInput) if `host` is a
/// string without a port.
///
/// A `host` that gives no address, such as an empty slice of addresses, is not an error. The
/// returned list is empty then.
///
/// # Panics
///
/// Panics if the pool has no thread and cannot start one, as `zruntime::unblock()` does.
///
/// # Cancel safety
///
/// Dropping the future gives up the wait for the addresses. A lookup that has started runs to its
/// end, and holds a thread of the pool until then.
///
/// # Example
///
/// ```
/// use zruntime::{LocalRuntime, net::resolve};
///
/// let runtime = LocalRuntime::new()?;
/// let addresses = runtime.block_on(resolve(("localhost", 443)))?;
///
/// assert!(addresses.iter().all(|address| address.ip().is_loopback()));
/// assert!(addresses.iter().all(|address| address.port() == 443));
/// # Ok::<_, std::io::Error>(())
/// ```
pub async fn resolve<H>(host: H) -> io::Result<Vec<SocketAddr>>
where
    H: ToSocketAddrs + Send + 'static,
{
    let lookup = move || host.to_socket_addrs().map(Iterator::collect);

    #[cfg(not(target_os = "wasi"))]
    {
        crate::unblock(lookup).await
    }
    #[cfg(target_os = "wasi")]
    {
        lookup()
    }
}
