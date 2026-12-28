//! Tests of [`resolve`], the lookup of host names.
//!
//! A lookup needs no runtime, so these drive it with the `block_on` of `futures`. The only name
//! that they look up is `localhost`, which needs no network.

use std::{
    io,
    net::{Ipv4Addr, SocketAddr, ToSocketAddrs},
    option,
    sync::mpsc,
};

use futures::{executor::block_on, future::join};
use ntest::timeout;

use crate::net::resolve;

/// The addresses of `localhost` are those of the loopback interface, with the port that was asked
/// for.
#[test]
#[timeout(15000)]
fn localhost_resolves_to_loopback_addresses() {
    let addresses = block_on(resolve(("localhost", 80))).unwrap();

    assert!(!addresses.is_empty());
    for address in addresses {
        assert!(
            address.ip().is_loopback(),
            "{address} is not a loopback one"
        );
        assert_eq!(address.port(), 80);
    }
}

/// An IP address in place of the name comes back as it is, whichever way it is written.
#[test]
#[timeout(15000)]
fn an_ip_address_resolves_to_itself() {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 80));

    assert_eq!(block_on(resolve(address)).unwrap(), [address]);
    assert_eq!(block_on(resolve("127.0.0.1:80")).unwrap(), [address]);
    assert_eq!(
        block_on(resolve((String::from("127.0.0.1"), 80))).unwrap(),
        [address],
    );
}

/// A host that gives no address resolves to an empty list, rather than to an error.
#[test]
#[timeout(15000)]
fn a_host_that_gives_no_address_resolves_to_none() {
    let no_address: &'static [SocketAddr] = &[];

    assert_eq!(block_on(resolve(no_address)).unwrap(), []);
}

/// A string that names no port is turned away, with the error that std has for it.
#[test]
#[timeout(15000)]
fn a_host_without_a_port_is_invalid_input() {
    let error = block_on(resolve("localhost")).unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
}

/// A lookup does not block the thread that polls it: the future beside it, on the same thread, runs
/// while the lookup is under way.
///
/// The lookup ends only once that future has sent the address. A lookup that ran on the polling
/// thread would wait for the address for good, and the timeout would fail the test.
#[test]
#[timeout(15000)]
fn a_lookup_does_not_block_the_polling_thread() {
    /// A host whose lookup blocks until its address is sent.
    struct Host(mpsc::Receiver<SocketAddr>);

    impl ToSocketAddrs for Host {
        type Iter = option::IntoIter<SocketAddr>;

        fn to_socket_addrs(&self) -> io::Result<Self::Iter> {
            Ok(self.0.recv().ok().into_iter())
        }
    }

    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 80));
    let (sender, receiver) = mpsc::channel();

    let (addresses, sent) = block_on(join(resolve(Host(receiver)), async {
        sender.send(address)
    }));

    sent.unwrap();
    assert_eq!(addresses.unwrap(), [address]);
}
