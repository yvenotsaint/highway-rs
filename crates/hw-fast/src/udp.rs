#![forbid(unsafe_code)]

//! Non-blocking `mio` UDP multicast receiver for MOEX FAST feeds.

use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

use mio::net::UdpSocket;

pub struct MulticastReceiver {
    socket: UdpSocket,
    buf: Vec<u8>,
}

impl MulticastReceiver {
    /// Bind a non-blocking UDP socket to `0.0.0.0:<port>` and join `group` on `iface`.
    pub fn bind(group: Ipv4Addr, port: u16, iface: Ipv4Addr) -> io::Result<Self> {
        let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port));
        let socket = UdpSocket::bind(addr)?;
        socket.join_multicast_v4(&group, &iface)?;
        Ok(Self {
            socket,
            buf: vec![0u8; 65_536],
        })
    }

    pub fn socket_mut(&mut self) -> &mut UdpSocket {
        &mut self.socket
    }

    /// Receive the next UDP datagram slice, or `Ok(None)` if `WouldBlock`.
    pub fn try_recv(&mut self) -> io::Result<Option<&[u8]>> {
        match self.socket.recv(&mut self.buf) {
            Ok(n) => Ok(Some(self.buf.get(..n).unwrap_or(&self.buf))),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(None),
            Err(e) => Err(e),
        }
    }
}
