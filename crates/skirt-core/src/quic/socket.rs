use std::{
    io,
    io::IoSliceMut,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use bytes::Bytes;
use quinn::udp::{RecvMeta, Transmit};
use quinn::{AsyncUdpSocket, UdpPoller};
use tokio::sync::mpsc;
use veilid_core::tools::parking_lot::Mutex;

use crate::quic::{FAKE_ADDRESS, poller::ReservePoller};

/// a virtual udp socket, implements [`AsyncUdpSocket`]
#[derive(Debug)]
pub(crate) struct AbstractSocket {
    /// quic -> veilid.
    outbound: Arc<mpsc::Sender<Bytes>>,
    /// veilid -> quic.
    inbound: Mutex<mpsc::Receiver<Bytes>>,
}

impl AbstractSocket {
    /// constructs a new abstract socket that
    pub(crate) fn new(
        inbound: mpsc::Receiver<Bytes>,
        outbound: usize,
    ) -> (Self, mpsc::Receiver<Bytes>) {
        let (out_tx, out_rx) = mpsc::channel(outbound);
        (
            Self {
                outbound: Arc::new(out_tx),
                inbound: Mutex::new(inbound),
            },
            out_rx,
        )
    }
}

impl AsyncUdpSocket for AbstractSocket {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
        Box::pin(ReservePoller::new(Arc::clone(&self.outbound)))
    }

    fn try_send(&self, transmit: &Transmit) -> io::Result<()> {
        let packet = Bytes::copy_from_slice(transmit.contents);
        self.outbound.try_send(packet).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => io::ErrorKind::WouldBlock.into(),
            mpsc::error::TrySendError::Closed(_) => io::ErrorKind::BrokenPipe.into(),
        })
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        let mut rx = self.inbound.lock();
        let max = bufs.len().min(meta.len());
        let mut n = 0;
        while n < max {
            match rx.poll_recv(cx) {
                Poll::Ready(Some(data)) => {
                    let len = data.len().min(bufs[n].len());
                    bufs[n][..len].copy_from_slice(&data[..len]);
                    meta[n] = RecvMeta {
                        addr: FAKE_ADDRESS,
                        len,
                        stride: len,
                        ecn: None,
                        dst_ip: None,
                    };
                    n += 1;
                }
                Poll::Ready(None) => {
                    return if n > 0 {
                        Poll::Ready(Ok(n))
                    } else {
                        Poll::Pending
                    };
                }
                Poll::Pending => break,
            }
        }
        if n > 0 {
            Poll::Ready(Ok(n))
        } else {
            Poll::Pending
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(FAKE_ADDRESS)
    }

    /// veilid delivers each `app_message` whole or not at all,
    /// so from quinn's perspective datagrams never arrive partial.
    fn may_fragment(&self) -> bool {
        false
    }
}
