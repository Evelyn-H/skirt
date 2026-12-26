use std::{
    fmt,
    future::Future,
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use bytes::Bytes;
use quinn::UdpPoller;
use tokio::sync::mpsc;

type ReserveFuture = Pin<
    Box<
        dyn Future<Output = Result<mpsc::OwnedPermit<Bytes>, mpsc::error::SendError<()>>>
            + Send
            + Sync,
    >,
>;

/// waits for a free outbound slot, for quinn's [`UdpPoller`].
pub(crate) struct ReservePoller {
    sender: Arc<mpsc::Sender<Bytes>>,
    waiting: Option<ReserveFuture>,
}

impl ReservePoller {
    pub(crate) fn new(sender: Arc<mpsc::Sender<Bytes>>) -> Self {
        ReservePoller {
            sender,
            waiting: None,
        }
    }
}

impl UdpPoller for ReservePoller {
    fn poll_writable(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.sender.capacity() > 0 {
            this.waiting = None;
            return Poll::Ready(Ok(()));
        }
        if this.waiting.is_none() {
            this.waiting = Some(Box::pin(mpsc::Sender::clone(&this.sender).reserve_owned()));
        }
        let result = this.waiting.as_mut().expect("set above").as_mut().poll(cx);
        match result {
            Poll::Ready(Ok(permit)) => {
                // the slot is free now. the permit just says so.
                this.waiting = None;
                drop(permit);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(_)) => {
                this.waiting = None;
                Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl fmt::Debug for ReservePoller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReservePoller").finish_non_exhaustive()
    }
}
