//! veilid event dispatch.

use std::sync::Arc;

use arc_swap::ArcSwap;
use veilid_core::UpdateCallback;
use veilid_core::tools::spawn::spawn_detached;
use veilid_core::tools::stop_token::StopToken;
use veilid_core::{
    VeilidAppCall, VeilidAppMessage, VeilidLog, VeilidRouteChange, VeilidStateAttachment,
    VeilidStateConfig, VeilidStateNetwork, VeilidUpdate, VeilidValueChange,
};

// most of this is shamelessly stolen from https://codeberg.org/cmars/veilnet/src/branch/main/src/connection/updates.rs
// thank you for the wonderful code <3

/// veilid update handler interface
/// default impls do nothing by default,
/// a handler only implements what it needs.
///
/// implementations must not block or await, or risk stalling other events
pub trait UpdateHandler {
    fn log(&self, _log: &VeilidLog) {}
    fn app_message(&self, _message: &VeilidAppMessage) {}
    fn app_call(&self, _call: &VeilidAppCall) {}
    fn state_attachment(&self, _attachment: &VeilidStateAttachment) {}
    fn state_network(&self, _network: &VeilidStateNetwork) {}
    fn state_config(&self, _config: &VeilidStateConfig) {}
    fn route_change(&self, _change: &VeilidRouteChange) {}
    fn value_change(&self, _change: &VeilidValueChange) {}
    fn shutdown(&self) {}
}

impl<T: UpdateHandler> UpdateHandler for Arc<T> {
    fn log(&self, log: &VeilidLog) {
        self.as_ref().log(log);
    }
    fn app_message(&self, message: &VeilidAppMessage) {
        self.as_ref().app_message(message);
    }
    fn app_call(&self, call: &VeilidAppCall) {
        self.as_ref().app_call(call);
    }
    fn state_attachment(&self, attachment: &VeilidStateAttachment) {
        self.as_ref().state_attachment(attachment);
    }
    fn state_network(&self, network: &VeilidStateNetwork) {
        self.as_ref().state_network(network);
    }
    fn state_config(&self, config: &VeilidStateConfig) {
        self.as_ref().state_config(config);
    }
    fn route_change(&self, change: &VeilidRouteChange) {
        self.as_ref().route_change(change);
    }
    fn value_change(&self, change: &VeilidValueChange) {
        self.as_ref().value_change(change);
    }
    fn shutdown(&self) {
        self.as_ref().shutdown();
    }
}

/// an ordered sequence of handlers
/// every handler will see every event
pub struct HandlerChain {
    // handlers in an arcswap to ensure we don't deadlock when adding new handlers from within a handler
    handlers: ArcSwap<Vec<Arc<dyn UpdateHandler + Send + Sync>>>,
}

impl Default for HandlerChain {
    fn default() -> Self {
        Self {
            handlers: ArcSwap::from_pointee(Vec::new()),
        }
    }
}

impl HandlerChain {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add<T: UpdateHandler + Send + Sync + 'static>(&self, handler: T) {
        let handler: Arc<dyn UpdateHandler + Send + Sync> = Arc::new(handler);
        // rcu clones the list and retries on contention.
        self.handlers.rcu(|handlers| {
            let mut next = (**handlers).clone();
            next.push(Arc::clone(&handler));
            next
        });
    }

    fn each(&self, f: impl Fn(&dyn UpdateHandler)) {
        let handlers = self.handlers.load();
        for handler in handlers.iter() {
            f(handler.as_ref());
        }
    }

    fn dispatch(&self, update: &VeilidUpdate) {
        match update {
            VeilidUpdate::Log(log) => self.log(log),
            VeilidUpdate::AppMessage(message) => self.app_message(message),
            VeilidUpdate::AppCall(call) => self.app_call(call),
            VeilidUpdate::Attachment(attachment) => self.state_attachment(attachment),
            VeilidUpdate::Network(network) => self.state_network(network),
            VeilidUpdate::Config(config) => self.state_config(config),
            VeilidUpdate::RouteChange(change) => self.route_change(change),
            VeilidUpdate::ValueChange(change) => self.value_change(change),
            VeilidUpdate::Shutdown => self.shutdown(),
        }
    }
}

impl UpdateHandler for HandlerChain {
    fn log(&self, log: &VeilidLog) {
        self.each(|h| h.log(log));
    }
    fn app_message(&self, message: &VeilidAppMessage) {
        self.each(|h| h.app_message(message));
    }
    fn app_call(&self, call: &VeilidAppCall) {
        self.each(|h| h.app_call(call));
    }
    fn state_attachment(&self, attachment: &VeilidStateAttachment) {
        self.each(|h| h.state_attachment(attachment));
    }
    fn state_network(&self, network: &VeilidStateNetwork) {
        self.each(|h| h.state_network(network));
    }
    fn state_config(&self, config: &VeilidStateConfig) {
        self.each(|h| h.state_config(config));
    }
    fn route_change(&self, change: &VeilidRouteChange) {
        self.each(|h| h.route_change(change));
    }
    fn value_change(&self, change: &VeilidValueChange) {
        self.each(|h| h.value_change(change));
    }
    fn shutdown(&self) {
        self.each(|h| h.shutdown());
    }
}

/// it's so over if this fills up
const CAPACITY: usize = 1024;

/// event dispatcher
/// managers handlers and dispatches events to them
/// uses a channel with a drain task internally to avoid blocking the veilid thread.
pub struct UpdateDispatch {
    handlers: Arc<HandlerChain>,
    updates: flume::Sender<VeilidUpdate>,
    queue: flume::Receiver<VeilidUpdate>,
}

impl UpdateDispatch {
    pub fn new(handlers: Arc<HandlerChain>) -> (Arc<Self>, UpdateCallback) {
        let (updates, queue) = flume::bounded(CAPACITY);
        let dispatch = Arc::new(Self {
            handlers,
            updates,
            queue,
        });
        (
            dispatch.clone(),
            Arc::new(move |update| dispatch.enqueue(update)),
        )
    }

    pub fn enqueue(&self, update: VeilidUpdate) {
        if let Err(flume::TrySendError::Full(_)) = self.updates.try_send(update) {
            tracing::warn!("update queue full, dropped an event");
        }
    }

    /// process one queued event.
    /// returns false after a shutdown event is processed.
    async fn drain(&self) -> bool {
        let Ok(update) = self.queue.recv_async().await else {
            return false;
        };
        let shutdown = matches!(update, VeilidUpdate::Shutdown);
        self.handlers.dispatch(&update);
        !shutdown
    }

    /// start the background task to continually drain the queue
    pub fn spawn(self: &Arc<Self>, mut stop: StopToken) {
        let dispatch = Arc::clone(self);
        spawn_detached("update_dispatch", async move {
            loop {
                tokio::select! {
                    biased; // always stop right away if we get the signal
                    () = &mut stop => break,
                    keep_going = dispatch.drain() => if !keep_going { break },
                }
            }
        });
    }
}

/// logs every event at debug level.
#[derive(Default)]
pub struct UpdateLogger;

impl UpdateHandler for UpdateLogger {
    fn app_message(&self, message: &VeilidAppMessage) {
        tracing::debug!(
            len = message.message().len(),
            route = ?message.route_id(),
            "veilid app message"
        );
    }
    fn app_call(&self, call: &VeilidAppCall) {
        tracing::debug!(
            len = call.message().len(),
            route = ?call.route_id(),
            id = ?call.id(),
            "veilid app call"
        );
    }
    // these are all quite noisy, so they're commented out
    // but they're here if we need them for debugging at some point
    // fn state_attachment(&self, attachment: &VeilidStateAttachment) {
    //     tracing::debug!(attachment = ?attachment, "veilid attachment state");
    // }
    // fn state_network(&self, network: &VeilidStateNetwork) {
    //     tracing::debug!(network = ?network, "veilid network state");
    // }
    // fn state_config(&self, config: &VeilidStateConfig) {
    //     tracing::debug!(config = ?config, "veilid config state");
    // }
    // fn route_change(&self, change: &VeilidRouteChange) {
    //     tracing::debug!(change = ?change, "veilid route change");
    // }
    // fn value_change(&self, change: &VeilidValueChange) {
    //     tracing::debug!(change = ?change, "veilid value change");
    // }
    fn shutdown(&self) {
        tracing::debug!("veilid shutdown");
    }
}
