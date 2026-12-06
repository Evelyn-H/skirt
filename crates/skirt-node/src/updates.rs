//! update dispatch.

use std::sync::{Arc, RwLock};

use veilid_core::{
    VeilidAppCall, VeilidAppMessage, VeilidLog, VeilidRouteChange, VeilidStateAttachment,
    VeilidStateConfig, VeilidStateNetwork, VeilidUpdate, VeilidValueChange,
};

// most of this is shamelessly stolen from https://codeberg.org/cmars/veilnet/src/branch/main/src/connection/updates.rs
// thank you for the wonderful code <3

/// receives veilid updates. every method does nothing by default,
/// so a handler only implements what it needs.
///
/// handlers run inline on veilid's threads and may not block or await.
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

/// an ordered set of handlers, each event delivered to every one.
///
/// add handlers before the node starts, never from inside a handler:
/// dispatch holds the read lock, so a nested add deadlocks.
#[derive(Default)]
pub struct HandlerChain {
    handlers: RwLock<Vec<Arc<dyn UpdateHandler + Send + Sync>>>,
}

impl HandlerChain {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add<T: UpdateHandler + Send + Sync + 'static>(&self, handler: T) {
        self.handlers
            .write()
            .expect("handler chain poisoned")
            .push(Arc::new(handler));
    }

    fn each(&self, f: impl Fn(&dyn UpdateHandler)) {
        let handlers = self.handlers.read().expect("handler chain poisoned");
        for handler in handlers.iter() {
            f(handler.as_ref());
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

/// the callback veilid calls. routes each update to a [`HandlerChain`].
pub struct UpdateDispatch {
    handlers: Arc<HandlerChain>,
}

impl UpdateDispatch {
    pub fn new(handlers: Arc<HandlerChain>) -> Self {
        Self { handlers }
    }

    pub fn update(&self, update: &VeilidUpdate) {
        match &update {
            VeilidUpdate::Log(log) => self.handlers.log(log),
            VeilidUpdate::AppMessage(message) => self.handlers.app_message(message),
            VeilidUpdate::AppCall(call) => self.handlers.app_call(call),
            VeilidUpdate::Attachment(attachment) => self.handlers.state_attachment(attachment),
            VeilidUpdate::Network(network) => self.handlers.state_network(network),
            VeilidUpdate::Config(config) => self.handlers.state_config(config),
            VeilidUpdate::RouteChange(change) => self.handlers.route_change(change),
            VeilidUpdate::ValueChange(change) => self.handlers.value_change(change),
            VeilidUpdate::Shutdown => self.handlers.shutdown(),
        }
    }
}

/// logs every update at debug level.
///
/// veilid's own log stream is skipped, it is far too chatty.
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
    fn state_attachment(&self, attachment: &VeilidStateAttachment) {
        tracing::debug!(attachment = ?attachment, "veilid attachment state");
    }
    fn state_network(&self, network: &VeilidStateNetwork) {
        tracing::debug!(network = ?network, "veilid network state");
    }
    fn state_config(&self, config: &VeilidStateConfig) {
        tracing::debug!(config = ?config, "veilid config state");
    }
    fn route_change(&self, change: &VeilidRouteChange) {
        tracing::debug!(change = ?change, "veilid route change");
    }
    fn value_change(&self, change: &VeilidValueChange) {
        tracing::debug!(change = ?change, "veilid value change");
    }
    fn shutdown(&self) {
        tracing::debug!("veilid shutdown");
    }
}
