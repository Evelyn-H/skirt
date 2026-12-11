//! veilid node management

use std::sync::{Arc, Mutex, OnceLock};

use tokio::sync::watch;
use veilid_core::tools::stop_token::StopSource;
use veilid_core::{
    Crypto, CryptoKind, CryptoSystemGuard, RoutingContext, VeilidAPI, VeilidComponentGuard,
    VeilidConfig,
};

use crate::network::{NetworkState, NetworkWatcher, watch_network_state};
use crate::updates::{HandlerChain, UpdateDispatch, UpdateHandler, UpdateLogger};

/// global api reference so we can use it in the crypto helper below
static API: OnceLock<VeilidAPI> = OnceLock::new();

/// run a closure with access to the veilid cryptosystem
/// this is a shortcut to avoid threading a [`Connection`] through everywhere
/// tho if you do have access to a [`Connection`] at the callsite, using that is preferable
pub fn with_crypto<T>(
    kind: CryptoKind,
    f: impl FnOnce(CryptoSystemGuard<'_>) -> T,
) -> Result<T, ConnectionError> {
    let api = API.get().ok_or(ConnectionError::Closed)?;
    let crypto = api.crypto().map_err(|_| ConnectionError::Closed)?;
    let system = crypto.get(kind).ok_or(ConnectionError::CryptoKind(kind))?;
    Ok(f(system))
}

/// one running veilid node. cloneable: every clone shares the same node.
#[derive(Clone)]
pub struct Connection(Arc<Inner>);

struct Inner {
    // declared first, so dropping the connection stops the tasks before the node.
    stop: Mutex<Option<StopSource>>,
    api: VeilidAPI,
    handlers: Arc<HandlerChain>,
    state: watch::Receiver<NetworkState>,
}

impl Connection {
    /// start a veilid node
    /// (without attaching it to the network so tests can run offline)
    ///
    /// one node per process. calling this twice is unsupported and errors.
    /// that includes after [`Connection::close`], which ends the node for good.
    pub async fn init(config: VeilidConfig) -> Result<Self, ConnectionError> {
        // set up the event handler chain
        let handlers = Arc::new(HandlerChain::new());
        let (dispatch, callback) = UpdateDispatch::new(Arc::clone(&handlers));

        // and start veilid
        let api = veilid_core::api_startup(callback, config)
            .await
            .map_err(|e| ConnectionError::Startup(e.to_string()))?;
        let _ = API.set(api.clone());

        // initialise our network status monitoring
        let stop = StopSource::new();
        let network = NetworkWatcher::new();
        let state = watch_network_state(
            network.subscribe_attachment(),
            network.subscribe_network(),
            stop.token(),
        );
        handlers.add(network);
        handlers.add(UpdateLogger);

        // start the background task once the handlers are configured
        dispatch.spawn(stop.token());

        //  and finally put it all together
        Ok(Self(Arc::new(Inner {
            stop: Mutex::new(Some(stop)),
            api,
            handlers,
            state,
        })))
    }

    /// kicks of the veilid network attachment.
    /// use [`Connection::wait_for_network`] to wait for readiness.
    pub async fn attach(&self) -> Result<(), ConnectionError> {
        self.0
            .api
            .attach()
            .await
            .map_err(|e| ConnectionError::Attach(e.to_string()))
    }

    /// waits until the node is attached and reachable online.
    pub async fn wait_for_network(&self) -> Result<(), ConnectionError> {
        self.network_state()
            .wait_for(|state| state.online)
            .await
            .map(|_| ())
            .map_err(|_| ConnectionError::Closed)
    }

    /// adds a handler to the event dispatch chain.
    pub fn add_update_handler<T: UpdateHandler + Send + Sync + 'static>(&self, handler: T) {
        self.0.handlers.add(handler);
    }

    /// network state watcher
    pub fn network_state(&self) -> watch::Receiver<NetworkState> {
        self.0.state.clone()
    }

    /// underlying veilid api, for anything that's not on the routing context
    pub fn api(&self) -> &VeilidAPI {
        &self.0.api
    }

    /// veilid routing context for doing network ops
    pub fn routing_context(&self) -> Result<RoutingContext, ConnectionError> {
        self.0
            .api
            .routing_context()
            .map_err(|_| ConnectionError::Closed)
    }

    /// veilid cryptosystem
    pub fn crypto(&self) -> Result<VeilidComponentGuard<'_, Crypto>, ConnectionError> {
        self.0.api.crypto().map_err(|_| ConnectionError::Closed)
    }

    /// stops the node. every clone becomes unusable.
    pub async fn close(self) {
        // shut veilid down first, so the drain task sees `Shutdown`
        self.0.api.clone().shutdown().await;
        // and stop all pending background tasks we've got running
        self.stop();
    }

    fn stop(&self) {
        self.0.stop.lock().expect("stop flag poisoned").take();
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConnectionError {
    #[error("veilid startup failed: {0}")]
    Startup(String),
    #[error("veilid attach failed: {0}")]
    Attach(String),
    #[error("the node is shut down")]
    Closed,
    #[error("unsupported crypto kind: {0}")]
    CryptoKind(CryptoKind),
}
