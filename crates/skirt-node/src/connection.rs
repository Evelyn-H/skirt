//! veilid node management

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use tokio::sync::watch;
use veilid_core::tools::stop_token::StopSource;
use veilid_core::{
    Crypto, CryptoKind, CryptoSystemGuard, RoutingContext, VeilidAPI, VeilidComponentGuard,
    VeilidConfig, VeilidUpdate,
};

use crate::network::{NetworkState, NetworkWatcher, watch_network_state};
use crate::updates::{HandlerChain, UpdateDispatch, UpdateHandler, UpdateLogger};

/// to guard against multiple calls to init
static RUNNING: AtomicBool = AtomicBool::new(false);

fn claim() -> Result<(), ConnectionError> {
    RUNNING
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .map(|_| ())
        .map_err(|_| ConnectionError::AlreadyRunning)
}

pub const CRYPTO_KIND: CryptoKind = veilid_core::CRYPTO_KIND_VLD0;

/// global api reference so we can use it in the crypto helper below
static API: OnceLock<VeilidAPI> = OnceLock::new();

/// run a closure with access to the veilid cryptosystem
/// this is a shortcut to avoid threading a [`Connection`] through everywhere
/// tho if you do have access to a [`Connection`] at the callsite, using that is preferable
pub fn with_crypto<T>(f: impl FnOnce(CryptoSystemGuard<'_>) -> T) -> Result<T, ConnectionError> {
    let api = API.get().ok_or(ConnectionError::Closed)?;
    let crypto = api.crypto().map_err(|_| ConnectionError::Closed)?;
    let system = crypto
        .get(CRYPTO_KIND)
        .ok_or(ConnectionError::CryptoKind(CRYPTO_KIND))?;
    Ok(f(system))
}

/// one running veilid node. cloneable: every clone shares the same node.
#[derive(Clone)]
pub struct Connection(Arc<Inner>);

pub(crate) struct Inner {
    // declared first, so dropping the connection stops the tasks before the node.
    stop: Mutex<Option<StopSource>>,
    pub(crate) api: VeilidAPI,
    handlers: Arc<HandlerChain>,
    state: watch::Receiver<NetworkState>,
}

impl Connection {
    /// start a veilid node
    /// (without attaching it to the network so tests can run offline)
    ///
    /// one node per process. a second call to [`Connection::init`] will return an error.
    pub async fn init(config: VeilidConfig) -> Result<Self, ConnectionError> {
        // make sure we don't start a second node
        claim()?;

        // set up the event handler chain
        let handlers = Arc::new(HandlerChain::new());
        let dispatch = Arc::new(UpdateDispatch::new(Arc::clone(&handlers)));
        let callback = Arc::new(move |update: VeilidUpdate| dispatch.update(&update));

        // and start veilid
        let api = match veilid_core::api_startup(callback, config).await {
            Ok(api) => api,
            Err(e) => {
                RUNNING.store(false, Ordering::SeqCst);
                return Err(ConnectionError::Startup(e.to_string()));
            }
        };

        // "this should never happen"
        // but you never know so let's fail gracefully
        if API.set(api.clone()).is_err() {
            RUNNING.store(false, Ordering::SeqCst);
            return Err(ConnectionError::AlreadyRunning);
        }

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

        //  and finally put it all together
        let connection = Self(Arc::new(Inner {
            stop: Mutex::new(Some(stop)),
            api,
            handlers,
            state,
        }));

        Ok(connection)
    }

    /// kicks of the veilid network attachment.
    /// use [`Connection::wait_for_attachment`] to wait for readiness.
    pub async fn attach(&self) -> Result<(), ConnectionError> {
        self.0
            .api
            .attach()
            .await
            .map_err(|e| ConnectionError::Startup(e.to_string()))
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
        self.stop();
        self.0.api.clone().shutdown().await;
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
    #[error("a node already runs in this process")]
    AlreadyRunning,
    #[error("the node is shut down")]
    Closed,
    #[error("unsupported crypto kind: {0}")]
    CryptoKind(CryptoKind),
}
