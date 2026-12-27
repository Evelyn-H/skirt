//! veilid node management

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use tokio::sync::watch;
use veilid_core::tools::stop_token::StopSource;
use veilid_core::{
    Crypto, CryptoKind, CryptoSystemGuard, RoutingContext, VeilidAPI, VeilidComponentGuard,
};

use crate::veilid::network::{NetworkWatcher, log_network_stats, watch_network_state};
use crate::veilid::{HandlerChain, NetworkState, UpdateDispatch, UpdateHandler, UpdateLogger};

/// global api reference so we can use it in the crypto helper below
static API: OnceLock<VeilidAPI> = OnceLock::new();
/// to ensure we only have one node per process.
static RUNNING: AtomicBool = AtomicBool::new(false);

/// run a closure with access to the veilid cryptosystem
/// this is a shortcut to avoid threading a [`Node`] through everywhere
/// tho if you do have access to a [`Node`] at the callsite, using that is preferable
pub fn with_crypto<T>(
    kind: CryptoKind,
    f: impl FnOnce(CryptoSystemGuard<'_>) -> T,
) -> Result<T, NodeError> {
    let api = API.get().ok_or(NodeError::Closed)?;
    let crypto = api.crypto().map_err(|_| NodeError::Closed)?;
    let system = crypto.get(kind).ok_or(NodeError::CryptoKind(kind))?;
    Ok(f(system))
}

/// one running veilid node. cloneable: every clone shares the same node.
#[derive(Clone)]
pub struct Node(Arc<Inner>);

struct Inner {
    // declared first, so dropping the connection stops the tasks before the node.
    stop: Mutex<Option<StopSource>>,
    api: VeilidAPI,
    handlers: Arc<HandlerChain>,
    state: watch::Receiver<NetworkState>,
}

impl Node {
    /// start a veilid node
    /// (without attaching it to the network so tests can run offline)
    ///
    /// this should only ever be called once per process!
    pub async fn new(namespace: &str) -> Result<Self, NodeError> {
        if RUNNING.swap(true, Ordering::AcqRel) {
            return Err(NodeError::AlreadyRunning);
        }

        // set up the event handler chain
        let handlers = Arc::new(HandlerChain::new());
        let (dispatch, callback) = UpdateDispatch::new(Arc::clone(&handlers));

        let data_dir = std::env::var_os("SKIRT_DATA")
            .map_or_else(|| PathBuf::from(".skirt"), PathBuf::from)
            .join(namespace);

        // build our configuration
        let config = veilid_core::VeilidConfig {
            program_name: "skirt".into(),
            namespace: namespace.into(),
            protected_store: veilid_core::VeilidConfigProtectedStore {
                allow_insecure_fallback: true,
                directory: data_dir.join("protected").to_string_lossy().to_string(),
                ..Default::default()
            },
            block_store: veilid_core::VeilidConfigBlockStore {
                directory: data_dir.join("block").to_string_lossy().to_string(),
                ..Default::default()
            },
            table_store: veilid_core::VeilidConfigTableStore {
                directory: data_dir.join("table").to_string_lossy().to_string(),
                ..Default::default()
            },
            ..Default::default()
        };

        // and start veilid
        let api = match veilid_core::api_startup(callback, config).await {
            Ok(api) => api,
            Err(e) => {
                RUNNING.store(false, Ordering::Release);
                return Err(NodeError::Startup(e.to_string()));
            }
        };
        let _ = API.set(api.clone());

        // initialise our network status monitoring
        let stop = StopSource::new();
        let network = NetworkWatcher::new();
        let state = watch_network_state(
            network.subscribe_attachment(),
            network.subscribe_network(),
            stop.token(),
        );
        // background task to periodically log said stats
        log_network_stats(state.clone(), stop.token());
        // and the handlers
        handlers.add(network);
        handlers.add(UpdateLogger);

        // start the update dispatch task once the handlers are configured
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
    /// use [`Node::wait_for_network`] to wait for readiness.
    pub async fn attach(&self) -> Result<(), NodeError> {
        self.0
            .api
            .attach()
            .await
            .map_err(|e| NodeError::Attach(e.to_string()))
    }

    /// waits until the node is attached and reachable online.
    pub async fn wait_for_network(&self) -> Result<(), NodeError> {
        self.network_state()
            .wait_for(|state| state.online)
            .await
            .map(|_| ())
            .map_err(|_| NodeError::Closed)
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
    pub fn routing_context(&self) -> Result<RoutingContext, NodeError> {
        self.0.api.routing_context().map_err(|_| NodeError::Closed)
    }

    /// veilid routing context with a given sequencing preference
    pub fn routing_context_with(
        &self,
        sequencing: veilid_core::Sequencing,
    ) -> Result<RoutingContext, NodeError> {
        self.0
            .api
            .routing_context()
            .map(|context| context.with_sequencing(sequencing))
            .map_err(|_| NodeError::Closed)
    }

    /// veilid cryptosystem
    pub fn crypto(&self) -> Result<VeilidComponentGuard<'_, Crypto>, NodeError> {
        self.0.api.crypto().map_err(|_| NodeError::Closed)
    }

    /// imports a published private route blob, returning its route id.
    /// (local, no network round-trip)
    pub fn import_route(&self, blob: &[u8]) -> Result<veilid_core::RouteId, NodeError> {
        self.0
            .api
            .import_remote_private_route(blob.to_vec())
            .map_err(NodeError::RouteImport)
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
pub enum NodeError {
    #[error("a skirt node is already running in this process")]
    AlreadyRunning,
    #[error("veilid startup failed: {0}")]
    Startup(String),
    #[error("veilid attach failed: {0}")]
    Attach(String),
    #[error("the node is shut down")]
    Closed,
    #[error("unsupported crypto kind: {0}")]
    CryptoKind(CryptoKind),
    #[error("could not import route: {0}")]
    RouteImport(veilid_core::VeilidAPIError),
}
