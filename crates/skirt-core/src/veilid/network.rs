//! attachment and network state.

use std::time::Duration;

use tokio::sync::watch;
use veilid_core::tools::spawn::spawn_detached;
use veilid_core::tools::stop_token::StopToken;
use veilid_core::{AttachmentState, VeilidStateAttachment, VeilidStateNetwork};

use crate::veilid::UpdateHandler;

/// how often we print network stats
const NETWORK_STATS_INTERVAL: Duration = Duration::from_secs(5);

/// overview of network status
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetworkState {
    pub state: AttachmentState,
    pub online: bool,
    pub bps_down: u64,
    pub bps_up: u64,
    pub peer_count: u64,
}

impl NetworkState {
    fn from_veilid_state(
        attachment: &VeilidStateAttachment,
        network: &VeilidStateNetwork,
    ) -> NetworkState {
        NetworkState {
            state: attachment.state,
            online: is_online(attachment),
            bps_down: network.bps_down.as_u64(),
            bps_up: network.bps_up.as_u64(),
            peer_count: network.peers.len() as u64,
        }
    }
}

/// whether a node in this state can do network operations.
pub fn is_online(attachment: &VeilidStateAttachment) -> bool {
    attachment.public_internet_ready && attachment.state.is_attached()
}

/// monitors veilid network events and exposes watchers
pub(crate) struct NetworkWatcher {
    attachment: watch::Sender<VeilidStateAttachment>,
    network: watch::Sender<VeilidStateNetwork>,
}

impl NetworkWatcher {
    pub(crate) fn new() -> Self {
        let (attachment, _) = watch::channel(VeilidStateAttachment::default());
        let (network, _) = watch::channel(VeilidStateNetwork::default());
        Self {
            attachment,
            network,
        }
    }

    pub(crate) fn subscribe_attachment(&self) -> watch::Receiver<VeilidStateAttachment> {
        self.attachment.subscribe()
    }

    pub(crate) fn subscribe_network(&self) -> watch::Receiver<VeilidStateNetwork> {
        self.network.subscribe()
    }
}

impl UpdateHandler for NetworkWatcher {
    fn state_attachment(&self, attachment: &VeilidStateAttachment) {
        let _ = self.attachment.send_replace(attachment.clone());
    }

    fn state_network(&self, network: &VeilidStateNetwork) {
        let _ = self.network.send_replace(network.clone());
    }

    fn shutdown(&self) {
        let _ = self
            .attachment
            .send_replace(VeilidStateAttachment::default());
        let _ = self.network.send_replace(VeilidStateNetwork::default());
    }
}

/// background task that merges attachment and network channels into one view.
/// the returned receiver only changes when the merged value changes,
/// so a consumer can treat every wakeup as meaningful.
pub(crate) fn watch_network_state(
    mut attachment: watch::Receiver<VeilidStateAttachment>,
    mut network: watch::Receiver<VeilidStateNetwork>,
    mut stop: StopToken,
) -> watch::Receiver<NetworkState> {
    let initial = NetworkState::from_veilid_state(&attachment.borrow(), &network.borrow());
    let (tx, rx) = watch::channel(initial);

    spawn_detached("watch_network_state", async move {
        loop {
            tokio::select! {
                () = &mut stop => break,
                result = attachment.changed() => if result.is_err() { break },
                result = network.changed() => if result.is_err() { break },
            }
            let merged = NetworkState::from_veilid_state(
                &attachment.borrow_and_update(),
                &network.borrow_and_update(),
            );
            tx.send_if_modified(|current| {
                if *current == merged {
                    return false;
                }
                *current = merged.clone();
                true
            });
        }
    });

    rx
}

/// logs the node's network stats periodically until `stop`.
pub(crate) fn log_network_stats(mut state: watch::Receiver<NetworkState>, mut stop: StopToken) {
    spawn_detached("log_network_stats", async move {
        let mut tick = tokio::time::interval(NETWORK_STATS_INTERVAL);
        tick.tick().await;
        loop {
            tokio::select! {
                () = &mut stop => break,
                _ = tick.tick() => {}
            }
            let state = state.borrow_and_update().clone();
            tracing::info!(
                state = %state.state,
                online = state.online,
                peers = state.peer_count,
                down = %format_rate(state.bps_down),
                up = %format_rate(state.bps_up),
                "network stats"
            );
        }
    });
}

/// human-readable bytes per second.
fn format_rate(bytes_per_sec: u64) -> String {
    format!("{}/s", veilid_core::tools::human_byte_count(bytes_per_sec))
}
