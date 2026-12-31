//! Peer and network methods.

use std::{
    net::SocketAddr,
    str::FromStr,
    sync::{Arc, PoisonError, atomic::Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use rand::seq::SliceRandom;
use rbtc::{
    inbound::PeerSignal,
    p2p::{BYTES_RECEIVED, BYTES_SENT},
    peer_store::RedbPeerStore,
};
use serde_json::{Value, json};

use super::{
    super::unix_time, NOT_READY, NodeRpcOperator, Params, RpcResult, STORAGE, error, integer,
    string,
};

const NETWORKS: [&str; 5] = ["ipv4", "ipv6", "onion", "i2p", "cjdns"];

impl NodeRpcOperator {
    fn peer_store(&self) -> RpcResult<Arc<RedbPeerStore>> {
        let source = self.source.as_ref();
        source
            .and_then(|source| source.peer_store())
            .ok_or(NOT_READY)
    }

    /// Whether an inbound peer has this address.
    fn is_inbound(&self, address: SocketAddr) -> bool {
        self.status.inbound.as_ref().is_some_and(|inbound| {
            let mut peers = inbound.snapshot().peers.into_iter();
            peers.any(|peer| peer.address == address)
        })
    }
}

pub(super) fn ping(node: &NodeRpcOperator) {
    if let Some(inbound) = &node.status.inbound {
        inbound.signal(PeerSignal::Ping);
    }
    // The session with the active peer pings it whenever its poll ends.
    node.runtime_control.session_wake.notify_one();
}

pub(super) fn disconnect_node(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    const NOT_CONNECTED: super::LocalRpcOperatorError =
        error(-29, "Node not found in connected nodes");
    // Peers have no numbers here, so only the address can name one.
    let address = string(params.required(0)?)?;
    let address = SocketAddr::from_str(address).map_err(|_| NOT_CONNECTED)?;
    if node.active_peer == Some(address) {
        let control = &node.runtime_control;
        control.disconnect_requested.store(true, Ordering::Release);
        control.session_wake.notify_one();
    } else if let Some(inbound) = node
        .status
        .inbound
        .as_ref()
        .filter(|_| node.is_inbound(address))
    {
        inbound.signal(PeerSignal::Disconnect(address));
    } else {
        return Err(NOT_CONNECTED);
    }
    Ok(Value::Null)
}

/// Nodes given to `addnode` since the start.
pub(super) fn get_added_node_info(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    const NOT_ADDED: super::LocalRpcOperatorError = error(-24, "Error: Node has not been added.");
    let wanted = params.get(0).map(string).transpose()?;
    let wanted = wanted
        .map(|address| SocketAddr::from_str(address).map_err(|_| NOT_ADDED))
        .transpose()?;
    let added = node.runtime_control.added_nodes.lock();
    let mut added = added.unwrap_or_else(PoisonError::into_inner).clone();
    if let Some(wanted) = wanted {
        added.retain(|address| *address == wanted);
        if added.is_empty() {
            return Err(NOT_ADDED);
        }
    }
    let nodes = added.into_iter().map(|address| {
        let direction = if node.active_peer == Some(address) {
            Some("outbound")
        } else {
            node.is_inbound(address).then_some("inbound")
        };
        let addresses = direction.iter();
        let addresses =
            addresses.map(|direction| json!({"address": address, "connected": direction}));
        json!({
            "addednode": address,
            "connected": direction.is_some(),
            "addresses": addresses.collect::<Vec<_>>(),
        })
    });
    Ok(nodes.collect())
}

/// Byte totals cover whole messages, without the v2 transport handshake. The
/// upload target covers historical blocks only, as this node applies it.
pub(super) fn get_net_totals(node: &NodeRpcOperator) -> RpcResult {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| STORAGE)?;
    let (target, used, seconds_left) = node.status.inbound.as_ref().map_or((0, 0, 0), |inbound| {
        let stats = inbound.snapshot();
        (
            stats.historical_upload_target_bytes,
            stats.historical_upload_bytes_24h,
            inbound.upload_window_seconds_left(),
        )
    });
    let reached = target != 0 && used >= target;
    Ok(json!({
        "totalbytesrecv": BYTES_RECEIVED.load(Ordering::Relaxed),
        "totalbytessent": BYTES_SENT.load(Ordering::Relaxed),
        "timemillis": u64::try_from(now.as_millis()).map_err(|_| STORAGE)?,
        "uploadtarget": {
            "timeframe": 24 * 60 * 60,
            "target": target,
            "target_reached": reached,
            "serve_historical_blocks": !reached,
            "bytes_left_in_cycle": target.saturating_sub(used),
            "time_left_in_cycle": if target == 0 { 0 } else { seconds_left },
        },
    }))
}

/// Addresses the node would hand to a peer, in random order. The store holds
/// at most 6,144.
pub(super) fn get_node_addresses(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let count = params.get(0).map_or(Ok(1), integer)?;
    let count = usize::try_from(count).map_err(|_| error(-8, "Address count out of range"))?;
    let network = params.get(1).map(string).transpose()?;
    if network.is_some_and(|network| !NETWORKS.contains(&network)) {
        return Err(error(-8, "Network not recognized"));
    }
    let now = unix_time().map_err(|_| STORAGE)?;
    let mut peers = node.peer_store()?.known_peers(now).map_err(|_| STORAGE)?;
    peers.retain(|peer| peer.usable && network.is_none_or(|network| peer.network == network));
    peers.shuffle(&mut rand::rng());
    // Zero asks for every address.
    peers.truncate(if count == 0 { usize::MAX } else { count });
    let peers = peers.into_iter().map(|peer| {
        json!({
            "time": peer.last_seen,
            "services": peer.services,
            "address": peer.host,
            "port": peer.port,
            "network": peer.network,
        })
    });
    Ok(peers.collect())
}

/// Counts stored addresses; `tried` ones have had a successful connection.
pub(super) fn get_addrman_info(node: &NodeRpcOperator) -> RpcResult {
    let now = unix_time().map_err(|_| STORAGE)?;
    let peers = node.peer_store()?.known_peers(now).map_err(|_| STORAGE)?;
    let count = |network: Option<&str>| {
        let peers = peers
            .iter()
            .filter(|peer| network.is_none_or(|network| peer.network == network));
        let (tried, untried): (Vec<_>, Vec<_>) = peers.partition(|peer| peer.tried);
        json!({"new": untried.len(), "tried": tried.len(), "total": untried.len() + tried.len()})
    };
    let mut result = json!({"all_networks": count(None)});
    for network in NETWORKS {
        result[network] = count(Some(network));
    }
    Ok(result)
}

pub(super) fn clear_banned(node: &NodeRpcOperator) -> RpcResult {
    let store = node.peer_store()?;
    store.clear_discouragements().map_err(|_| STORAGE)?;
    Ok(Value::Null)
}
