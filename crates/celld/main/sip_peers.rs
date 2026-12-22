// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! How the SIP service of this node reaches the ones of other nodes: a signed
//! POST for an answer, and a peer tunnel for a request.

use super::*;
use celld::sip::{PeerIo, SipPeers, MAX_PEER_MESSAGE_BYTES};
use futures_util::future::BoxFuture;
use std::collections::HashMap;
use std::sync::Mutex;

const RESPOND_PATH: &str = "/peer/sip/respond";
const RESPOND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

struct Address {
    addr: String,
    expires_ms: u64,
}

struct Inner {
    http: reqwest::Client,
    auth: Arc<PeerAuth>,
    bucket: Bucket,
    /// From the leases of the nodes, to read each only once while it is good.
    addresses: Mutex<HashMap<String, Address>>,
}

/// Every address comes from the lease of a node, never from the application.
#[derive(Clone)]
pub(super) struct FleetSipPeers(Arc<Inner>);

/// The other node cannot have seen the request.
struct NotDelivered(anyhow::Error);

impl FleetSipPeers {
    pub(super) fn new(http: reqwest::Client, auth: Arc<PeerAuth>, bucket: Bucket) -> Self {
        Self(Arc::new(Inner {
            http,
            auth,
            bucket,
            addresses: Mutex::default(),
        }))
    }

    async fn address(&self, node: &str) -> anyhow::Result<String> {
        let now_ms = now_ms();
        if let Some(known) = self.0.addresses.lock().unwrap().get(node) {
            if known.expires_ms > now_ms {
                return Ok(known.addr.clone());
            }
        }
        let lease = fleet::live_node_address(&self.0.bucket, node).await?;
        let (addr, expires_ms) = lease.with_context(|| format!("node {node} is not running"))?;
        let mut addresses = self.0.addresses.lock().unwrap();
        addresses.retain(|_, address| address.expires_ms > now_ms);
        let address = Address {
            addr: addr.clone(),
            expires_ms,
        };
        addresses.insert(node.to_string(), address);
        Ok(addr)
    }

    /// Run `call` with the address of `node`, and again with a fresh one if that
    /// address leads nowhere.
    async fn at_node<T, F>(&self, node: &str, call: impl Fn(String) -> F) -> anyhow::Result<T>
    where
        F: std::future::Future<Output = Result<anyhow::Result<T>, NotDelivered>>,
    {
        if let Ok(outcome) = call(self.address(node).await?).await {
            return outcome;
        }
        self.0.addresses.lock().unwrap().remove(node);
        call(self.address(node).await?).await.unwrap_or_else(|NotDelivered(error)| Err(error))
    }

    async fn post_answer(
        &self,
        node: &str,
        addr: &str,
        message: &[u8],
    ) -> Result<anyhow::Result<()>, NotDelivered> {
        let request = self.0.http.post(format!("http://{addr}{RESPOND_PATH}"));
        let request = match self.0.auth.sign(request, "POST", RESPOND_PATH, message, node) {
            Ok(request) => request.timeout(RESPOND_TIMEOUT).body(message.to_vec()),
            Err(error) => return Ok(Err(error)),
        };
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) if error.is_connect() => return Err(NotDelivered(error.into())),
            Err(error) => return Ok(Err(error.into())),
        };
        if response.headers().contains_key(STALE_ROUTE_HEADER) {
            let error = anyhow::anyhow!("another node has the address of {node}");
            return Err(NotDelivered(error));
        }
        Ok(match response.status() {
            status if status.is_success() => Ok(()),
            StatusCode::NOT_FOUND => Err(anyhow::anyhow!(
                "node {node} runs a celld that takes no SIP answers from other nodes"
            )),
            _ => Err(anyhow::anyhow!(response.text().await.unwrap_or_default())),
        })
    }

    async fn open_tunnel(
        &self,
        node: &str,
        addr: &str,
    ) -> Result<anyhow::Result<Box<dyn PeerIo>>, NotDelivered> {
        let peer = peer_tunnel::Peer {
            http: &self.0.http,
            auth: &self.0.auth,
            addr,
            node,
        };
        // Nothing of the request has left yet, whatever went wrong.
        match peer_tunnel::dial(&peer, peer_tunnel::SIP_KIND).await {
            Ok(stream) => Ok(Ok(Box::new(stream))),
            Err(error) => Err(NotDelivered(error)),
        }
    }
}

impl SipPeers for FleetSipPeers {
    fn respond(&self, node: String, message: Vec<u8>) -> BoxFuture<'static, anyhow::Result<()>> {
        let peers = self.clone();
        Box::pin(async move {
            let post = |addr: String| {
                let (peers, node, message) = (&peers, &node, &message);
                async move { peers.post_answer(node, &addr, message).await }
            };
            peers.at_node(&node, post).await
        })
    }

    fn connect(&self, node: String) -> BoxFuture<'static, anyhow::Result<Box<dyn PeerIo>>> {
        let peers = self.clone();
        Box::pin(async move {
            let open = |addr: String| {
                let (peers, node) = (&peers, &node);
                async move { peers.open_tunnel(node, &addr).await }
            };
            peers.at_node(&node, open).await
        })
    }
}

/// `/peer/sip/respond`: another node answers a request that this one received.
pub(super) async fn internal_respond(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let message = match verified_peer_body(request, &app, MAX_PEER_MESSAGE_BYTES, "SIP answer").await
    {
        Ok((_, message)) => message,
        Err(denied) => return *denied,
    };
    peer_response(match celld::sip::serve_peer_response(&message).await {
        Ok(()) => response(StatusCode::OK, "{\"ok\":true}"),
        Err(error) => response(StatusCode::CONFLICT, format!("{error:#}")),
    })
}
