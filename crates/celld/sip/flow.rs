// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Names for things on this node that an application may keep and use from
//! another one: a request that waits for its answer, and the flow of a phone.

use super::net::SipNet;
use super::peers::SipPeers;
use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use celld_logic::sip::{Hop, SipTransport};
use celld_logic::sip_flow::Flow;
use hmac::{Hmac, Mac};
use rand::RngCore;
use sha2::Sha256;
use std::net::SocketAddr;
use std::sync::Arc;

/// `send()` in `js/sip.js` looks for this text to give the error its code.
const FLOW_CLOSED: &str = "the SIP flow is closed";

/// How this node takes part in a fleet.
#[derive(Clone)]
pub struct SipFleet {
    pub node: String,
    /// A secret that every node of the fleet has.
    pub key: [u8; 32],
    pub peers: Arc<dyn SipPeers>,
}

impl std::fmt::Debug for SipFleet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SipFleet").field("node", &self.node).finish_non_exhaustive()
    }
}

/// Who this process is, in the names it gives out.
pub(super) struct Identity {
    pub(super) node: String,
    /// New for each process: transaction and connection numbers start over.
    pub(super) session: String,
    flow_key: [u8; 32],
}

/// A request on some node.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct RequestHandle {
    pub(super) node: String,
    pub(super) session: String,
    pub(super) tx_id: u64,
}

impl RequestHandle {
    pub(super) fn parse(handle: &str) -> Result<Self> {
        let parse = || {
            let mut parts = handle.splitn(3, '.');
            let session = parts.next()?.to_string();
            let tx_id = parts.next()?.parse().ok()?;
            let node = parts.next()?.to_string();
            Some(Self {
                node,
                session,
                tx_id,
            })
        };
        parse().ok_or_else(|| {
            anyhow!(
                "this SIP request cannot be answered here: \
                 it does not say which node received it, or an older celld did"
            )
        })
    }
}

impl std::fmt::Display for RequestHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The node name comes last, because it may contain dots.
        write!(f, "{}.{}.{}", self.session, self.tx_id, self.node)
    }
}

/// The contents of `request.flow`. Signed, so that an application cannot be talked
/// into sending to an address of somebody else's choice.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct FlowToken {
    #[serde(rename = "n")]
    pub(super) node: String,
    #[serde(rename = "t")]
    transport: String,
    #[serde(rename = "r")]
    remote: SocketAddr,
    #[serde(rename = "p")]
    path: Path,
}

#[derive(serde::Serialize, serde::Deserialize)]
enum Path {
    /// Our UDP socket, by the address it is bound to. Good after a restart.
    #[serde(rename = "u")]
    Datagram(SocketAddr),
    /// The session of the process, and the connection in it.
    #[serde(rename = "c")]
    Connection(String, u64),
}

impl Identity {
    pub(super) fn new(fleet: Option<&SipFleet>) -> Self {
        let mut session = [0u8; 16];
        crate::asyncrt::rng("sip.session").fill_bytes(&mut session);
        let mut key = [0u8; 32];
        match fleet {
            Some(fleet) => key = fleet.key,
            None => crate::asyncrt::rng("sip.flowkey").fill_bytes(&mut key),
        }
        Self {
            node: fleet.map_or("local", |fleet| &fleet.node).to_string(),
            session: URL_SAFE_NO_PAD.encode(session),
            flow_key: sign(&key, b"celld-sip-flow-v1").finalize().into_bytes().into(),
        }
    }

    pub(super) fn handle(&self, tx_id: u64) -> String {
        let handle = RequestHandle {
            node: self.node.clone(),
            session: self.session.clone(),
            tx_id,
        };
        handle.to_string()
    }

    pub(super) fn flow_token(
        &self,
        transport: SipTransport,
        remote: SocketAddr,
        flow: Flow,
    ) -> String {
        let token = FlowToken {
            node: self.node.clone(),
            transport: transport.as_str().to_string(),
            remote,
            path: match flow {
                Flow::Datagram { local } => Path::Datagram(local),
                Flow::Connection(conn_id) => Path::Connection(self.session.clone(), conn_id),
            },
        };
        let json = serde_json::to_vec(&token).expect("a flow token is plain data");
        let payload = URL_SAFE_NO_PAD.encode(json);
        let mac = sign(&self.flow_key, payload.as_bytes()).finalize().into_bytes();
        format!("{payload}.{}", URL_SAFE_NO_PAD.encode(mac))
    }

    pub(super) fn open_flow_token(&self, token: &str) -> Result<FlowToken> {
        let open = || {
            let (payload, mac) = token.split_once('.')?;
            let mac = URL_SAFE_NO_PAD.decode(mac).ok()?;
            sign(&self.flow_key, payload.as_bytes()).verify_slice(&mac).ok()?;
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()
        };
        // A node without a fleet has a new key after a restart, so this can be an
        // honest token of the process before.
        open().ok_or_else(|| flow_closed("`flow` is not a token that this fleet made"))
    }

    /// The way to the phone, if this process still has it.
    pub(super) fn hop(&self, token: &FlowToken, net: &SipNet) -> Result<Hop> {
        anyhow::ensure!(token.node == self.node, "the SIP flow belongs to node {}", token.node);
        let transport =
            SipTransport::from_name(&token.transport).context("unknown transport in SIP flow")?;
        let flow = match &token.path {
            Path::Datagram(bound) => net
                .udp_socket_at(*bound)
                .map(|(local, _)| Flow::Datagram { local })
                .ok_or_else(|| flow_closed("the node no longer has that socket"))?,
            Path::Connection(session, conn_id) => {
                if *session != self.session {
                    return Err(flow_closed("the node has restarted"));
                }
                // An ACK gets no response that could tell.
                if !net.has_connection(*conn_id) {
                    return Err(flow_closed("the phone disconnected"));
                }
                Flow::Connection(*conn_id)
            }
        };
        Ok(Hop {
            addr: token.remote,
            transport,
            domain: token.remote.ip().to_string(),
            flow: Some(flow),
        })
    }
}

pub(super) fn flow_closed(why: impl std::fmt::Display) -> anyhow::Error {
    anyhow!("{FLOW_CLOSED}: {why}")
}

fn sign(key: &[u8; 32], text: &[u8]) -> Hmac<Sha256> {
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(key).expect("HMAC takes any key length");
    mac.update(text);
    mac
}

#[cfg(test)]
mod tests {
    use super::*;

    struct NoPeers;

    impl SipPeers for NoPeers {
        fn respond(
            &self,
            _node: String,
            _message: Vec<u8>,
        ) -> futures_util::future::BoxFuture<'static, Result<()>> {
            unreachable!()
        }
        fn connect(
            &self,
            _node: String,
        ) -> futures_util::future::BoxFuture<'static, Result<Box<dyn super::super::PeerIo>>>
        {
            unreachable!()
        }
    }

    fn identity(node: &str, key: u8) -> Identity {
        Identity::new(Some(&SipFleet {
            node: node.to_string(),
            key: [key; 32],
            peers: Arc::new(NoPeers),
        }))
    }

    #[test]
    fn a_handle_survives_a_node_name_with_dots() {
        let identity = identity("node.eu-1.example", 1);
        let handle = RequestHandle::parse(&identity.handle(42)).unwrap();
        assert_eq!(handle.node, "node.eu-1.example");
        assert_eq!(handle.session, identity.session);
        assert_eq!(handle.tx_id, 42);
        for bad in ["", "42", "a.b.c"] {
            assert!(RequestHandle::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn any_node_of_the_fleet_reads_a_flow_and_nobody_else_can_make_one() {
        let remote = "198.51.100.7:40000".parse().unwrap();
        let local = "0.0.0.0:5060".parse().unwrap();
        let token = identity("a", 1).flow_token(SipTransport::Udp, remote, Flow::Datagram { local });

        let read = identity("b", 1).open_flow_token(&token).unwrap();
        assert_eq!((read.node.as_str(), read.remote), ("a", remote));

        assert!(identity("a", 2).open_flow_token(&token).is_err());
        let (payload, mac) = token.split_once('.').unwrap();
        let json = String::from_utf8(URL_SAFE_NO_PAD.decode(payload).unwrap()).unwrap();
        let moved = URL_SAFE_NO_PAD.encode(json.replace("198.51.100.7", "203.0.113.99"));
        assert!(identity("a", 1).open_flow_token(&format!("{moved}.{mac}")).is_err());
        assert!(identity("a", 1).open_flow_token("nonsense").is_err());
    }
}
