// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! SIP between the nodes of a fleet: an answer goes to the node that holds the
//! request, and a request goes out through the node that holds the phone's flow.
//!
//! An outbound request can ring for minutes and be cancelled in the meantime, so
//! it has a stream of its own to the other node. The sending side must confirm
//! the final response there. Without that the other node hangs up, so that no
//! phone is left in a call whose owner is gone.

use super::flow::{flow_closed, RequestHandle};
use super::outbound::{self, Fate, OutboundGuard, OutboundStart};
use super::{SipRequestWire, SipResponseWire, SERVICE};
use anyhow::{anyhow, bail, Context, Result};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a node may take to say that it got a request.
const ACCEPT_TIMEOUT: Duration = Duration::from_secs(5);
/// How often each side shows that it is alive, and how long the other waits.
const ALIVE_INTERVAL: Duration = Duration::from_secs(10);
const SILENCE_MS: u64 = 30_000;
/// A SIP message, whose headers grow a little as JSON.
pub const MAX_PEER_MESSAGE_BYTES: usize = 256 * 1024;
const MAX_IDLE_PER_NODE: usize = 64;
/// How long a stream is kept for the next request. A node that vanished or that
/// restarted under another name would leave its streams here for good.
const MAX_IDLE_MS: u64 = 60_000;

pub trait PeerIo: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> PeerIo for T {}

/// How to reach the SIP service of another node. The implementation proves to
/// each side that the other belongs to the fleet.
pub trait SipPeers: Send + Sync {
    /// Have `node` pass `message` to [`serve_peer_response`].
    fn respond(&self, node: String, message: Vec<u8>) -> BoxFuture<'static, Result<()>>;

    /// Open a stream whose other end `node` passes to [`serve_peer_stream`].
    fn connect(&self, node: String) -> BoxFuture<'static, Result<Box<dyn PeerIo>>>;
}

/// JSON, then the body as it is: a little-endian `u32` with the length of the
/// JSON comes first.
pub(crate) fn encode(meta: &impl Serialize, body: &[u8]) -> Result<Vec<u8>> {
    let meta = serde_json::to_vec(meta)?;
    let mut message = Vec::with_capacity(4 + meta.len() + body.len());
    message.extend_from_slice(&u32::try_from(meta.len())?.to_le_bytes());
    message.extend_from_slice(&meta);
    message.extend_from_slice(body);
    Ok(message)
}

pub(super) fn decode<T: DeserializeOwned>(message: &[u8]) -> Result<(T, Vec<u8>)> {
    let parts = || {
        let (len, rest) = message.split_first_chunk::<4>()?;
        rest.split_at_checked(u32::from_le_bytes(*len) as usize)
    };
    let (meta, body) = parts().context("SIP peer message is cut short")?;
    Ok((serde_json::from_slice(meta)?, body.to_vec()))
}

// ---------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
pub(super) struct PeerResponse {
    pub(super) session: String,
    pub(super) tx_id: u64,
    pub(super) response: SipResponseWire,
}

/// Answer the request that `handle` names, on whichever node it waits.
pub(crate) async fn respond_to_request(handle: &str, mut response: SipResponseWire) -> Result<()> {
    let handle = RequestHandle::parse(handle)?;
    let peers = {
        let service = SERVICE.read().unwrap();
        let service = service.as_ref().context("SIP service not running")?;
        if handle.node == service.identity.node {
            check_session(&handle.session, &service.identity.session)?;
            None
        } else {
            let links = service.links.as_ref();
            Some(links.context("this node is in no fleet")?.peers.clone())
        }
    };
    let Some(peers) = peers else {
        return super::respond_to_transaction(handle.tx_id, response).await;
    };
    let body = std::mem::take(&mut response.body);
    let message = PeerResponse {
        session: handle.session,
        tx_id: handle.tx_id,
        response,
    };
    let message = encode(&message, &body)?;
    let context = || format!("answer a SIP request on node {}", handle.node);
    peers.respond(handle.node.clone(), message).await.with_context(context)
}

/// Whether this process received the request that `handle` names.
pub(super) fn is_ours(handle: &str) -> bool {
    let service = SERVICE.read().unwrap();
    let identity = service.as_ref().map(|service| &service.identity);
    let handle = RequestHandle::parse(handle).ok();
    identity.zip(handle).is_some_and(|(identity, handle)| {
        (handle.node, handle.session) == (identity.node.clone(), identity.session.clone())
    })
}

/// The other half of [`SipPeers::respond`].
pub async fn serve_peer_response(message: &[u8]) -> Result<()> {
    let (mut message, body): (PeerResponse, _) = decode(message)?;
    message.response.body = body;
    {
        let service = SERVICE.read().unwrap();
        let service = service.as_ref().context("SIP service not running")?;
        check_session(&message.session, &service.identity.session)?;
    }
    super::respond_to_transaction(message.tx_id, message.response).await
}

/// Transaction numbers start over with each process. An old one could name the
/// call of somebody else.
fn check_session(theirs: &str, ours: &str) -> Result<()> {
    anyhow::ensure!(theirs == ours, "the node restarted since it received the SIP request");
    Ok(())
}

// ---------------------------------------------------------------------------
// Requests
// ---------------------------------------------------------------------------

pub(super) type Stream = Framed<Box<dyn PeerIo>, LengthDelimitedCodec>;

pub(super) fn framed(io: Box<dyn PeerIo>) -> Stream {
    LengthDelimitedCodec::builder()
        .max_frame_length(MAX_PEER_MESSAGE_BYTES)
        .new_framed(io)
}

/// From the node whose application sends the request.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ToPeer {
    Send {
        flow: String,
        request: Box<SipRequestWire>,
        ring_timeout_ms: Option<u64>,
    },
    /// The application has the final response.
    Finish,
    /// It does not want one, or not any more.
    Cancel,
    /// Also says, as the first message after [`Self::Send`], that the request may
    /// go out. Until then this side can still send it another way.
    Alive,
}

/// From the node that has the flow.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum FromPeer {
    Response(SipResponseWire),
    Error(String),
    Alive,
}

pub(super) async fn write(stream: &mut Stream, message: &impl Serialize, body: &[u8]) -> Result<()> {
    Ok(stream.send(encode(message, body)?.into()).await?)
}

/// The next message. Fails when there is none by `deadline_ms`.
pub(super) async fn read<T: DeserializeOwned>(stream: &mut Stream, deadline_ms: u64) -> Result<(T, Vec<u8>)> {
    match crate::asyncrt::timeout_at(deadline_ms, stream.next()).await {
        Ok(Some(message)) => decode(&message?),
        Ok(None) => bail!("the other node closed the connection"),
        Err(_) => bail!("the other node went silent"),
    }
}

/// Streams to the other nodes.
pub(super) struct PeerLinks {
    peers: Arc<dyn SipPeers>,
    idle: Mutex<HashMap<String, Vec<Idle>>>,
}

struct Idle {
    stream: Stream,
    since_ms: u64,
}

impl PeerLinks {
    pub(super) fn new(peers: Arc<dyn SipPeers>) -> Self {
        Self {
            peers,
            idle: Mutex::default(),
        }
    }

    /// An open stream that the other node has not closed.
    fn checkout(&self, node: &str) -> Option<Stream> {
        let mut idle = self.idle.lock().unwrap();
        let streams = idle.get_mut(node)?;
        loop {
            let Idle { mut stream, since_ms } = streams.pop()?;
            let expired = crate::asyncrt::mono_ms() >= since_ms + MAX_IDLE_MS;
            if !expired && stream.next().now_or_never().is_none() {
                return Some(stream);
            }
        }
    }

    fn park(&self, node: String, stream: Stream) {
        let since_ms = crate::asyncrt::mono_ms();
        let mut idle = self.idle.lock().unwrap();
        idle.retain(|_, streams| {
            streams.retain(|idle| since_ms < idle.since_ms + MAX_IDLE_MS);
            !streams.is_empty()
        });
        let streams = idle.entry(node).or_default();
        if streams.len() < MAX_IDLE_PER_NODE {
            streams.push(Idle { stream, since_ms });
        }
    }

    /// Hand a request to `node`. An error means that it did not go out.
    async fn offer(&self, node: &str, request: Bytes) -> Result<Stream> {
        if let Some(stream) = self.checkout(node) {
            if let Ok(stream) = offer_on(stream, request.clone()).await {
                return Ok(stream);
            }
            // The rest is no better, if the node vanished without a word.
            self.idle.lock().unwrap().remove(node);
        }
        let connect = self.peers.connect(node.to_string());
        let io = crate::asyncrt::timeout(CONNECT_TIMEOUT, connect).await;
        offer_on(framed(io.context("connect")??), request).await
    }

    /// Send a request through `node`, and deliver what comes back.
    pub(super) fn spawn_relay(
        self: Arc<Self>,
        node: String,
        start: OutboundStart,
        fate: watch::Receiver<Fate>,
    ) {
        crate::asyncrt::spawn(async move {
            let id = start.id;
            if let Err(err) = self.relay(node, start, fate).await {
                outbound::deliver(id, Err(format!("{err:#}")));
            }
        })
        .detach();
    }

    async fn relay(
        &self,
        node: String,
        mut start: OutboundStart,
        mut fate: watch::Receiver<Fate>,
    ) -> Result<()> {
        let id = start.id;
        let body = std::mem::take(&mut start.request.body);
        let request = ToPeer::Send {
            flow: start.flow.context("a relayed request has a flow")?,
            request: Box::new(start.request),
            ring_timeout_ms: start.ring_timeout_ms,
        };
        let request = encode(&request, &body)?.into();
        let mut stream = crate::asyncrt::select_biased! {
            "a request that was given up must not go out";
            _ = decided(&mut fate) => return Ok(()),
            offered = self.offer(&node, request) => offered.map_err(|err| {
                flow_closed(format!("node {node} did not take the request: {err:#}"))
            })?,
        };

        let mut heard_ms = crate::asyncrt::mono_ms();
        let mut alive = crate::asyncrt::interval(ALIVE_INTERVAL);
        let (mut ended, mut released) = (false, false);
        while !(ended && released) {
            crate::asyncrt::select! {
                fate = decided(&mut fate), if !released => {
                    released = true;
                    let message = match fate {
                        Fate::Finished => ToPeer::Finish,
                        Fate::Open | Fate::Cancelled => ToPeer::Cancel,
                    };
                    write(&mut stream, &message, &[]).await?;
                }
                message = read(&mut stream, heard_ms + SILENCE_MS) => {
                    let (message, body) = message.with_context(|| format!("node {node}"))?;
                    heard_ms = crate::asyncrt::mono_ms();
                    let event = match message {
                        FromPeer::Alive => continue,
                        FromPeer::Response(response) => Ok(SipResponseWire { body, ..response }),
                        FromPeer::Error(error) => Err(error),
                    };
                    ended = is_last(&event);
                    outbound::deliver(id, event);
                }
                _ = alive.tick() => write(&mut stream, &ToPeer::Alive, &[]).await?,
            }
        }
        self.park(node, stream);
        Ok(())
    }
}

/// Send a request on this stream. The node says that it has it, and sends it out
/// once it hears from here again. So a node that is slow to answer never sends
/// what this one has given up on or offered elsewhere.
async fn offer_on(mut stream: Stream, request: Bytes) -> Result<Stream> {
    stream.send(request).await?;
    let deadline_ms = crate::asyncrt::mono_ms() + ACCEPT_TIMEOUT.as_millis() as u64;
    match read(&mut stream, deadline_ms).await? {
        (FromPeer::Alive, _) => write(&mut stream, &ToPeer::Alive, &[]).await?,
        _ => bail!("unexpected SIP peer message"),
    }
    Ok(stream)
}

/// Whether the caller has the final response or gave up, once either happened.
async fn decided(fate: &mut watch::Receiver<Fate>) -> Fate {
    match fate.wait_for(|fate| *fate != Fate::Open).await {
        Ok(fate) => *fate,
        Err(_) => Fate::Cancelled,
    }
}

fn is_last(event: &Result<SipResponseWire, String>) -> bool {
    !matches!(event, Ok(response) if response.status < 200)
}

/// The other half of [`SipPeers::connect`]: send requests for another node until
/// it closes the stream.
pub async fn serve_peer_stream(io: Box<dyn PeerIo>) {
    let mut stream = framed(io);
    while let Some(Ok(message)) = stream.next().await {
        let served = match decode(&message) {
            Ok((ToPeer::Send { flow, request, ring_timeout_ms }, body)) => {
                let request = SipRequestWire { body, ..*request };
                serve_request(&mut stream, flow, request, ring_timeout_ms).await
            }
            Ok(_) => Err(anyhow!("a request has to come first")),
            Err(err) => Err(err),
        };
        if let Err(err) = served {
            tracing::debug!(error = %format!("{err:#}"), "SIP request for another node ended");
            return;
        }
    }
}

async fn serve_request(
    stream: &mut Stream,
    flow: String,
    request: SipRequestWire,
    ring_timeout_ms: Option<u64>,
) -> Result<()> {
    write(stream, &FromPeer::Alive, &[]).await?;
    let confirmed = read(stream, crate::asyncrt::mono_ms() + SILENCE_MS).await?;
    anyhow::ensure!(matches!(confirmed, (ToPeer::Alive, _)), "the request was withdrawn");
    // Any early return drops this and thus hangs up.
    let guard = OutboundGuard::new();
    let id = guard.id();
    let started = outbound::start_here(OutboundStart {
        id,
        request,
        destination: None,
        forced_transport: None,
        flow: Some(flow),
        ring_timeout_ms,
    });
    if let Err(err) = started {
        outbound::deliver(id, Err(format!("{err:#}")));
    }

    let mut heard_ms = crate::asyncrt::mono_ms();
    let mut alive = crate::asyncrt::interval(ALIVE_INTERVAL);
    let (mut ended, mut released) = (false, false);
    while !(ended && released) {
        crate::asyncrt::select! {
            event = outbound::next_outbound_response(id), if !ended => {
                let event = event.map_err(|err| err.to_string());
                ended = is_last(&event);
                match event {
                    Ok(mut response) => {
                        let body = std::mem::take(&mut response.body);
                        write(stream, &FromPeer::Response(response), &body).await?;
                    }
                    Err(error) => write(stream, &FromPeer::Error(error), &[]).await?,
                }
            }
            message = read(stream, heard_ms + SILENCE_MS) => {
                heard_ms = crate::asyncrt::mono_ms();
                match message?.0 {
                    ToPeer::Alive => {}
                    ToPeer::Finish => {
                        outbound::finish_outbound(id);
                        released = true;
                    }
                    ToPeer::Cancel => {
                        outbound::cancel_outbound(id);
                        released = true;
                    }
                    ToPeer::Send { .. } => bail!("one request at a time"),
                }
            }
            _ = alive.tick() => write(stream, &FromPeer::Alive, &[]).await?,
        }
    }
    Ok(())
}
