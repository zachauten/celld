// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Outbound requests as their callers see them: a bounded queue of responses, and
//! a guard that gives the request up when the caller goes away.

use super::{sip_cmd_sender, SipCommand, SipRequestWire, SipResponseWire, SERVICE};
use anyhow::{anyhow, Context, Result};
use celld_logic::sip::SipTransport;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use tokio::sync::{watch, Notify};

/// Unread provisional responses kept per request. The oldest goes first, since
/// the latest one describes the call.
const MAX_QUEUED_PROVISIONALS: usize = 32;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);
static REQUESTS: LazyLock<Mutex<HashMap<u64, Arc<Outbound>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// An id for one outbound request. Its client transaction uses it too.
pub(super) fn next_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

/// What became of a request on the side of its caller.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Fate {
    #[default]
    Open,
    /// The caller has the final response.
    Finished,
    Cancelled,
}

#[derive(Default)]
struct Outbound {
    events: Mutex<Events>,
    notify: Notify,
    /// For the relay to another node, which cannot see the calls below.
    fate: watch::Sender<Fate>,
}

#[derive(Default)]
struct Events {
    queue: VecDeque<Result<SipResponseWire, String>>,
    /// A final response or an error was queued. Nothing follows it.
    ended: bool,
    /// Another node sends the request.
    relay: Option<Relay>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Relay {
    Invite,
    Other,
}

/// The requests that other nodes send for this one and that have no final response.
#[derive(Default)]
pub(super) struct Relayed {
    pub(super) ringing: usize,
    pub(super) unconfirmed: usize,
}

pub(super) fn relayed() -> Relayed {
    let mut relayed = Relayed::default();
    for request in REQUESTS.lock().unwrap().values() {
        let events = request.events.lock().unwrap();
        match events.relay {
            Some(Relay::Invite) if !events.ended => relayed.ringing += 1,
            Some(Relay::Other) if !events.ended => relayed.unconfirmed += 1,
            _ => {}
        }
    }
    relayed
}

/// Have the other nodes cancel what still rings, and tell the callers why.
pub(super) fn stop_relayed_invites(why: &str) {
    for request in REQUESTS.lock().unwrap().values() {
        let ringing = {
            let events = request.events.lock().unwrap();
            events.relay == Some(Relay::Invite) && !events.ended
        };
        if ringing {
            request.push(Err(why.to_string()));
            request.decide(Fate::Cancelled);
        }
    }
}

impl Outbound {
    /// The first decision stands.
    fn decide(&self, decided: Fate) {
        self.fate.send_if_modified(|fate| {
            let open = *fate == Fate::Open;
            if open {
                *fate = decided;
            }
            open
        });
    }

    fn push(&self, event: Result<SipResponseWire, String>) {
        {
            let mut events = self.events.lock().unwrap();
            if events.ended {
                return;
            }
            events.ended = !matches!(&event, Ok(response) if response.status < 200);
            if !events.ended && events.queue.len() == MAX_QUEUED_PROVISIONALS {
                events.queue.pop_front();
            }
            events.queue.push_back(event);
        }
        self.notify.notify_one();
    }
}

/// What to send, and how.
pub(crate) struct OutboundStart {
    pub(crate) id: u64,
    pub(crate) request: SipRequestWire,
    pub(crate) destination: Option<String>,
    pub(crate) forced_transport: Option<SipTransport>,
    /// A token from `request.flow`. The request takes that path and no other.
    pub(crate) flow: Option<String>,
    pub(crate) ring_timeout_ms: Option<u64>,
}

impl OutboundStart {
    pub(super) fn is_invite(&self) -> bool {
        self.request.method.eq_ignore_ascii_case("INVITE")
    }
}

/// Owns one outbound request. Dropping it before [`finish_outbound`] cancels an INVITE.
pub(crate) struct OutboundGuard(u64);

impl OutboundGuard {
    pub(crate) fn new() -> Self {
        let id = next_id();
        REQUESTS.lock().unwrap().insert(id, Arc::default());
        Self(id)
    }

    pub(crate) fn id(&self) -> u64 {
        self.0
    }
}

impl Drop for OutboundGuard {
    fn drop(&mut self) {
        let mut requests = REQUESTS.lock().unwrap();
        if let Some(request) = requests.remove(&self.0) {
            request.decide(Fate::Cancelled);
            send_cancel(self.0);
        }
    }
}

fn send_cancel(id: u64) {
    if let Some(actor) = sip_cmd_sender() {
        let _ = actor.send(SipCommand::Cancel { id });
    }
}

/// Send a request from this node, or from the one that has its flow, unless it was
/// cancelled first.
pub(crate) fn start_outbound(start: OutboundStart) -> Result<()> {
    let other_node = match &start.flow {
        None => None,
        Some(flow) => {
            let service = SERVICE.read().unwrap();
            let service = service.as_ref().context("SIP service not running")?;
            let node = service.identity.open_flow_token(flow)?.node;
            if node == service.identity.node {
                None
            } else {
                let links = service.links.clone();
                Some((node, links.context("this node is in no fleet")?))
            }
        }
    };
    let Some((node, links)) = other_node else {
        return start_here(start);
    };
    // The relay learns of a cancel that came first from the fate itself.
    let fate = REQUESTS.lock().unwrap().get(&start.id).map(|request| {
        let relay = if start.is_invite() { Relay::Invite } else { Relay::Other };
        request.events.lock().unwrap().relay = Some(relay);
        request.fate.subscribe()
    });
    links.spawn_relay(node, start, fate.context("SIP request was cancelled")?);
    Ok(())
}

/// Hand a request to the SIP actor of this node.
pub(super) fn start_here(start: OutboundStart) -> Result<()> {
    let actor = sip_cmd_sender().ok_or_else(|| anyhow!("SIP service not running"))?;
    // Cancelling takes the same lock, so a CANCEL cannot reach the actor first.
    let requests = REQUESTS.lock().unwrap();
    let live = requests
        .get(&start.id)
        .is_some_and(|request| !request.events.lock().unwrap().ended);
    anyhow::ensure!(live, "SIP request was cancelled");
    actor
        .send(SipCommand::SendRequest(start))
        .map_err(|_| anyhow!("SIP service stopped"))
}

/// The next response, or an error if there will be none.
pub(crate) async fn next_outbound_response(id: u64) -> Result<SipResponseWire> {
    let request = REQUESTS.lock().unwrap().get(&id).cloned();
    let request = request.ok_or_else(|| anyhow!("SIP request is over"))?;
    loop {
        let notified = request.notify.notified();
        {
            let mut events = request.events.lock().unwrap();
            if let Some(event) = events.queue.pop_front() {
                return event.map_err(|message| anyhow!(message));
            }
            anyhow::ensure!(!events.ended, "SIP request is over");
        }
        notified.await;
    }
}

/// The caller has seen the final response, so it owns the call from here.
pub(crate) fn finish_outbound(id: u64) {
    if let Some(request) = REQUESTS.lock().unwrap().remove(&id) {
        request.decide(Fate::Finished);
    }
}

/// Give a request up. Its reader gets an error at once; the CANCEL follows the
/// rules of the transaction.
pub(crate) fn cancel_outbound(id: u64) {
    let requests = REQUESTS.lock().unwrap();
    if let Some(request) = requests.get(&id) {
        // This replaces an unread answer, which is no longer wanted either.
        *request.events.lock().unwrap() = Events {
            queue: VecDeque::from([Err("SIP request was cancelled".to_string())]),
            ended: true,
            relay: None,
        };
        request.notify.notify_one();
        request.decide(Fate::Cancelled);
        send_cancel(id);
    }
}

/// Queue a response or an error for whoever waits on `id`. Returns false when
/// nobody does.
pub(super) fn deliver(id: u64, event: Result<SipResponseWire, String>) -> bool {
    let request = REQUESTS.lock().unwrap().get(&id).cloned();
    match request {
        Some(request) => {
            request.push(event);
            true
        }
        None => false,
    }
}
