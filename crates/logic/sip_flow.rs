// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Flows: the exact socket or connection that a peer used, for reaching a phone
//! behind NAT. Also the packets that keep such a path open, and when a node that
//! stops is done with its calls.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

/// The path that a peer's message took. Nothing else gets through the NAT in front
/// of a phone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flow {
    /// The UDP socket bound to this address.
    Datagram { local: SocketAddr },
    /// This connection and no other.
    Connection(u64),
}

/// How often a registered phone gets a packet. Many NATs forget a UDP mapping
/// after 30 seconds.
pub const KEEPALIVE_MS: u64 = 25_000;

/// Our socket and the phone's address.
pub type UdpFlow = (SocketAddr, SocketAddr);

struct Keepalive {
    next_ms: u64,
    expires_ms: u64,
}

/// The phones that registered over UDP and need a packet now and then. Lost on a
/// restart, and rebuilt as phones register again.
pub struct Keepalives {
    flows: BTreeMap<UdpFlow, Keepalive>,
    due: BTreeSet<(u64, UdpFlow)>,
    max_flows: usize,
}

impl Keepalives {
    pub fn new(max_flows: usize) -> Self {
        Self {
            flows: BTreeMap::new(),
            due: BTreeSet::new(),
            max_flows,
        }
    }

    pub fn len(&self) -> usize {
        self.flows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.flows.is_empty()
    }

    /// Keep `flow` open for `ttl_ms`; zero stops it. Returns false when the list is
    /// full.
    pub fn register(&mut self, flow: UdpFlow, ttl_ms: u64, now_ms: u64) -> bool {
        self.remove(flow);
        if ttl_ms == 0 {
            return true;
        }
        if self.flows.len() >= self.max_flows {
            return false;
        }
        self.insert(flow, now_ms + ttl_ms, now_ms);
        true
    }

    fn insert(&mut self, flow: UdpFlow, expires_ms: u64, now_ms: u64) {
        let next_ms = now_ms + KEEPALIVE_MS;
        self.due.insert((next_ms, flow));
        self.flows.insert(
            flow,
            Keepalive {
                next_ms,
                expires_ms,
            },
        );
    }

    fn remove(&mut self, flow: UdpFlow) -> Option<Keepalive> {
        let keepalive = self.flows.remove(&flow)?;
        self.due.remove(&(keepalive.next_ms, flow));
        Some(keepalive)
    }

    /// The flows that need a packet now.
    pub fn on_tick(&mut self, now_ms: u64) -> Vec<UdpFlow> {
        let mut flows = Vec::new();
        while let Some(&(at_ms, flow)) = self.due.first().filter(|(at_ms, _)| *at_ms <= now_ms) {
            self.due.remove(&(at_ms, flow));
            let Some(keepalive) = self.flows.remove(&flow) else {
                continue;
            };
            if keepalive.expires_ms > now_ms {
                self.insert(flow, keepalive.expires_ms, now_ms);
                flows.push(flow);
            }
        }
        flows
    }
}

/// What a REGISTER request or its response says about contacts.
#[derive(Clone, Copy, Debug)]
pub struct Registration<'a> {
    pub contacts: &'a [&'a str],
    /// The `Expires` header.
    pub expires: Option<&'a str>,
}

impl Registration<'_> {
    fn header_s(&self) -> Option<u64> {
        self.expires?.trim().parse().ok()
    }
}

const DEFAULT_REGISTRATION_S: u64 = 3_600;
const MAX_REGISTRATION_S: u64 = 86_400;

/// How long an accepted registration lasts; zero when the phone removed it. `None`
/// when the REGISTER named no contact and thus only asked for the list.
pub fn registration_ttl_s(request: Registration, response: Registration) -> Option<u64> {
    let (uri, asked_s) = contact_expiry(request.contacts.first()?);
    let asked_s = asked_s.or(request.header_s());
    if asked_s == Some(0) {
        return Some(0);
    }
    // The response lists every phone of the user, so find this one.
    let granted_s = response
        .contacts
        .iter()
        .map(|contact| contact_expiry(contact))
        .find(|(theirs, _)| *theirs == uri)
        .and_then(|(_, granted_s)| granted_s)
        .or(response.header_s());
    let ttl_s = granted_s.or(asked_s).unwrap_or(DEFAULT_REGISTRATION_S);
    Some(ttl_s.min(MAX_REGISTRATION_S))
}

/// The URI of a contact, and its `expires` parameter.
fn contact_expiry(contact: &str) -> (&str, Option<u64>) {
    let mut quoted = false;
    let open = contact.char_indices().find_map(|(at, c)| match c {
        '"' => {
            quoted = !quoted;
            None
        }
        '<' if !quoted => Some(at + 1),
        _ => None,
    });
    let (uri, params) = match open {
        Some(open) => contact[open..].split_once('>').unwrap_or((&contact[open..], "")),
        None => contact.split_once(';').unwrap_or((contact, "")),
    };
    let expires_s = params.split(';').find_map(|param| {
        let (name, value) = param.split_once('=')?;
        name.trim().eq_ignore_ascii_case("expires").then(|| value.trim().parse().ok())?
    });
    (uri.trim(), expires_s)
}

/// How long the application gets to hang up when the drain limit is reached.
pub const DRAIN_GRACE_MS: u64 = 5_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainStep {
    Wait,
    /// Tell the application to end its calls. Reported once.
    EndCalls,
    Done,
}

/// A node that stops lets its calls finish first, up to a limit.
pub struct Drain {
    limit_ms: u64,
    ended_ms: Option<u64>,
    /// Since when there are no calls left, only goodbyes that nobody confirmed.
    quiet_ms: Option<u64>,
}

impl Drain {
    pub fn new(max_wait_ms: u64, now_ms: u64) -> Self {
        Self {
            limit_ms: now_ms.saturating_add(max_wait_ms),
            ended_ms: None,
            quiet_ms: None,
        }
    }

    /// `ringing` counts INVITEs without a final response, in both directions, and
    /// `live` the calls whose audio runs through this node. `unconfirmed` counts
    /// what is said once, such as a BYE, and lost with a packet if the node is not
    /// there to repeat it.
    pub fn step(
        &mut self,
        ringing: usize,
        live: usize,
        unconfirmed: usize,
        now_ms: u64,
    ) -> DrainStep {
        if ringing == 0 && live == 0 {
            let since_ms = *self.quiet_ms.get_or_insert(now_ms);
            let since_ms = self.ended_ms.unwrap_or(since_ms);
            return if unconfirmed == 0 || now_ms >= since_ms + DRAIN_GRACE_MS {
                DrainStep::Done
            } else {
                DrainStep::Wait
            };
        }
        self.quiet_ms = None;
        match self.ended_ms {
            Some(ended_ms) if now_ms >= ended_ms + DRAIN_GRACE_MS => DrainStep::Done,
            None if now_ms >= self.limit_ms => {
                self.ended_ms = Some(now_ms);
                DrainStep::EndCalls
            }
            _ => DrainStep::Wait,
        }
    }
}
