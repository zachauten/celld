// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Who may use how much of the SIP service.
//!
//! A flood can fake a new source address for every UDP packet, so limits per
//! source are not enough. The global caps therefore keep a share for traffic
//! that a flood cannot imitate: trusted networks, sources that authenticated
//! recently, and requests inside a call that exists.
//!
//! Zero I/O, no clocks: timestamps are passed as `now_ms`.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv6Addr};

/// An address range such as `192.0.2.0/24`. A bare address is a range of one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cidr {
    network: IpAddr,
    prefix: u8,
}

impl std::str::FromStr for Cidr {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, String> {
        let invalid = || format!("invalid address range {value:?}: expected IP or IP/PREFIX");
        let (address, prefix) = match value.split_once('/') {
            Some((address, prefix)) => (address, Some(prefix)),
            None => (value, None),
        };
        let address: IpAddr = address.parse().map_err(|_| invalid())?;
        let bits = if address.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix {
            Some(prefix) => prefix.parse().ok().filter(|p| *p <= bits).ok_or_else(invalid)?,
            None => bits,
        };
        let network = mask(address, prefix);
        if network != address {
            // `10.1.2.3/8` could mean the host or the network. Don't guess.
            return Err(format!("invalid address range {value:?}: did you mean {network}/{prefix}?"));
        }
        Ok(Self { network, prefix })
    }
}

impl Cidr {
    pub fn contains(&self, address: IpAddr) -> bool {
        let address = address.to_canonical();
        address.is_ipv4() == self.network.is_ipv4() && mask(address, self.prefix) == self.network
    }

    /// Parse a comma-separated list. Blank entries are skipped.
    pub fn parse_list(value: &str) -> Result<Vec<Self>, String> {
        value
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .map(str::parse)
            .collect()
    }
}

fn mask(address: IpAddr, prefix: u8) -> IpAddr {
    match address {
        IpAddr::V4(ip) => {
            let keep = u32::MAX.checked_shl(32 - u32::from(prefix)).unwrap_or(0);
            IpAddr::V4((ip.to_bits() & keep).into())
        }
        IpAddr::V6(ip) => {
            let keep = u128::MAX.checked_shl(128 - u32::from(prefix)).unwrap_or(0);
            IpAddr::V6(Ipv6Addr::from_bits(ip.to_bits() & keep))
        }
    }
}

/// What a limit per source counts: an IPv4 address, or the /64 that one IPv6
/// customer controls.
fn source_key(address: IpAddr) -> IpAddr {
    match address.to_canonical() {
        v4 @ IpAddr::V4(_) => v4,
        v6 => mask(v6, 64),
    }
}

/// How far a message can be told apart from a flood.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceClass {
    /// From a network the operator listed.
    Trusted,
    /// The source passed authentication recently.
    Authenticated,
    /// Inside a call that exists. The caller had to see its tag to know it.
    InCall,
    Unknown,
}

impl SourceClass {
    fn may_use_reserve(self) -> bool {
        self != Self::Unknown
    }
}

/// Why something was turned away.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropReason {
    /// Its address is denied, or an allow list leaves it out.
    Denied,
    RateLimited,
    /// The queue in front of the SIP actor is full.
    QueueFull,
    TransactionsFull,
    DispatchesFull,
    ConnectionsFull,
    Malformed,
}

impl DropReason {
    pub const ALL: [Self; 7] = [
        Self::Denied,
        Self::RateLimited,
        Self::QueueFull,
        Self::TransactionsFull,
        Self::DispatchesFull,
        Self::ConnectionsFull,
        Self::Malformed,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Denied => "denied",
            Self::RateLimited => "rate_limited",
            Self::QueueFull => "queue_full",
            Self::TransactionsFull => "transactions_full",
            Self::DispatchesFull => "dispatches_full",
            Self::ConnectionsFull => "connections_full",
            Self::Malformed => "malformed",
        }
    }
}

#[derive(Clone, Debug)]
pub struct AdmissionConfig {
    /// When not empty, only these and the trusted networks may send.
    pub allow: Vec<Cidr>,
    /// Refused even when another list has them.
    pub deny: Vec<Cidr>,
    /// Exempt from the limits per source.
    pub trusted: Vec<Cidr>,
    /// Messages per second from one source, and how many it may save up.
    pub source_rate: u32,
    pub source_burst: u32,
    /// Sources remembered at once.
    pub max_sources: usize,
    /// Open server transactions, in slots. See [`transaction_slots`].
    pub max_transactions: usize,
    /// Handlers that run at the same time.
    pub max_dispatches: usize,
    pub max_connections: usize,
    pub max_connections_per_source: usize,
}

impl Default for AdmissionConfig {
    fn default() -> Self {
        Self {
            allow: Vec::new(),
            deny: Vec::new(),
            trusted: Vec::new(),
            source_rate: 100,
            source_burst: 200,
            max_sources: 65_536,
            max_transactions: 65_536,
            max_dispatches: 4_096,
            max_connections: 4_096,
            max_connections_per_source: 64,
        }
    }
}

/// How many transaction slots a request takes. A transaction keeps its request,
/// so a large one has to count for more.
pub fn transaction_slots(message_bytes: usize) -> usize {
    1 + message_bytes / 1024
}

/// How much one failed login costs, in messages.
const AUTH_FAILURE_COST: u32 = 10;
/// How long a source counts as authenticated.
const AUTHENTICATED_MS: u64 = 3_600_000;

/// A share of a node's capacity, of which a quarter is kept for traffic that a
/// flood cannot imitate.
#[derive(Debug)]
struct Capacity {
    max: usize,
    used: usize,
    used_by_unknown: usize,
}

impl Capacity {
    fn new(max: usize) -> Self {
        Self {
            max,
            used: 0,
            used_by_unknown: 0,
        }
    }

    fn has_room(&self, class: SourceClass, slots: usize) -> bool {
        self.used + slots <= self.max
            && (class.may_use_reserve()
                || self.used_by_unknown + slots <= self.max - self.max / 4)
    }

    fn take(&mut self, class: SourceClass, slots: usize) {
        self.used += slots;
        if !class.may_use_reserve() {
            self.used_by_unknown += slots;
        }
    }

    fn release(&mut self, class: SourceClass, slots: usize) {
        self.used = self.used.saturating_sub(slots);
        if !class.may_use_reserve() {
            self.used_by_unknown = self.used_by_unknown.saturating_sub(slots);
        }
    }
}

/// A map that forgets what was not used lately. It holds at most `max` entries,
/// in two halves: when the young half fills up it becomes the old one, and the
/// previous old half is dropped.
#[derive(Debug)]
struct Recent<V> {
    max: usize,
    young: BTreeMap<IpAddr, V>,
    old: BTreeMap<IpAddr, V>,
}

impl<V> Recent<V> {
    fn new(max: usize) -> Self {
        Self {
            max,
            young: BTreeMap::new(),
            old: BTreeMap::new(),
        }
    }

    fn insert(&mut self, key: IpAddr, value: V) {
        self.old.remove(&key);
        if self.young.len() >= (self.max / 2).max(1) && !self.young.contains_key(&key) {
            self.old = std::mem::take(&mut self.young);
        }
        self.young.insert(key, value);
    }

    fn get(&self, key: &IpAddr) -> Option<&V> {
        self.young.get(key).or_else(|| self.old.get(key))
    }

    fn remove(&mut self, key: &IpAddr) -> Option<V> {
        self.young.remove(key).or_else(|| self.old.remove(key))
    }

    fn len(&self) -> usize {
        self.young.len() + self.old.len()
    }
}

/// Tokens in thousandths, so that a refill per millisecond is a whole number.
#[derive(Clone, Copy, Debug)]
struct Bucket {
    millitokens: i64,
    refilled_at_ms: u64,
}

/// The answer for one message, before it is parsed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageDecision {
    Accept(SourceClass),
    Denied,
    /// A datagram is dropped. A connection can stop reading for this long.
    RateLimited { retry_after_ms: u64 },
}

/// A snapshot for operators.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionStats {
    pub dropped: [(DropReason, u64); DropReason::ALL.len()],
    pub sources: usize,
    pub transactions: usize,
    pub dispatches: usize,
    pub connections: usize,
}

#[derive(Debug)]
pub struct Admission {
    config: AdmissionConfig,
    buckets: Recent<Bucket>,
    /// When each source stops counting as authenticated.
    authenticated: Recent<u64>,
    transactions: Capacity,
    dispatches: Capacity,
    connections: usize,
    connections_by_source: BTreeMap<IpAddr, usize>,
    dropped: [u64; DropReason::ALL.len()],
}

impl Admission {
    pub fn new(config: AdmissionConfig) -> Self {
        Self {
            buckets: Recent::new(config.max_sources),
            authenticated: Recent::new(config.max_sources),
            transactions: Capacity::new(config.max_transactions),
            dispatches: Capacity::new(config.max_dispatches),
            connections: 0,
            connections_by_source: BTreeMap::new(),
            dropped: [0; DropReason::ALL.len()],
            config,
        }
    }

    pub fn is_trusted(&self, source: IpAddr) -> bool {
        self.config.trusted.iter().any(|range| range.contains(source))
    }

    fn is_denied(&self, source: IpAddr) -> bool {
        let listed = |ranges: &[Cidr]| ranges.iter().any(|range| range.contains(source));
        listed(&self.config.deny)
            || !(self.config.allow.is_empty() || listed(&self.config.allow))
                && !self.is_trusted(source)
    }

    /// Judge one message by its source alone.
    pub fn on_message(&mut self, source: IpAddr, now_ms: u64) -> MessageDecision {
        if self.is_denied(source) {
            self.count(DropReason::Denied);
            return MessageDecision::Denied;
        }
        if self.is_trusted(source) {
            return MessageDecision::Accept(SourceClass::Trusted);
        }
        let mut bucket = self.bucket(source, now_ms);
        let retry_after_ms = if bucket.millitokens >= 1000 {
            bucket.millitokens -= 1000;
            None
        } else {
            let missing = (1000 - bucket.millitokens) as u64;
            Some(missing.div_ceil(u64::from(self.config.source_rate.max(1))))
        };
        self.buckets.insert(source_key(source), bucket);
        if let Some(retry_after_ms) = retry_after_ms {
            self.count(DropReason::RateLimited);
            return MessageDecision::RateLimited { retry_after_ms };
        }
        MessageDecision::Accept(self.class(source, now_ms))
    }

    fn bucket(&self, source: IpAddr, now_ms: u64) -> Bucket {
        let full = i64::from(self.config.source_burst) * 1000;
        let millitokens = match self.buckets.get(&source_key(source)) {
            Some(bucket) => {
                let elapsed = now_ms.saturating_sub(bucket.refilled_at_ms).min(3_600_000) as i64;
                (bucket.millitokens + elapsed * i64::from(self.config.source_rate)).min(full)
            }
            None => full,
        };
        Bucket {
            millitokens,
            refilled_at_ms: now_ms,
        }
    }

    /// What is known about `source` from its address alone.
    pub fn class(&self, source: IpAddr, now_ms: u64) -> SourceClass {
        if self.is_trusted(source) {
            SourceClass::Trusted
        } else if self
            .authenticated
            .get(&source_key(source))
            .is_some_and(|until_ms| now_ms < *until_ms)
        {
            SourceClass::Authenticated
        } else {
            SourceClass::Unknown
        }
    }

    /// The application checked the credentials of a request from `source`.
    pub fn on_auth_result(&mut self, source: IpAddr, passed: bool, now_ms: u64) {
        if self.is_trusted(source) {
            return;
        }
        let key = source_key(source);
        if passed {
            self.authenticated.insert(key, now_ms + AUTHENTICATED_MS);
            return;
        }
        // A source that also sends bad passwords loses its privilege, and may
        // go into debt, so that guessing gets slower than the message rate.
        self.authenticated.remove(&key);
        let mut bucket = self.bucket(source, now_ms);
        let debt = -i64::from(self.config.source_burst) * 1000;
        bucket.millitokens =
            (bucket.millitokens - i64::from(AUTH_FAILURE_COST) * 1000).max(debt);
        self.buckets.insert(key, bucket);
    }

    /// Whether a new request may open a transaction and run the handler. Takes
    /// nothing yet, because the request may turn out to be a repeat.
    pub fn check_request(&self, class: SourceClass, slots: usize) -> Result<(), DropReason> {
        let refused = if !self.transactions.has_room(class, slots) {
            DropReason::TransactionsFull
        } else if !self.dispatches.has_room(class, 1) {
            DropReason::DispatchesFull
        } else {
            return Ok(());
        };
        Err(refused)
    }

    pub fn open_transaction(&mut self, class: SourceClass, slots: usize) {
        self.transactions.take(class, slots);
    }

    pub fn close_transaction(&mut self, class: SourceClass, slots: usize) {
        self.transactions.release(class, slots);
    }

    pub fn open_dispatch(&mut self, class: SourceClass) {
        self.dispatches.take(class, 1);
    }

    pub fn close_dispatch(&mut self, class: SourceClass) {
        self.dispatches.release(class, 1);
    }

    /// Whether `source` may open one more connection. Pair it with
    /// [`Self::close_connection`].
    pub fn open_connection(&mut self, source: IpAddr) -> Result<(), DropReason> {
        if self.is_denied(source) {
            self.count(DropReason::Denied);
            return Err(DropReason::Denied);
        }
        let trusted = self.is_trusted(source);
        // The same reserve as above: strangers cannot take the last quarter.
        let max = self.config.max_connections;
        let max = if trusted { max } else { max - max / 4 };
        let of_source = self.connections_by_source.get(&source_key(source)).copied();
        if self.connections >= max
            || !trusted && of_source.unwrap_or(0) >= self.config.max_connections_per_source
        {
            self.count(DropReason::ConnectionsFull);
            return Err(DropReason::ConnectionsFull);
        }
        self.connections += 1;
        *self.connections_by_source.entry(source_key(source)).or_default() += 1;
        Ok(())
    }

    pub fn close_connection(&mut self, source: IpAddr) {
        let key = source_key(source);
        if let Some(open) = self.connections_by_source.get_mut(&key) {
            self.connections -= 1;
            *open -= 1;
            if *open == 0 {
                self.connections_by_source.remove(&key);
            }
        }
    }

    pub fn count(&mut self, reason: DropReason) {
        self.dropped[reason as usize] += 1;
    }

    pub fn stats(&self) -> AdmissionStats {
        AdmissionStats {
            dropped: DropReason::ALL.map(|reason| (reason, self.dropped[reason as usize])),
            sources: self.buckets.len(),
            transactions: self.transactions.used,
            dispatches: self.dispatches.used,
            connections: self.connections,
        }
    }
}

/// The answered calls on this node, by Call-ID and our own tag.
///
/// The peer learns our tag only from our messages, so a flood with invented
/// addresses cannot name an entry.
#[derive(Debug)]
pub struct ActiveCalls {
    max: usize,
    next_seq: u64,
    seq_by_call: BTreeMap<(String, String), u64>,
    by_age: BTreeMap<u64, (u64, (String, String))>,
}

/// A call whose BYE never came is forgotten after this long.
const MAX_CALL_AGE_MS: u64 = 24 * 3_600_000;

impl ActiveCalls {
    pub fn new(max: usize) -> Self {
        Self {
            max: max.max(1),
            next_seq: 0,
            seq_by_call: BTreeMap::new(),
            by_age: BTreeMap::new(),
        }
    }

    pub fn insert(&mut self, call_id: &str, local_tag: &str, now_ms: u64) {
        let call = (call_id.to_string(), local_tag.to_string());
        if self.seq_by_call.contains_key(&call) {
            return;
        }
        while let Some((&seq, (started_ms, _))) = self.by_age.first_key_value() {
            let expired = now_ms.saturating_sub(*started_ms) >= MAX_CALL_AGE_MS;
            if !expired && self.by_age.len() < self.max {
                break;
            }
            if let Some((_, oldest)) = self.by_age.remove(&seq) {
                self.seq_by_call.remove(&oldest);
            }
        }
        self.seq_by_call.insert(call.clone(), self.next_seq);
        self.by_age.insert(self.next_seq, (now_ms, call));
        self.next_seq += 1;
    }

    pub fn remove(&mut self, call_id: &str, local_tag: &str) {
        let call = (call_id.to_string(), local_tag.to_string());
        if let Some(seq) = self.seq_by_call.remove(&call) {
            self.by_age.remove(&seq);
        }
    }

    pub fn contains(&self, call_id: &str, local_tag: &str) -> bool {
        self.seq_by_call
            .contains_key(&(call_id.to_string(), local_tag.to_string()))
    }

    pub fn len(&self) -> usize {
        self.seq_by_call.len()
    }

    pub fn is_empty(&self) -> bool {
        self.seq_by_call.is_empty()
    }
}
