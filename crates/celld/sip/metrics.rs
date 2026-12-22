// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! How calls end, how long they take to get going, and how many logins fail.

use crate::metrics::{Histogram, Text};
use std::collections::BTreeMap;

/// Seconds. The last ones are past the limits of most phones and carriers.
const SETUP_LIMITS_S: &[f64] = &[0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Direction {
    Inbound,
    Outbound,
}

impl Direction {
    fn as_str(self) -> &'static str {
        match self {
            Self::Inbound => "inbound",
            Self::Outbound => "outbound",
        }
    }
}

/// The word for the final status of an INVITE. There are few, because a peer picks
/// the status and each word is a time series.
pub(super) fn call_result(status: u16) -> &'static str {
    match status {
        200..=299 => "answered",
        300..=399 => "redirected",
        // The first half of a call that has to log in.
        401 | 407 => "challenged",
        404 | 410 | 484 | 604 => "not_found",
        408 | 480 => "no_answer",
        486 | 600 => "busy",
        487 => "cancelled",
        503 => "unavailable",
        603 | 607 | 608 => "declined",
        500..=599 => "server_error",
        _ => "refused",
    }
}

/// What the actor counts.
#[derive(Clone, Debug)]
pub(super) struct SipMetrics {
    calls: BTreeMap<(Direction, &'static str), u64>,
    inbound_setup: Histogram,
    outbound_setup: Histogram,
    logins_passed: u64,
    logins_failed: u64,
}

impl Default for SipMetrics {
    fn default() -> Self {
        Self {
            calls: BTreeMap::new(),
            inbound_setup: Histogram::new(SETUP_LIMITS_S),
            outbound_setup: Histogram::new(SETUP_LIMITS_S),
            logins_passed: 0,
            logins_failed: 0,
        }
    }
}

impl SipMetrics {
    /// The first INVITE of a call got its final response, or failed.
    pub(super) fn call_ended(&mut self, direction: Direction, result: &'static str) {
        *self.calls.entry((direction, result)).or_default() += 1;
    }

    /// A call rings, or is answered without ringing.
    pub(super) fn call_set_up(&mut self, direction: Direction, after_ms: u64) {
        let setup = match direction {
            Direction::Inbound => &mut self.inbound_setup,
            Direction::Outbound => &mut self.outbound_setup,
        };
        setup.observe(after_ms as f64 / 1000.0);
    }

    pub(super) fn login(&mut self, passed: bool) {
        *(if passed { &mut self.logins_passed } else { &mut self.logins_failed }) += 1;
    }

    pub(super) fn write(&self, text: &mut Text) {
        let calls: Vec<_> = self
            .calls
            .iter()
            .map(|((direction, result), count)| {
                ([("direction", direction.as_str()), ("result", *result)], *count)
            })
            .collect();
        text.counter(
            "celld_sip_calls_total",
            "First INVITEs of calls by how they ended. An answered call counts when it is answered.",
            calls.iter().map(|(labels, count)| (&labels[..], count)),
        );
        text.histogram(
            "celld_sip_call_setup_seconds",
            "Time from the INVITE until the call rings or is answered.",
            [
                (&[("direction", "inbound")][..], &self.inbound_setup),
                (&[("direction", "outbound")][..], &self.outbound_setup),
            ],
        );
        text.counter(
            "celld_sip_logins_total",
            "Logins that applications checked for requests that this node received.",
            [
                (&[("result", "passed")][..], self.logins_passed),
                (&[("result", "failed")][..], self.logins_failed),
            ],
        );
    }
}
