// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use super::*;

/// Lets the SIP calls of a node finish before its shutdown begins. Everything else
/// goes on as usual in the meantime, since the calls need it.
#[derive(Default)]
pub(super) struct SipStop {
    pub(super) max_wait_ms: u64,
    calls_over: Option<futures_util::future::BoxFuture<'static, ()>>,
}

impl SipStop {
    /// Whether to go on serving after a stop signal. A second signal skips the wait,
    /// and so does a restart in place, which is meant to be quick.
    pub(super) fn waits_first(&mut self, mode: ShutdownMode) -> bool {
        if self.max_wait_ms == 0 || self.calls_over.is_some() || mode != ShutdownMode::Handoff {
            return false;
        }
        tracing::info!(
            event = "sip_drain_started",
            max_wait_ms = self.max_wait_ms,
            "refusing new SIP calls and waiting for the present ones"
        );
        self.calls_over = Some(Box::pin(celld::sip::drain(self.max_wait_ms)));
        true
    }

    /// Never resolves without a stop signal.
    pub(super) async fn calls_over(&mut self) {
        match &mut self.calls_over {
            Some(calls_over) => calls_over.await,
            None => std::future::pending().await,
        }
    }
}
