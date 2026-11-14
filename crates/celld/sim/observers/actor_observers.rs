// Copyright 2026 Deno Land Inc. Apache-2.0 license.

type ActorState = State;

fn apply_core_event(state: &mut ActorState, event: Event) -> Vec<Effect> {
    on_event(state, event)
}

#[async_trait::async_trait]
pub(crate) trait HandoffTransportForTest: Send + Sync {
    async fn send(&self, request: reqwest::Request) -> reqwest::Result<reqwest::Response>;
}

impl Actor {
    pub fn state_for_world(&self) -> &State {
        &self.state
    }

    pub fn retained_timer_slots_for_world(&self) -> usize {
        self.timer_slots.retained_slots()
    }

    pub fn fire_timer_slot_for_world(
        &mut self,
        slot: &TimerSlot,
        ordinal: u64,
    ) -> bool {
        self.timer_slots.fire(slot, ordinal).is_some()
    }

    pub fn wake_flusher_for_world(&self) -> Arc<crate::wake::WakeFlusher> {
        if let Some(CellHost::Scripted(ref host)) = self.host {
            if let Some(flusher) = host.wake_flusher() {
                return flusher;
            }
        }
        if let Some(gate) = crate::asyncrt::services().wake_entry().gate.get() {
            return gate.flusher.clone();
        }
        Arc::new(crate::wake::WakeFlusher::new())
    }
}
