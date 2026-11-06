// Copyright 2026 Deno Land Inc. Apache-2.0 license.

#[derive(Debug)]
pub struct NodeLogTransitionPause;

impl NodeLogManager {
    pub(crate) async fn pause_close_transition_for_world(&self) {}
    pub(crate) async fn pause_maintenance_publish_for_world(&self) {}
    pub(crate) async fn pause_maintenance_install_for_world(&self) {}
}
