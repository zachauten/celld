// Copyright 2026 Deno Land Inc. Apache-2.0 license.

#[derive(Debug, Default)]
pub struct CompactionFinishPauseForWorld {
    pub reached: std::sync::atomic::AtomicBool,
    pub release: tokio::sync::Notify,
}

#[derive(Debug)]
pub struct SyncCreditPauseForWorld;

#[derive(Debug)]
pub struct LtxActivationInstallPause;

#[derive(Debug)]
pub struct LtxReplicaClosePause;

#[derive(Clone, Debug)]
pub struct LtxDurabilityTicketReceiptForWorldV1;

#[derive(Clone, Debug)]
pub struct LtxUploadRoundReceiptForWorldV1;

#[derive(Clone, Debug)]
pub struct LtxFleetCreditReceiptForWorldV1;

#[derive(Clone, Debug)]
pub struct LtxFleetCaptureReceiptForWorld;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LtxUploadRoundStatusForWorldV1 {
    Completed,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LtxFleetCaptureStatusForWorld {
    Applied,
    Failed,
}

#[derive(Clone, Debug)]
pub struct LtxFleetCaptureForWorld;

impl LtxFleetCaptureForWorld {
    pub fn finish(&self, _status: LtxFleetCaptureStatusForWorld) {}
}

pub(crate) fn sync_concurrency_for_world() -> Option<usize> {
    None
}

pub(crate) fn pause_replica_close_for_world(_pause: Option<Arc<()>>) {}

impl Cell {
    pub(crate) fn record_durability_ticket_for_world(&self, _position: u64, _ticket: u64) {}

    pub(crate) fn begin_upload_round_for_world(
        &self,
        _seq: u64,
        _min_txid: u64,
        _max_txid: u64,
    ) -> u64 {
        0
    }

    pub(crate) fn finish_upload_round_for_world(
        &self,
        _ordinal: u64,
        _status: LtxUploadRoundStatusForWorldV1,
    ) {
    }

    pub(crate) async fn pause_after_sync_credit_for_world(&self) {}

    pub(crate) fn begin_fleet_capture_for_world(
        &self,
        _tickets: u64,
        _position: u64,
        _count: usize,
        _capture_epoch: u64,
    ) -> LtxFleetCaptureForWorld {
        LtxFleetCaptureForWorld
    }

    pub(crate) fn record_fleet_credit_for_world(
        &self,
        _tickets: u64,
        _position: u64,
        _proof_last_seq: Option<u64>,
    ) {
    }
}

impl LtxRepl {
    pub(crate) async fn pause_activation_install_for_world(&self) {}

    pub(crate) fn take_replica_close_pause_for_world(&self) -> Option<Arc<()>> {
        None
    }

    pub(crate) fn take_release_close_panic_for_world(&self) -> bool {
        false
    }
}
