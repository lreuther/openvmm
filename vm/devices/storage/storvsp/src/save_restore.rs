// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Save/restore support for StorVSP.

use self::state::Drive;
use self::state::DriveSavedState;
use crate::Range;
use crate::ScsiPath;
use crate::ScsiRequestAndRange;
use crate::ScsiRequestState;
use crate::StorageDevice;
use crate::UnsupportedVersion;
use crate::Version;
use crate::WorkerInner;
use crate::scsi::ScsiStatus;
use crate::scsi::SenseData;
use crate::scsi::srb::SrbStatus;
use scsi_core::ScsiResult;
use scsi_core::save_restore::ScsiSavedState;
use std::sync::Arc;
use thiserror::Error;
use vmbus_channel::bus::OpenRequest;
use vmbus_channel::channel::ChannelRestoreError;
use vmbus_channel::channel::RestoreControl;
use vmbus_ring::gparange::MultiPagedRangeBuf;
use vmcore::save_restore::RestoreError;
use vmcore::save_restore::SaveError;
use zerocopy::FromBytes;
use zerocopy::FromZeros;
use zerocopy::IntoBytes;

mod state {
    use mesh::payload::Protobuf;
    use scsi_core::save_restore::ScsiDiskSavedState;
    use scsi_core::save_restore::ScsiDvdSavedState;
    use vmcore::save_restore::SavedStateRoot;

    #[derive(Debug, Protobuf)]
    #[mesh(package = "storage.storvsp")]
    pub struct Drive {
        #[mesh(1)]
        pub path: ScsiPath,
        #[mesh(2)]
        pub state: DriveSavedState,
    }

    #[derive(Debug, Protobuf)]
    #[mesh(package = "storage.storvsp")]
    pub enum DriveSavedState {
        #[mesh(1)]
        Disk(ScsiDiskSavedState),
        #[mesh(2)]
        Dvd(ScsiDvdSavedState),
    }

    #[derive(Debug, Protobuf, SavedStateRoot)]
    #[mesh(package = "storage.storvsp")]
    pub struct SavedState {
        /// Saved protocol state.
        #[mesh(1)]
        pub protocol_state: ProtocolState,
        /// Saved channel state.
        #[mesh(2)]
        pub channels: Vec<ChannelSavedState>,
        /// Saved states of all disks/dvds on drives.
        #[mesh(3)]
        pub drives: Vec<Drive>,
    }

    #[derive(Debug, Copy, Clone, Protobuf)]
    #[mesh(package = "storage.storvsp")]
    pub struct ScsiPath {
        #[mesh(1)]
        pub path: u8,
        #[mesh(2)]
        pub target: u8,
        #[mesh(3)]
        pub lun: u8,
    }

    #[derive(Debug, Protobuf)]
    #[mesh(package = "storage.storvsp")]
    pub enum ProtocolState {
        #[mesh(1)]
        Init(InitState),
        #[mesh(2)]
        Ready {
            #[mesh(1)]
            version: u16,
        },
    }

    #[derive(Debug, Protobuf)]
    #[mesh(package = "storage.storvsp")]
    pub enum InitState {
        #[mesh(1)]
        Begin,
        #[mesh(2)]
        QueryVersion,
        #[mesh(3)]
        QueryProperties {
            #[mesh(1)]
            version: u16,
        },
        #[mesh(4)]
        EndInitialization {
            #[mesh(1)]
            version: u16,
            #[mesh(2)]
            can_create_subchannels: bool,
        },
    }

    #[derive(Clone, Debug, Protobuf)]
    #[mesh(package = "storage.storvsp")]
    pub struct ChannelSavedState {
        #[mesh(1)]
        pub channel: Option<WorkerSavedState>,
    }

    #[derive(Clone, Debug, Protobuf)]
    #[mesh(package = "storage.storvsp")]
    pub struct WorkerSavedState {
        #[mesh(1)]
        pub scsi_requests: Vec<ScsiRequestSavedState>,
    }

    #[derive(Clone, Debug, Protobuf)]
    #[mesh(package = "storage.storvsp")]
    pub struct RangeSavedState {
        #[mesh(1)]
        pub buf: Vec<u64>,
        #[mesh(2)]
        pub count: usize,
    }

    #[derive(Clone, Debug, Protobuf)]
    #[mesh(package = "storage.storvsp")]
    pub struct ScsiRequestSavedState {
        #[mesh(1)]
        pub transaction_id: u64,
        #[mesh(2)]
        pub external_data: RangeSavedState,
        #[mesh(3)]
        pub request: Vec<u8>,
        /// Only if the request is complete. Then it must not be executed again.
        #[mesh(4)]
        pub result: Option<ScsiResultSavedState>,
    }

    #[derive(Clone, Debug, Protobuf)]
    #[mesh(package = "storage.storvsp")]
    pub struct ScsiResultSavedState {
        #[mesh(1)]
        pub scsi_status: u8,
        #[mesh(2)]
        pub srb_status: u8,
        #[mesh(3)]
        pub transferred: u32,
        #[mesh(4)]
        pub sense_data: Option<Vec<u8>>,
    }
}

#[derive(Debug, Error)]
enum StorvspRestoreError {
    #[error("failed to restore a vmbus channel")]
    Channel(#[from] ChannelRestoreError),
    #[error("failed to parse gpa range")]
    GpaRange(#[source] vmbus_ring::gparange::Error),
    #[error("range/request conflict")]
    RangeConflict,
    #[error("failed to create worker")]
    Worker(#[source] anyhow::Error),
    #[error("scsi request is too large")]
    RequestTooLarge,
    #[error("invalid protocol version")]
    Version(#[from] UnsupportedVersion),
    #[error("wrong number of channel states: {0}")]
    InvalidChannelCount(usize),
    #[error("invalid sense data")]
    InvalidSenseData,
    #[error("invalid SRB status {0:#x}")]
    InvalidSrbStatus(u8),
    #[error("unexpected scsi request in non-ready channel")]
    UnexpectedScsiRequest,
}

impl From<StorvspRestoreError> for RestoreError {
    fn from(value: StorvspRestoreError) -> Self {
        Self::InvalidSavedState(value.into())
    }
}

impl state::RangeSavedState {
    fn save(v: &MultiPagedRangeBuf) -> Self {
        Self {
            buf: v.range_buffer().to_vec(),
            count: v.range_count(),
        }
    }

    fn restore(&self) -> Result<MultiPagedRangeBuf, StorvspRestoreError> {
        MultiPagedRangeBuf::from_range_buffer(self.count, self.buf.clone())
            .map_err(StorvspRestoreError::GpaRange)
    }
}

impl From<ScsiPath> for state::ScsiPath {
    fn from(value: ScsiPath) -> Self {
        let ScsiPath { path, target, lun } = value;
        Self { path, target, lun }
    }
}

impl From<state::ScsiPath> for ScsiPath {
    fn from(value: state::ScsiPath) -> Self {
        let state::ScsiPath { path, target, lun } = value;
        Self { path, target, lun }
    }
}

impl state::ScsiRequestSavedState {
    fn save(v: &ScsiRequestState) -> Self {
        let &ScsiRequestState {
            transaction_id,
            ref request,
            ref result,
        } = v;
        Self {
            transaction_id,
            external_data: state::RangeSavedState::save(&request.external_data_buf),
            request: request.request.as_bytes()[..request.request_size].to_vec(),
            result: result.as_ref().map(state::ScsiResultSavedState::save),
        }
    }

    fn restore(&self) -> Result<ScsiRequestState, StorvspRestoreError> {
        let Self {
            transaction_id,
            external_data,
            request,
            result,
        } = self;

        let mut protocol_request = storvsp_protocol::ScsiRequest::new_zeroed();
        protocol_request
            .as_mut_bytes()
            .get_mut(..request.len())
            .ok_or(StorvspRestoreError::RequestTooLarge)?
            .copy_from_slice(request);

        let external_data_buf = external_data.restore()?;
        let external_data = Range::new(&external_data_buf, &protocol_request)
            .ok_or(StorvspRestoreError::RangeConflict)?;

        Ok(ScsiRequestState {
            transaction_id: *transaction_id,
            request: Arc::new(ScsiRequestAndRange {
                external_data,
                external_data_buf,
                request: protocol_request,
                request_size: request.len(),
            }),
            result: result.as_ref().map(|r| r.restore()).transpose()?,
        })
    }
}

impl state::ScsiResultSavedState {
    fn save(result: &ScsiResult) -> Self {
        Self {
            scsi_status: result.scsi_status.0,
            srb_status: result.srb_status.0,
            transferred: result.tx as u32,
            sense_data: result.sense_data.map(|data| data.as_bytes().to_vec()),
        }
    }

    fn restore(&self) -> Result<ScsiResult, StorvspRestoreError> {
        // The response for the guest has only this many bits for the status.
        if self.srb_status >= 1 << 6 {
            return Err(StorvspRestoreError::InvalidSrbStatus(self.srb_status));
        }
        let sense_data = self.sense_data.as_deref().map(SenseData::read_from_bytes);
        Ok(ScsiResult {
            scsi_status: ScsiStatus(self.scsi_status),
            srb_status: SrbStatus(self.srb_status),
            tx: self.transferred as usize,
            sense_data: sense_data
                .transpose()
                .map_err(|_| StorvspRestoreError::InvalidSenseData)?,
        })
    }
}

impl WorkerInner {
    fn save_requests(&self) -> state::WorkerSavedState {
        let requests = self.scsi_requests_states.iter();
        state::WorkerSavedState {
            scsi_requests: requests
                .map(|(_, request)| state::ScsiRequestSavedState::save(request))
                .collect(),
        }
    }

    /// Executes the saved requests again, except for the ones with a result.
    fn restore_requests(
        &mut self,
        state: &state::WorkerSavedState,
    ) -> Result<(), StorvspRestoreError> {
        for request in &state.scsi_requests {
            let ScsiRequestState {
                transaction_id,
                request,
                result,
            } = request.restore()?;
            match result {
                Some(result) => {
                    let request_id = self.insert_scsi_request(transaction_id, request);
                    self.keep_result(request_id, result);
                }
                None => self.push_scsi_request(transaction_id, request),
            }
        }
        Ok(())
    }
}

impl StorageDevice {
    pub(super) fn save(&mut self) -> Result<state::SavedState, SaveError> {
        let drives = self.save_drives()?;
        let protocol_state = self.save_protocol_state();

        // Determine the number of subchannels that have been offered.
        let subchannel_count = match *self.protocol.state.read() {
            crate::ProtocolState::Ready {
                subchannel_count, ..
            } => subchannel_count,
            crate::ProtocolState::Init(state) => match state {
                crate::InitState::Begin
                | crate::InitState::QueryVersion
                | crate::InitState::QueryProperties { .. } => 0,
                crate::InitState::EndInitialization {
                    subchannel_count, ..
                } => subchannel_count.unwrap_or(0),
            },
        };
        let channels = self.save_workers(subchannel_count);

        Ok(state::SavedState {
            protocol_state,
            drives,
            channels,
        })
    }

    pub(super) async fn restore(
        &mut self,
        control: RestoreControl<'_>,
        state: state::SavedState,
    ) -> Result<(), RestoreError> {
        let state::SavedState {
            protocol_state,
            drives,
            channels,
        } = state;

        if channels.is_empty() || channels.len() - 1 > self.max_sub_channel_count.into() {
            return Err(StorvspRestoreError::InvalidChannelCount(channels.len()).into());
        }

        let subchannel_count = channels.len() as u16 - 1;

        self.restore_protocol_state(protocol_state, subchannel_count)
            .await?;
        self.restore_drives(&drives)?;
        self.restore_workers(control, channels).await?;
        Ok(())
    }

    /// Save all sub-channels' states. Panics if any task is running. Need be call after Stop().
    fn save_workers(&self, subchannel_count: u16) -> Vec<state::ChannelSavedState> {
        let mut states = Vec::new();
        for task in &self.workers[..subchannel_count as usize + 1] {
            if let Some(worker) = task.worker.state() {
                states.push(state::ChannelSavedState {
                    channel: Some(worker.inner.save_requests()),
                });
            } else {
                states.push(state::ChannelSavedState { channel: None });
            }
        }
        states
    }

    /// Restore all sub-channels' open states.
    async fn restore_channels(
        &mut self,
        mut control: RestoreControl<'_>,
        states: &Vec<state::ChannelSavedState>,
    ) -> Result<Vec<Option<OpenRequest>>, StorvspRestoreError> {
        let mut is_open = Vec::new();
        for channel_state in states {
            is_open.push(channel_state.channel.is_some());
        }

        Ok(control.restore(&is_open).await?)
    }

    /// Restore all sub-channels' states and underlying workers' states.
    async fn restore_workers(
        &mut self,
        control: RestoreControl<'_>,
        states: Vec<state::ChannelSavedState>,
    ) -> Result<(), StorvspRestoreError> {
        // Compute the maximum packet size for the worker. Just leave the
        // default if the version has not been negotiated yet.
        let mut ready = false;
        let version = match *self.protocol.state.read() {
            crate::ProtocolState::Init(state) => match state {
                crate::InitState::Begin => None,
                crate::InitState::QueryVersion => None,
                crate::InitState::QueryProperties { version, .. }
                | crate::InitState::EndInitialization { version, .. } => Some(version),
            },
            crate::ProtocolState::Ready { version, .. } => {
                ready = true;
                Some(version)
            }
        };

        let request_size = version.map(|v| v.max_request_size());

        let open_requests = self.restore_channels(control, &states).await?;

        for (channel_index, state::ChannelSavedState { channel }) in states.iter().enumerate() {
            let Some(channel) = channel else { continue };

            let open_request = open_requests[channel_index]
                .as_ref()
                .expect("open state mismatch");

            let worker = self
                .new_worker(open_request, channel_index as u16)
                .map_err(StorvspRestoreError::Worker)?;

            if let Some(request_size) = request_size {
                worker.inner.request_size = request_size;
            }
            if !ready && !channel.scsi_requests.is_empty() {
                return Err(StorvspRestoreError::UnexpectedScsiRequest);
            }
            worker.inner.restore_requests(channel)?;
        }
        Ok(())
    }

    /// Save drives's states.
    fn save_drives(&self) -> Result<Vec<Drive>, SaveError> {
        let mut states = Vec::new();
        let disks = self.controller.disks.read();

        for (&path, controller_disk) in disks.iter() {
            let state = controller_disk.disk.save()?;

            match state {
                Some(ScsiSavedState::ScsiDisk(scsi_saved_state)) => states.push(Drive {
                    path: path.into(),
                    state: DriveSavedState::Disk(scsi_saved_state),
                }),
                Some(ScsiSavedState::ScsiDvd(scsi_saved_state)) => states.push(Drive {
                    path: path.into(),
                    state: DriveSavedState::Dvd(scsi_saved_state),
                }),
                None => return Err(SaveError::NotSupported),
            }
        }

        Ok(states)
    }

    /// Restore drive's states.
    fn restore_drives(&mut self, drives: &Vec<Drive>) -> Result<(), RestoreError> {
        let disks = self.controller.disks.read();

        for (scsi_path, controller_disk) in disks.iter() {
            for drive in drives {
                let Drive { path, state } = drive;
                if *scsi_path == (*path).into() {
                    match state {
                        DriveSavedState::Disk(state) => controller_disk
                            .disk
                            .restore(&ScsiSavedState::ScsiDisk(*state))?,
                        DriveSavedState::Dvd(state) => controller_disk
                            .disk
                            .restore(&ScsiSavedState::ScsiDvd(*state))?,
                    }
                    break;
                }
            }
        }

        Ok(())
    }

    /// Save protocol state and packet size.
    fn save_protocol_state(&self) -> state::ProtocolState {
        match *self.protocol.state.read() {
            crate::ProtocolState::Init(init_state) => {
                state::ProtocolState::Init(match init_state {
                    crate::InitState::Begin => state::InitState::Begin,
                    crate::InitState::QueryVersion => state::InitState::QueryVersion,
                    crate::InitState::QueryProperties { version } => {
                        state::InitState::QueryProperties {
                            version: version as u16,
                        }
                    }
                    crate::InitState::EndInitialization {
                        version,
                        subchannel_count,
                    } => state::InitState::EndInitialization {
                        version: version as u16,
                        can_create_subchannels: subchannel_count.is_none(),
                    },
                })
            }
            crate::ProtocolState::Ready {
                version,
                subchannel_count: _,
            } => state::ProtocolState::Ready {
                version: version as u16,
            },
        }
    }

    /// Restore protocol state.
    async fn restore_protocol_state(
        &mut self,
        state: state::ProtocolState,
        subchannel_count: u16,
    ) -> Result<(), StorvspRestoreError> {
        let mut subchannels_allowed = false;
        let state = match state {
            state::ProtocolState::Init(init_state) => {
                crate::ProtocolState::Init(match init_state {
                    state::InitState::Begin => crate::InitState::Begin,
                    state::InitState::QueryVersion => crate::InitState::QueryVersion,
                    state::InitState::QueryProperties { version } => {
                        crate::InitState::QueryProperties {
                            version: Version::parse(version)?,
                        }
                    }
                    state::InitState::EndInitialization {
                        version,
                        can_create_subchannels,
                    } => {
                        let subchannel_count = if can_create_subchannels {
                            None
                        } else {
                            subchannels_allowed = true;
                            Some(subchannel_count)
                        };
                        crate::InitState::EndInitialization {
                            version: Version::parse(version)?,
                            subchannel_count,
                        }
                    }
                })
            }
            state::ProtocolState::Ready { version } => {
                let version = Version::parse(version)?;
                subchannels_allowed = true;
                crate::ProtocolState::Ready {
                    version,
                    subchannel_count,
                }
            }
        };
        if subchannel_count != 0 && !subchannels_allowed {
            return Err(StorvspRestoreError::InvalidChannelCount(
                subchannel_count as usize + 1,
            ));
        }
        *self.protocol.state.write() = state;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Protocol;
    use crate::ProtocolState;
    use crate::ScsiController;
    use crate::ScsiControllerDisk;
    use crate::Worker;
    use crate::WorkerState;
    use crate::scsi::ScsiOp;
    use crate::scsi::SenseKey;
    use crate::test_helpers::TestGuest;
    use event_listener::Event;
    use futures::FutureExt;
    use guestmem::GuestMemory;
    use guestmem::MemoryRead;
    use inspect::Inspect;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use pal_async::timer::PolledTimer;
    use parking_lot::Mutex;
    use scsi_buffers::RequestBuffers;
    use scsi_core::ASYNC_SCSI_DISK_STACK_SIZE;
    use scsi_core::AsyncScsiDisk;
    use scsi_core::Request;
    use scsi_core::ScsiSaveRestore;
    use stackfuture::StackFuture;
    use std::time::Duration;
    use task_control::TaskControl;
    use test_with_tracing::test;
    use vmbus_async::queue::IncomingPacket;
    use vmbus_async::queue::Queue;
    use vmbus_channel::connected_async_channels;
    use vmbus_ring::FlatRingMem;
    use vmcore::migration::MigrationPhase;
    use vmcore::migration::PhaseCompletionReport;
    use vmcore::migration::RequestLimit;

    /// Executes a command when the test allows it.
    #[derive(Default, Inspect)]
    #[inspect(skip)]
    struct TestDisk {
        executed: Mutex<Vec<ScsiOp>>,
        allowed: Mutex<Vec<ScsiOp>>,
        changed: Event,
    }

    impl TestDisk {
        fn allow(&self, op: ScsiOp) {
            self.allowed.lock().push(op);
            self.changed.notify(usize::MAX);
        }

        async fn wait_for(&self, condition: impl Fn() -> bool) {
            loop {
                let changed = self.changed.listen();
                if condition() {
                    break;
                }
                changed.await;
            }
        }

        /// The commands start in any order.
        async fn wait_for_executed(&self, count: usize) {
            self.wait_for(|| self.executed.lock().len() == count).await
        }
    }

    impl AsyncScsiDisk for TestDisk {
        fn execute_scsi<'a>(
            &'a self,
            _external_data: &'a RequestBuffers<'a>,
            request: &'a Request,
        ) -> StackFuture<'a, ScsiResult, { ASYNC_SCSI_DISK_STACK_SIZE }> {
            let op = request.scsiop();
            StackFuture::from(async move {
                self.executed.lock().push(op);
                self.changed.notify(usize::MAX);
                self.wait_for(|| self.allowed.lock().contains(&op)).await;
                failure(op)
            })
        }
    }

    impl ScsiSaveRestore for TestDisk {
        fn save(&self) -> Result<Option<ScsiSavedState>, SaveError> {
            Ok(None)
        }

        fn restore(&self, _state: &ScsiSavedState) -> Result<(), RestoreError> {
            Ok(())
        }
    }

    /// Each command has another result.
    fn failure(op: ScsiOp) -> ScsiResult {
        ScsiResult {
            scsi_status: ScsiStatus::CHECK_CONDITION,
            srb_status: SrbStatus::ERROR,
            tx: op.0.into(),
            sense_data: Some(SenseData::new(
                SenseKey::HARDWARE_ERROR,
                crate::scsi::AdditionalSenseCode::NO_SENSE,
                op.0,
            )),
        }
    }

    struct Node {
        disk: Arc<TestDisk>,
        limit: RequestLimit,
        worker: TaskControl<WorkerState, Worker<FlatRingMem>>,
        guest: TestGuest,
    }

    impl Node {
        fn new(driver: &DefaultDriver) -> Self {
            let (host, guest) = connected_async_channels(16 * 1024);
            let disk = Arc::new(TestDisk::default());
            // The worker reads new requests at once.
            let controller = ScsiController::new_with_poll_mode_queue_depth(Some(16));
            controller
                .attach(ScsiPath::default(), ScsiControllerDisk::new(disk.clone()))
                .unwrap();
            let state = ProtocolState::Ready {
                version: Version::Blue,
                subchannel_count: 0,
            };
            let protocol = Arc::new(Protocol {
                state: state.into(),
                ready: Default::default(),
            });
            let memory = GuestMemory::allocate(8192);
            let control = Default::default();
            let limit = RequestLimit::new(1);
            let worker = Worker::new(
                controller.state.clone(),
                host,
                0,
                memory,
                control,
                16,
                protocol,
                None,
                limit.queue(0),
            );
            let mut task = TaskControl::new(WorkerState);
            task.insert(driver, "worker", worker.unwrap());
            Self {
                disk,
                limit,
                worker: task,
                guest: TestGuest {
                    queue: Queue::new(guest).unwrap(),
                    transaction_id: 1,
                },
            }
        }

        async fn send(&mut self, op: ScsiOp) {
            let packet = storvsp_protocol::Packet {
                operation: storvsp_protocol::Operation::EXECUTE_SRB,
                flags: 0,
                status: storvsp_protocol::NtStatus::SUCCESS,
            };
            let mut request = storvsp_protocol::ScsiRequest {
                length: storvsp_protocol::SCSI_REQUEST_LEN_V2 as u16,
                data_transfer_length: 512,
                ..FromZeros::new_zeroed()
            };
            request.payload[0] = op.0;
            let payload = [packet.as_bytes(), request.as_bytes()];
            let guest = &mut self.guest;
            guest.send_gpa_direct_packet_sync(&payload, 0, 512).await;
        }

        async fn expect(&mut self, transaction_id: u64, op: ScsiOp) {
            assert_eq!(self.receive(op).await, transaction_id);
        }

        /// Waits until the guest gets a result, and checks it. Returns the ID of the request.
        async fn receive(&mut self, op: ScsiOp) -> u64 {
            let (mut reader, _) = self.guest.queue.split();
            let packet = reader.read().await.unwrap();
            let IncomingPacket::Completion(packet) = &*packet else {
                panic!("not a completion");
            };
            let mut reader = packet.reader();
            let _: storvsp_protocol::Packet = reader.read_plain().unwrap();
            let result: storvsp_protocol::ScsiRequest = reader.read_plain().unwrap();
            let expected = failure(op);
            assert_eq!(result.scsi_status, expected.scsi_status);
            assert_eq!(result.srb_status.status(), expected.srb_status);
            assert_eq!(result.data_transfer_length, expected.tx as u32);
            let sense_data = expected.sense_data.unwrap();
            assert!(result.payload.starts_with(sense_data.as_bytes()));
            packet.transaction_id()
        }
    }

    #[test]
    fn invalid_results_are_rejected() {
        let valid = state::ScsiResultSavedState {
            scsi_status: 2,
            srb_status: 0x3f,
            transferred: 0,
            sense_data: Some(vec![0; size_of::<SenseData>()]),
        };
        valid.restore().unwrap();
        for srb_status in [0x40, 0x80, 0xff] {
            let result = state::ScsiResultSavedState {
                srb_status,
                ..valid.clone()
            };
            let error = result.restore().unwrap_err();
            assert!(matches!(error, StorvspRestoreError::InvalidSrbStatus(_)));
        }
        let result = state::ScsiResultSavedState {
            sense_data: Some(vec![0]),
            ..valid
        };
        let error = result.restore().unwrap_err();
        assert!(matches!(error, StorvspRestoreError::InvalidSenseData));
    }

    /// A command that changes more than data must be executed once, wherever the VM continues.
    #[async_test]
    async fn some_requests_are_not_executed_twice(driver: DefaultDriver) {
        const RESERVE: ScsiOp = ScsiOp::PERSISTENT_RESERVE_OUT;
        const READ: ScsiOp = ScsiOp::READ;
        let mut source = Node::new(&driver);
        source.worker.start();
        source.send(READ).await;
        source.send(RESERVE).await;
        source.disk.wait_for_executed(2).await;
        source.worker.stop().await;

        let worker = source.worker.state_mut().unwrap();
        let mut complete = Box::pin(worker.complete_unrepeatable_requests());
        assert!((&mut complete).now_or_never().is_none());
        source.disk.allow(RESERVE);
        // The read is still in progress.
        complete.await;
        let state = worker.inner.save_requests();

        let mut destination = Node::new(&driver);
        let worker = destination.worker.state_mut().unwrap();
        worker.inner.restore_requests(&state).unwrap();
        destination.worker.start();
        destination.expect(2, RESERVE).await;
        destination.disk.allow(READ);
        destination.expect(1, READ).await;
        assert_eq!(*destination.disk.executed.lock(), [READ]);
        // The device works as before.
        destination.send(READ).await;
        destination.expect(1, READ).await;

        // As if the destination had failed.
        source.worker.start();
        source.expect(2, RESERVE).await;
        source.disk.allow(READ);
        source.expect(1, READ).await;
        assert_eq!(source.disk.executed.lock().len(), 2);
    }

    /// The device stops faster if fewer requests are in progress.
    #[async_test]
    async fn preparation_limits_the_requests(driver: DefaultDriver) {
        const READ: ScsiOp = ScsiOp::READ;
        let mut node = Node::new(&driver);
        node.worker.start();
        for _ in 0..10 {
            node.send(READ).await;
        }
        node.disk.wait_for_executed(10).await;
        let (report, completion) = PhaseCompletionReport::new();
        let phase = MigrationPhase::PrepareForBlackout;
        node.limit.enter_migration_phase(phase, report);
        let mut prepared = Box::pin(completion.wait());
        // The guest can still send requests.
        for _ in 0..10 {
            node.send(READ).await;
        }
        // The worker finds them soon.
        PolledTimer::new(&driver)
            .sleep(Duration::from_millis(10))
            .await;
        assert!((&mut prepared).now_or_never().is_none());
        assert_eq!(node.disk.executed.lock().len(), 10);

        // Now, all of them end at once.
        node.disk.allow(READ);
        prepared.await.unwrap();
        let mut completed = Vec::new();
        for _ in 0..20 {
            completed.push(node.receive(READ).await);
        }
        completed.sort_unstable();
        assert!(completed.into_iter().eq(1..=20));
        assert_eq!(node.disk.executed.lock().len(), 20);
    }
}
