// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The side of the disk that belongs to a migration.

use crate::OpenedDisk;
use crate::Shared;
use anyhow::Context;
use async_trait::async_trait;
use disk_backend::Disk;
use disk_backend::UnmapBehavior;
use futures::future::join_all;
use std::future::poll_fn;
use std::ops::Range;
use std::sync::Arc;
use thiserror::Error;
use vmcore::migration::ExpectedContent;
use vmcore::migration::ExternalResource;
use vmcore::migration::MigrationPhase;
use vmcore::migration::PhaseCompletionReport;
use vmcore::migration::ResourceFingerprint;
use vmcore::migration::ResourceProperties;

/// The backend is another one than before.
#[derive(Debug, Error)]
enum DifferentDisk {
    #[error("the sector size is {actual} bytes instead of {expected}")]
    SectorSize { expected: u32, actual: u32 },
    #[error("the disk is read-only")]
    ReadOnly,
    #[error("the disk does not support unmap")]
    Unmap,
    #[error("the disk does not support writes that bypass its cache")]
    ForceUnitAccess,
    #[error("the size of the storage is {actual} bytes instead of {expected}")]
    StorageSize { expected: u64, actual: u64 },
    #[error("the size of the storage cannot be determined")]
    UnknownStorageSize,
    #[error("the other node sent an invalid fingerprint")]
    Fingerprint,
}

/// A backend can execute a request that nobody waits for, so the disk cannot be closed.
#[derive(Debug, Error)]
#[error("a device has cancelled a request, and the disk can still execute it")]
struct LostRequest;

/// Lets a migration close and open the backend of a disk.
pub struct DiskResource {
    shared: Arc<Shared>,
    /// The size of the storage, when this was last known.
    storage_size: Option<u64>,
}

impl DiskResource {
    pub fn new(shared: Arc<Shared>) -> Self {
        Self {
            shared,
            storage_size: None,
        }
    }

    /// Checks that a disk provides everything that the guest can use.
    fn check(&self, disk: &Disk) -> Result<(), DifferentDisk> {
        let expected = &self.shared.properties;
        if disk.sector_size() != expected.sector_size {
            return Err(DifferentDisk::SectorSize {
                expected: expected.sector_size,
                actual: disk.sector_size(),
            });
        }
        if disk.is_read_only() && !expected.read_only {
            return Err(DifferentDisk::ReadOnly);
        }
        if expected.supports_unmap && disk.unmap_behavior() == UnmapBehavior::Ignored {
            return Err(DifferentDisk::Unmap);
        }
        if expected.force_unit_access && !disk.is_fua_respected() {
            return Err(DifferentDisk::ForceUnitAccess);
        }
        Ok(())
    }
}

async fn storage_size(disk: &Disk) -> anyhow::Result<u64> {
    let size = disk.read_storage_size().await;
    let size = size.context("cannot read the size of the storage")?;
    Ok(size.ok_or(DifferentDisk::UnknownStorageSize)?)
}

#[async_trait]
impl ExternalResource for DiskResource {
    fn resource_name(&self) -> &str {
        &self.shared.name
    }

    async fn read_properties(&mut self) -> anyhow::Result<ResourceProperties> {
        let disk = {
            let mut state = self.shared.state.lock();
            state.in_migration = true;
            state.disk.as_ref().map(|opened| opened.disk.clone())
        };
        self.storage_size = match &disk {
            Some(disk) => Some(storage_size(disk).await?),
            None => None,
        };
        let disk_backend_resources::DiskProperties {
            sector_count,
            sector_size,
            physical_sector_size,
            disk_id,
            read_only,
            force_unit_access,
            supports_unmap,
            optimal_unmap_sectors,
        } = self.shared.properties();
        let fixed = [
            ("sector count", sector_count.to_string()),
            ("sector size", sector_size.to_string()),
            ("physical sector size", physical_sector_size.to_string()),
            ("disk ID", disk_id.map_or("none".into(), hex)),
            ("read-only", read_only.to_string()),
            ("force unit access", force_unit_access.to_string()),
            ("unmap", supports_unmap.to_string()),
            ("optimal unmap sectors", optimal_unmap_sectors.to_string()),
        ];
        Ok(ResourceProperties {
            fixed: fixed.map(|(name, value)| (name.into(), value)).into(),
            storage_size: self.storage_size,
        })
    }

    async fn set_io_tracking(&mut self, enabled: bool) -> anyhow::Result<()> {
        self.shared.state.lock().tracks_requests = enabled;
        if !enabled {
            return Ok(());
        }
        loop {
            let changed = self.shared.changed.listen();
            {
                let state = self.shared.state.lock();
                anyhow::ensure!(!state.lost_request, LostRequest);
                if state.untracked == 0 {
                    return Ok(());
                }
            }
            changed.await;
        }
    }

    fn caches_writes(&self) -> bool {
        !self.shared.properties.read_only
    }

    async fn flush_cached_writes(&mut self) -> anyhow::Result<()> {
        if self.shared.properties.read_only || self.shared.state.lock().disk.is_none() {
            return Ok(());
        }
        let flushed = self.shared.flush().await;
        flushed.context("cannot write cached data to the disk")
    }

    async fn complete_pending_io(&mut self) -> Vec<Range<u64>> {
        let requests = {
            let state = self.shared.state.lock();
            assert_eq!(state.untracked, 0, "the disk does not know all requests");
            let requests = state.requests.iter().map(|(_, io)| io.clone());
            // The memory of the others has its final content.
            requests.filter(|io| !io.is_complete()).collect::<Vec<_>>()
        };
        tracing::debug!(
            disk = self.shared.name,
            requests = requests.len(),
            "requests are in progress"
        );
        join_all(requests.iter().map(|io| poll_fn(|cx| io.poll_end(cx)))).await;
        requests.iter().flat_map(|io| io.changed_memory()).collect()
    }

    async fn release_ownership(&mut self) -> ResourceFingerprint {
        // Usually, there is none.
        self.complete_pending_io().await;
        let opened = self.shared.state.lock().disk.take();
        if let Some(OpenedDisk { disk, watcher }) = opened {
            watcher.cancel().await;
            // The end of the last handle can block, for example on a network file system.
            blocking::unblock(move || drop(disk)).await;
        }
        let size = self.storage_size.unwrap_or_default();
        ResourceFingerprint::new(size.to_le_bytes().into()).expect("8 bytes")
    }

    async fn acquire_ownership(&mut self, expected: &ExpectedContent) -> anyhow::Result<()> {
        // The size cannot change either way, but the other node can have written.
        let (ExpectedContent::Exactly(fingerprint) | ExpectedContent::AtLeast(fingerprint)) =
            expected;
        let expected =
            <[u8; 8]>::try_from(fingerprint.as_bytes()).map_err(|_| DifferentDisk::Fingerprint)?;
        let expected = u64::from_le_bytes(expected);
        let disk = self.shared.opener.open().await?;
        let sector_count = disk.sector_count();
        self.check(&disk)?;
        let actual = storage_size(&disk).await?;
        if actual != expected {
            return Err(DifferentDisk::StorageSize { expected, actual }.into());
        }
        self.storage_size = Some(actual);
        self.shared.set_disk(disk, sector_count);
        Ok(())
    }

    async fn enter_migration_phase(
        &mut self,
        phase: MigrationPhase,
        report: PhaseCompletionReport,
    ) {
        if phase == MigrationPhase::MigrationEnded {
            self.shared.state.lock().in_migration = false;
            self.shared.changed.notify(usize::MAX);
        }
        report.report_success();
    }
}

fn hex(bytes: [u8; 16]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
