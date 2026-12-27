// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Copies the VMGS file in a migration whose nodes do not share it.
//!
//! The content is the state of a state unit. The migration saves the units after all of them have
//! stopped, so the content is complete, and it restores them before the source closes its file.

use anyhow::Context as _;
use futures::future::BoxFuture;
use inspect::InspectMut;
use state_unit::StateUnit;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use vmcore::migration::MigrationContract;
use vmcore::save_restore::RestoreError;
use vmcore::save_restore::SaveError;
use vmcore::save_restore::SavedStateBlob;
use vmgs_broker::VmgsContentReader;
use vmgs_broker::content::MAX_CONTENT_SIZE;
use vmgs_broker::content::VmgsContent;

/// Creates the VMGS file of this node, and writes the content to it.
pub type CreateVmgsFile =
    Box<dyn Fn(VmgsContent) -> BoxFuture<'static, anyhow::Result<()>> + Send + Sync>;

/// The state unit with the content of the VMGS file.
#[derive(InspectMut)]
#[inspect(skip)]
pub struct VmgsContentUnit {
    pub reader: VmgsContentReader,
    pub create: CreateVmgsFile,
    /// Only on a destination: the file can be opened from now on.
    pub written: Option<mesh::OneshotSender<()>>,
    /// Whether a migration controls the units. A snapshot does not contain the file, because the
    /// VM finds it again.
    pub migrates: Arc<AtomicBool>,
}

impl VmgsContentUnit {
    pub fn migration_contract() -> MigrationContract {
        MigrationContract {
            // The state also describes where the data belongs.
            max_state_size: MAX_CONTENT_SIZE + 1024 * 1024,
            ..MigrationContract::saved_without_memory()
        }
    }
}

impl StateUnit for VmgsContentUnit {
    async fn start(&mut self) {}

    async fn stop(&mut self) {}

    async fn reset(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    async fn save(&mut self) -> Result<Option<SavedStateBlob>, SaveError> {
        if !self.migrates.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let content = self.reader.read().await;
        let content = content.map_err(|error| SaveError::Other(error.into()))?;
        Ok(Some(SavedStateBlob::new(content)))
    }

    async fn restore(&mut self, state: SavedStateBlob) -> Result<(), RestoreError> {
        let created = (self.create)(state.parse()?).await;
        let created = created.context("cannot create the VMGS file of this node");
        created.map_err(RestoreError::Other)?;
        if let Some(written) = self.written.take() {
            written.send(());
        }
        Ok(())
    }
}
