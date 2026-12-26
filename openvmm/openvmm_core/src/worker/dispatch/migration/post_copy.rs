// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The guest memory of a destination whose VM runs before all of it has arrived.

use super::*;
use std::fs::File;

/// The device that lets accesses to missing memory wait, or why it cannot be used.
pub type FaultDevice = Option<Result<File, MigrationErrorItem>>;

/// Returns the memory of the VM if it can be used before all of it has arrived. Otherwise,
/// returns all reasons why this is not possible.
///
/// `reasons` contains the ones that the parts of the VM have.
pub fn closable_memory(
    vm: &LoadedVm,
    ram: Vec<MemoryRange>,
    device: FaultDevice,
    mut reasons: Vec<MigrationErrorItem>,
) -> Result<Box<dyn ClosableMemory>, Vec<MigrationErrorItem>> {
    let partition = &vm.inner.partition;
    if !partition.supports_missing_pages() && reasons.is_empty() {
        let text = "a virtual processor cannot wait for missing memory";
        reasons.push(MigrationErrorItem::new("hypervisor", text));
    }
    let memory = os::closable_memory(&vm.inner.memory_manager, partition.clone(), ram, device);
    match memory {
        Ok(memory) if reasons.is_empty() => Ok(memory),
        Ok(_) => Err(reasons),
        Err(errors) => {
            reasons.extend(errors);
            Err(reasons)
        }
    }
}

#[cfg(any(windows, target_os = "linux"))]
mod os {
    use super::*;
    use guestmem::GuestMemory;
    use guestmem::page_bitmap::PageBitmap;
    use membacking::FaultHandling;
    use membacking::GuestMemoryManager;
    use migration_orchestration::ClosedMemory;
    use migration_orchestration::InstalledPages;
    use migration_orchestration::MissingPages;
    use migration_orchestration::MissingPagesError;

    /// How many bytes per second can become accessible on Windows, if the VM uses all of
    /// its memory. Each change of the mapping interrupts all of its processors.
    /// On Linux, this is faster than a network.
    const INSTALLATION_RATE: u64 = if cfg!(windows) { 1_000_000_000 } else { 0 };

    struct Closable {
        memory: membacking::ClosableRam,
        ram: Vec<MemoryRange>,
        handling: FaultHandling,
        partition: Arc<dyn HvlitePartition>,
    }

    pub fn closable_memory(
        memory: &GuestMemoryManager,
        partition: Arc<dyn HvlitePartition>,
        ram: Vec<MemoryRange>,
        device: FaultDevice,
    ) -> Result<Box<dyn ClosableMemory>, Vec<MigrationErrorItem>> {
        let memory = memory.closable_ram();
        let memory = memory.map_err(|reason| MigrationErrorItem::new("RAM", reason));
        match (memory, fault_handling(device)) {
            (Ok(memory), Ok(handling)) => Ok(Box::new(Closable {
                memory,
                ram,
                handling,
                partition,
            })),
            (memory, handling) => Err(memory.err().into_iter().chain(handling.err()).collect()),
        }
    }

    #[cfg(windows)]
    fn fault_handling(_: FaultDevice) -> Result<FaultHandling, MigrationErrorItem> {
        Ok(FaultHandling::new())
    }

    /// The device is closed afterwards. The object that it creates is only for the memory
    /// of this process.
    #[cfg(target_os = "linux")]
    fn fault_handling(device: FaultDevice) -> Result<FaultHandling, MigrationErrorItem> {
        const NAME: &str = "userfaultfd";
        let device = device.unwrap_or_else(|| Err(MigrationErrorItem::new(NAME, "not open")))?;
        let created = userfaultfd::Device::from(device).create();
        match created {
            Ok(handling) => Ok(handling.into()),
            Err(error) => Err(MigrationErrorItem::from_error(NAME, &error)),
        }
    }

    impl ClosableMemory for Closable {
        fn installation_rate(&self) -> u64 {
            INSTALLATION_RATE
        }

        fn close(self: Box<Self>) -> BoxFuture<'static, Result<ClosedMemory, MigrationError>> {
            Box::pin(async move {
                let closed = self.memory.close(self.ram, self.handling).await;
                let (pages, requests) = closed.map_err(|error| {
                    rejected(
                        MigrationErrorReason::GuestMemoryAccess,
                        Role::Destination,
                        "the guest memory cannot be closed",
                    )
                    .with(MigrationErrorItem::from_error("RAM", &error))
                })?;
                let partition = self.partition;
                Ok(ClosedMemory {
                    pages: Arc::new(Closed { pages, partition }),
                    requests,
                })
            })
        }
    }

    struct Closed {
        pages: membacking::MissingPages,
        partition: Arc<dyn HvlitePartition>,
    }

    /// Finds out which node caused an error.
    fn failed(error: membacking::MissingPagesError) -> MissingPagesError {
        use membacking::MissingPagesError as Error;
        match error {
            Error::NotRam(_) | Error::AlreadyListed(_) | Error::NeverMissing(_) => {
                MissingPagesError::Invalid(error.into())
            }
            Error::WrongPhase | Error::Lost | Error::Write(_) | Error::View(..) => {
                MissingPagesError::Failed(error.into())
            }
        }
    }

    impl MissingPages for Closed {
        fn install_view(&self) -> &GuestMemory {
            self.pages.install_view()
        }

        fn set_missing(&self, block: Block, pages: &PageBitmap) -> Result<(), MissingPagesError> {
            self.pages.set_missing(block, pages).map_err(failed)
        }

        fn activate(&self) -> Result<(), MissingPagesError> {
            self.pages.activate().map_err(failed)
        }

        fn install(
            &self,
            range: MemoryRange,
            content: &[u8],
        ) -> Result<InstalledPages, MissingPagesError> {
            let membacking::Installed {
                installed,
                ignored: _,
                complete,
            } = self.pages.install(range, content).map_err(failed)?;
            Ok(InstalledPages {
                installed,
                complete,
            })
        }

        fn give_up(&self) {
            // The processors must not see the error of a page, because this ends the
            // process.
            let result = self.pages.give_up(|| self.partition.prevent_vp_entry());
            if let Err(error) = result {
                tracing::error!(
                    error = &error as &dyn std::error::Error,
                    "somebody can still wait for lost guest memory"
                );
            }
        }
    }
}

#[cfg(not(any(windows, target_os = "linux")))]
mod os {
    use super::*;

    pub fn closable_memory(
        _: &membacking::GuestMemoryManager,
        _: Arc<dyn HvlitePartition>,
        _: Vec<MemoryRange>,
        _: FaultDevice,
    ) -> Result<Box<dyn ClosableMemory>, Vec<MigrationErrorItem>> {
        let text = "accesses cannot wait on this platform";
        Err(vec![MigrationErrorItem::new("RAM", text)])
    }
}
