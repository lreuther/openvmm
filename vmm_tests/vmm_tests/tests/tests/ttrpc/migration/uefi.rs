// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests with UEFI and a VMGS file, which both nodes share.
//!
//! The guest stores a counter in a UEFI variable all the time, so the VMGS file changes until
//! the VM stops. A node that uses old data would lose variables, or destroy newer ones.

use super::*;
use openvmm_helpers::disk::OpenDiskOptions;
use openvmm_helpers::disk::create_disk_type;

/// Selects the action `count` of the guest. The values are encoded with base64: the global
/// EFI vendor, `NON_VOLATILE | BOOTSERVICE_ACCESS | RUNTIME_ACCESS`, and the name of the action.
pub(super) const VARIABLES: &str = r#"{
    "type": "Microsoft.Compute/disks",
    "properties": {
        "uefiSettings": {
            "signatureMode": "Append",
            "signatures": {},
            "PetriBootAction": {
                "guid": "Yd/ki8qT0hGqDQDgmAMrjA==",
                "attributes": "Bw==",
                "value": "Y291bnQ="
            }
        }
    }
}"#;

fn require_uefi(resolver: &petri::ArtifactResolver<'_>) -> Option<Artifacts> {
    require_guest(resolver, || {
        GuestArtifacts::Uefi([
            resolver
                .require(artifacts::loadable::UEFI_FIRMWARE_X64)
                .erase(),
            resolver
                .require(artifacts::test_vhd::GUEST_TEST_UEFI_X64)
                .erase(),
        ])
    })
}

pub(super) fn vmgs(folder: &Path) -> anyhow::Result<Devices> {
    let path = folder.join("guest.vmgs");
    let size = vmgs_format::VMGS_DEFAULT_CAPACITY;
    create_disk_type(&path, size, OpenDiskOptions::default())?;
    Ok(Devices {
        vmgs: Some(path),
        ..Default::default()
    })
}

macro_rules! uefi_test {
    ($name:ident, $protocol:expr, $arguments:expr) => {
        lab_test!($name, $protocol, $arguments, "", vmgs, require_uefi);
    };
}

impl Lab {
    /// Checks that the guest never lost a variable.
    fn check_variables(&self) -> anyhow::Result<()> {
        for node in [&self.source, &self.destination] {
            let text = node.console.text();
            let error = text.lines().find(|line| line.contains("variable error"));
            anyhow::ensure!(error.is_none(), "{}: {error:?}", node.name);
        }
        Ok(())
    }

    /// Resets the guest, and returns the counter that it finds in its variable.
    async fn reset(&self, node: &Node) -> anyhow::Result<u64> {
        let start = node.console.text().len();
        node.console.command("r")?;
        self.poll("the guest boots again", || {
            let text = node.console.text();
            let text = text[start..].split_once("stored counter: Some(Ok(");
            let counter = text.and_then(|(_, text)| text.split_once("))"));
            Ok(counter.map(|(counter, _)| counter.parse()).transpose()?)
        })
        .await
    }
}

uefi_test!(migration_uefi, Protocol::Grpc, MULTI_PROCESS);
async fn migration_uefi(mut lab: Lab) -> anyhow::Result<()> {
    // Another VM cannot use the same VMGS file.
    let config = lab.vm_config(&lab.destination);
    let error = lab.destination.vmm.create_vm(config).await.unwrap_err();
    assert!(
        format!("{error:?}").contains("another process"),
        "{error:?}"
    );

    let mut history = String::new();
    for id in ["there", "back"] {
        lab.move_as(id).await?;
        lab.wait_for_ticks(&lab.destination, 20).await?;
        lab.check_variables()?;
        history += &lab.source.console.text();
        lab.swap();
    }
    history += &lab.source.console.text();
    check_counter(&history)?;
    let last = ticks(&history)?.pop().context("no ticks")?;

    // The firmware reads the variables again, on the node that did not start the VM.
    lab.move_as("reset").await?;
    let stored = lab.reset(&lab.destination).await?;
    assert!(stored > last, "{stored} is not newer than {last}");
    lab.check_variables()?;
    lab.quit().await
}

uefi_test!(migration_vmgs_changes, Protocol::Ttrpc, MULTI_PROCESS);
/// The file is another one than the source has left. No node uses it, or changes it.
async fn migration_vmgs_changes(lab: Lab) -> anyhow::Result<()> {
    let path = lab.devices.vmgs.clone().context("no file")?;
    let relay = lab.start_stalled(Timeouts::default()).await?;
    let content = std::fs::read(&path)?;
    let mut zeros = content.clone();
    zeros[..64 * 1024].fill(0);
    std::fs::write(&path, &zeros)?;
    relay.proceed();

    let destination = &lab.destination.vmm;
    let error = destination.finalize(ID, Action::Resume).await;
    check_rejected(error, Reason::ResourceUnavailable, &["vmgs"])?;
    let source = &lab.source.vmm;
    source.events_until(ID, Event::TransferEnded).await?;
    let error = source.finalize(ID, Action::Resume).await;
    check_rejected(error, Reason::ResourceUnavailable, &["vmgs"])?;
    assert!(std::fs::read(&path)? == zeros, "somebody changed the file");

    // The client can repair this.
    std::fs::write(&path, content)?;
    source.finalize(ID, Action::Resume).await?;
    lab.check_stayed().await?;
    lab.check_variables()?;
    destination.finalize(ID, Action::Stop).await?;
    lab.move_as("again").await?;
    lab.check_moved().await?;
    lab.check_variables()?;
    lab.quit().await
}
