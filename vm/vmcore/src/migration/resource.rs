// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The external resources of a VM.

use super::MigrationPhase;
use super::PhaseCompletionReport;
use async_trait::async_trait;
use inspect::Inspect;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Weak;
use thiserror::Error;

/// Something outside of the VM that only one node can use at a time.
///
/// The object that the device uses stays the same while the resource is closed. This trait
/// is the other side of it, which belongs to the migration.
///
/// The caller runs one operation at a time. It can drop each operation before its end, except for
/// [`Self::release_ownership`] and [`Self::acquire_ownership`].
#[async_trait]
pub trait ExternalResource: Send {
    /// Identifies the resource on both nodes, for example `scsi0/0`.
    fn resource_name(&self) -> &str;

    /// Returns what both nodes compare, and the current size of the storage. A closed
    /// resource returns the values of its configuration.
    async fn read_properties(&mut self) -> anyhow::Result<ResourceProperties>;

    /// Sets whether the resource must know the I/O that a device starts from now on. This costs
    /// time for each I/O, so it is only used before the units stop for a migration, or for a
    /// pause that a migration can follow. [`Self::complete_pending_io`] needs it.
    ///
    /// If it is enabled, this waits for the end of the I/O that was in progress before, so the
    /// units must run. Whoever enables it disables it again, also after an error.
    async fn set_io_tracking(&mut self, _enabled: bool) -> anyhow::Result<()> {
        Ok(())
    }

    /// Whether [`Self::flush_cached_writes`] can need much time. The migration then calls it
    /// before the VM stops, too.
    fn caches_writes(&self) -> bool {
        false
    }

    /// Writes cached data to the storage. The VM can run.
    async fn flush_cached_writes(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Completes the I/O that is still in progress after all units have stopped, and keeps
    /// the results for them. Returns the addresses of the guest memory that this I/O can
    /// change.
    ///
    /// Has no effect if the resource is closed. Only after [`Self::set_io_tracking`].
    async fn complete_pending_io(&mut self) -> Vec<Range<u64>> {
        Vec::new()
    }

    /// Closes the resource, and returns what the next owner must find. Only after
    /// [`Self::complete_pending_io`], while all units are stopped.
    ///
    /// If this is dropped, it is not known whether another node can use the resource.
    async fn release_ownership(&mut self) -> ResourceFingerprint;

    /// Opens the resource, and checks its content. After a failure, the resource is closed.
    ///
    /// If this is dropped, another process can still open the resource, so it is not known whether
    /// another node can use it.
    async fn acquire_ownership(&mut self, expected: &ExpectedContent) -> anyhow::Result<()>;

    /// Enters a phase of the migration. Returns at once, and reports later.
    async fn enter_migration_phase(
        &mut self,
        _phase: MigrationPhase,
        report: PhaseCompletionReport,
    ) {
        report.report_success();
    }
}

/// Describes an [`ExternalResource`]. During an attempt, nothing of this can change.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResourceProperties {
    /// The names and the values of what must be equal on both nodes, for example because
    /// the guest knows it.
    pub fixed: Vec<(String, String)>,
    /// The current size of the storage in bytes. This can differ from the size that the
    /// guest knows. Not set if the resource is closed, or if it has no size.
    pub storage_size: Option<u64>,
}

/// The largest [`ResourceFingerprint`] in bytes. The fingerprints of all resources are in one
/// message.
pub const MAX_FINGERPRINT: usize = 40;

/// Identifies the content that the owner of a resource has left. Only the type of the resource
/// knows the format.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResourceFingerprint(Vec<u8>);

/// What the new owner of a resource must find.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectedContent {
    /// The other node has left this.
    Exactly(ResourceFingerprint),
    /// This node has left this. The other node can have used the resource afterwards, and
    /// can have changed its content.
    AtLeast(ResourceFingerprint),
}

/// A [`ResourceFingerprint`] has more than [`MAX_FINGERPRINT`] bytes.
#[derive(Debug, Error)]
#[error("the fingerprint has {0} bytes")]
pub struct FingerprintTooLong(usize);

impl ResourceFingerprint {
    /// Returns the fingerprint with this content.
    pub fn new(content: Vec<u8>) -> Result<Self, FingerprintTooLong> {
        match content.len() {
            0..=MAX_FINGERPRINT => Ok(Self(content)),
            len => Err(FingerprintTooLong(len)),
        }
    }

    /// Returns the content, which can come from another node.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// The external resources of a VM. All clones refer to the same list.
///
/// Whoever creates a resource adds it. A migration borrows all of them.
#[derive(Clone, Default)]
pub struct ExternalResources(Arc<Mutex<List>>);

#[derive(Default)]
struct List {
    next_id: u64,
    resources: BTreeMap<u64, Entry>,
    /// The resources that cannot move, by their names.
    rejected: BTreeMap<String, Rejection>,
}

struct Rejection {
    reason: String,
    /// Whether the VM still has the resource.
    exists: Box<dyn Fn() -> bool + Send>,
}

struct Entry {
    name: String,
    /// `None` while a migration uses it.
    resource: Option<Box<dyn ExternalResource>>,
}

/// Removes a resource from its list when this is dropped.
#[must_use]
pub struct ResourceRegistration {
    id: u64,
    list: Weak<Mutex<List>>,
}

/// A resource that a migration uses. The list gets it back when this is dropped.
pub struct BorrowedResource {
    id: u64,
    list: Weak<Mutex<List>>,
    /// Only `None` in the drop.
    resource: Option<Box<dyn ExternalResource>>,
}

impl ExternalResources {
    /// Adds a resource. The object that the device uses keeps the registration.
    pub fn register(&self, resource: Box<dyn ExternalResource>) -> ResourceRegistration {
        let mut list = self.0.lock();
        let id = list.next_id;
        list.next_id += 1;
        let entry = Entry {
            name: resource.resource_name().into(),
            resource: Some(resource),
        };
        list.resources.insert(id, entry);
        ResourceRegistration {
            id,
            list: Arc::downgrade(&self.0),
        }
    }

    /// Records that a resource of the VM cannot move to another node, so that the VM cannot
    /// migrate.
    pub fn reject(&self, name: impl Into<String>, reason: impl Into<String>) {
        self.reject_while(name, reason, || true);
    }

    /// As [`Self::reject`], for a resource that the VM can lose. `exists` returns whether it still
    /// has the resource.
    pub fn reject_while(
        &self,
        name: impl Into<String>,
        reason: impl Into<String>,
        exists: impl 'static + Fn() -> bool + Send,
    ) {
        let rejection = Rejection {
            reason: reason.into(),
            exists: Box::new(exists),
        };
        self.0.lock().rejected.insert(name.into(), rejection);
    }

    /// Returns the names of the resources that cannot move, and the reasons.
    pub fn rejected(&self) -> Vec<(String, String)> {
        let mut list = self.0.lock();
        list.rejected.retain(|_, rejection| (rejection.exists)());
        let rejected = list.rejected.iter();
        rejected
            .map(|(name, rejection)| (name.clone(), rejection.reason.clone()))
            .collect()
    }

    /// Returns the names of all resources in ascending order.
    pub fn names(&self) -> Vec<String> {
        let list = self.0.lock();
        let names = list.resources.values().map(|entry| entry.name.clone());
        let mut names = names.collect::<Vec<_>>();
        names.sort_unstable();
        names
    }

    /// Returns all resources, in ascending order of their names.
    ///
    /// Panics if a migration still uses them.
    pub fn borrow_all(&self) -> Vec<BorrowedResource> {
        let mut list = self.0.lock();
        let entries = list.resources.iter_mut();
        let mut borrowed = entries
            .map(|(&id, entry)| BorrowedResource {
                id,
                list: Arc::downgrade(&self.0),
                resource: Some(entry.resource.take().expect("only one migration at a time")),
            })
            .collect::<Vec<_>>();
        borrowed.sort_by(|a, b| a.resource_name().cmp(b.resource_name()));
        borrowed
    }
}

impl Inspect for ExternalResources {
    fn inspect(&self, req: inspect::Request<'_>) {
        let mut resp = req.respond();
        for (name, reason) in self.rejected() {
            resp.field(&name, format!("cannot move: {reason}"));
        }
        let list = self.0.lock();
        for entry in list.resources.values() {
            let state = match entry.resource {
                Some(_) => "available",
                None => "used by a migration",
            };
            resp.field(&entry.name, state);
        }
    }
}

impl Drop for ResourceRegistration {
    fn drop(&mut self) {
        if let Some(list) = self.list.upgrade() {
            let entry = list.lock().resources.remove(&self.id);
            // The drop of a resource must not find a locked list.
            drop(entry);
        }
    }
}

impl BorrowedResource {
    fn get(&self) -> &dyn ExternalResource {
        self.resource.as_deref().expect("only empty in the drop")
    }

    fn get_mut(&mut self) -> &mut (dyn ExternalResource + 'static) {
        self.resource
            .as_deref_mut()
            .expect("only empty in the drop")
    }
}

impl Drop for BorrowedResource {
    fn drop(&mut self) {
        // The device can be gone.
        if let Some(list) = self.list.upgrade()
            && let Some(entry) = list.lock().resources.get_mut(&self.id)
        {
            entry.resource = self.resource.take();
        }
    }
}

#[async_trait]
impl ExternalResource for BorrowedResource {
    fn resource_name(&self) -> &str {
        self.get().resource_name()
    }

    async fn read_properties(&mut self) -> anyhow::Result<ResourceProperties> {
        self.get_mut().read_properties().await
    }

    async fn set_io_tracking(&mut self, enabled: bool) -> anyhow::Result<()> {
        self.get_mut().set_io_tracking(enabled).await
    }

    fn caches_writes(&self) -> bool {
        self.get().caches_writes()
    }

    async fn flush_cached_writes(&mut self) -> anyhow::Result<()> {
        self.get_mut().flush_cached_writes().await
    }

    async fn complete_pending_io(&mut self) -> Vec<Range<u64>> {
        self.get_mut().complete_pending_io().await
    }

    async fn release_ownership(&mut self) -> ResourceFingerprint {
        self.get_mut().release_ownership().await
    }

    async fn acquire_ownership(&mut self, expected: &ExpectedContent) -> anyhow::Result<()> {
        self.get_mut().acquire_ownership(expected).await
    }

    async fn enter_migration_phase(
        &mut self,
        phase: MigrationPhase,
        report: PhaseCompletionReport,
    ) {
        self.get_mut().enter_migration_phase(phase, report).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    struct Named(&'static str);

    #[async_trait]
    impl ExternalResource for Named {
        fn resource_name(&self) -> &str {
            self.0
        }

        async fn read_properties(&mut self) -> anyhow::Result<ResourceProperties> {
            Ok(Default::default())
        }

        async fn release_ownership(&mut self) -> ResourceFingerprint {
            Default::default()
        }

        async fn acquire_ownership(&mut self, _: &ExpectedContent) -> anyhow::Result<()> {
            Ok(())
        }
    }

    fn borrowed(resources: &ExternalResources) -> Vec<String> {
        let borrowed = resources.borrow_all();
        let names = borrowed.iter().map(|resource| resource.resource_name());
        names.map(String::from).collect()
    }

    /// Both nodes need the same order, and can create their devices in another one.
    #[test]
    fn a_migration_borrows_the_resources_of_all_devices() {
        let resources = ExternalResources::default();
        let last = resources.register(Box::new(Named("b")));
        let first = resources.register(Box::new(Named("a")));
        for _ in 0..2 {
            assert_eq!(borrowed(&resources), ["a", "b"]);
        }
        let migration = resources.borrow_all();
        // The device is removed while the migration uses its resource.
        drop(first);
        assert_eq!(resources.names(), ["b"]);
        drop(migration);
        assert_eq!(borrowed(&resources), ["b"]);
        drop(last);
        assert!(borrowed(&resources).is_empty());
    }
}
