// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Registry of backend providers.
//!
//! A binary links providers with [`register_backend_providers!`]. A linked
//! provider is only a candidate. It is initialized when a migration first uses
//! it, and only if the policy of the environment allows it. It is released when
//! its last backend is gone.
//!
//! [`register_backend_providers!`]: crate::register_backend_providers

use crate::Role;
use crate::backend::Backend;
use crate::backend::BackendDescription;
use async_trait::async_trait;
use migration_transport_defs::BackendHandle;
use migration_transport_defs::ProviderPolicy;
use migration_transport_protocol::capability::ConnectionPolicy;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use thiserror::Error;

/// An error while a backend is created.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ProviderError {
    /// The binary contains no provider with this ID.
    #[error("unknown backend provider {0:?}")]
    Unknown(String),
    /// The policy does not allow the provider.
    #[error("backend provider {0:?} is not allowed")]
    NotAllowed(String),
    /// A resource of the provider is missing or in use.
    #[error("resource of the backend provider is not available")]
    ResourceUnavailable(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// The payload of the handle does not fit the provider or the role.
    #[error("invalid backend handle: {0}")]
    InvalidHandle(&'static str),
    /// The payload of the handle could not be decoded.
    #[error("failed to decode the backend handle")]
    Decode(#[source] mesh::payload::Error),
}

/// Parameters for a backend that the user of the transport chooses.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BackendParams {
    /// The role of this node.
    pub role: Role,
    /// Which frames can use connection 0.
    pub connection_policy: ConnectionPolicy,
}

impl BackendParams {
    /// Returns parameters with the default settings. If there are several
    /// connections, connection 0 is only for control frames.
    pub fn new(role: Role) -> Self {
        Self {
            role,
            connection_policy: ConnectionPolicy::DedicatedControl,
        }
    }

    /// Returns parameters with a connection policy.
    pub fn with_connection_policy(mut self, connection_policy: ConnectionPolicy) -> Self {
        self.connection_policy = connection_policy;
        self
    }
}

/// A backend provider that is linked into the binary.
#[async_trait]
pub trait BackendProvider: Send + Sync + 'static {
    /// Returns the ID that a [`BackendHandle`] uses.
    fn id(&self) -> &'static str;

    /// Initializes the provider.
    async fn enable(&self) -> Result<Arc<dyn EnabledProvider>, ProviderError>;
}

/// An initialized backend provider.
///
/// It releases its resources when it is dropped.
#[async_trait]
pub trait EnabledProvider: Send + Sync {
    /// Returns the capabilities of the backends that it creates.
    fn probe(&self) -> BackendDescription;

    /// Creates a backend from the payload of a [`BackendHandle`].
    ///
    /// The backend keeps `self` for as long as it needs the provider.
    async fn create(
        self: Arc<Self>,
        payload: mesh::OwnedMessage,
        params: BackendParams,
    ) -> Result<Box<dyn Backend>, ProviderError>;
}

struct Candidate {
    provider: &'static dyn BackendProvider,
    // The lock is held while the provider is enabled, so that concurrent
    // migrations enable it once.
    enabled: futures::lock::Mutex<Option<Weak<dyn EnabledProvider>>>,
}

/// The backend providers of a process.
pub struct BackendRegistry {
    candidates: BTreeMap<&'static str, Candidate>,
}

impl BackendRegistry {
    /// Returns the registry of the providers that are linked into the binary.
    pub fn global() -> &'static Self {
        static REGISTRY: OnceLock<BackendRegistry> = OnceLock::new();
        REGISTRY.get_or_init(|| Self::new(private::BACKEND_PROVIDERS.iter().flatten().copied()))
    }

    /// Returns a registry with `providers`. Panics if two of them have the same
    /// ID.
    pub fn new(providers: impl IntoIterator<Item = &'static dyn BackendProvider>) -> Self {
        let mut candidates = BTreeMap::new();
        for provider in providers {
            let candidate = Candidate {
                provider,
                enabled: Default::default(),
            };
            let id = provider.id();
            assert!(
                candidates.insert(id, candidate).is_none(),
                "backend provider {id} is registered twice"
            );
        }
        Self { candidates }
    }

    /// Returns the IDs of all providers.
    pub fn candidates(&self) -> impl Iterator<Item = &'static str> {
        self.candidates.keys().copied()
    }

    /// Returns the capabilities of a provider, e.g. to check them before a
    /// migration starts.
    pub async fn probe(
        &self,
        provider: &str,
        policy: &ProviderPolicy,
    ) -> Result<BackendDescription, ProviderError> {
        Ok(self.enable(provider, policy).await?.probe())
    }

    /// Creates the backend that `handle` names.
    pub async fn create(
        &self,
        handle: BackendHandle,
        policy: &ProviderPolicy,
        params: BackendParams,
    ) -> Result<Box<dyn Backend>, ProviderError> {
        let provider = self.enable(&handle.provider, policy).await?;
        provider.create(handle.payload, params).await
    }

    async fn enable(
        &self,
        id: &str,
        policy: &ProviderPolicy,
    ) -> Result<Arc<dyn EnabledProvider>, ProviderError> {
        if !policy.allows(id) {
            return Err(ProviderError::NotAllowed(id.to_owned()));
        }
        let candidate = self
            .candidates
            .get(id)
            .ok_or_else(|| ProviderError::Unknown(id.to_owned()))?;
        let mut enabled = candidate.enabled.lock().await;
        if let Some(provider) = enabled.as_ref().and_then(Weak::upgrade) {
            return Ok(provider);
        }
        tracing::info!(provider = id, "enabling backend provider");
        let provider = candidate.provider.enable().await?;
        *enabled = Some(Arc::downgrade(&provider));
        Ok(provider)
    }
}

/// Links backend providers into the binary.
///
/// Each entry is the path of a unit struct that implements
/// [`BackendProvider`](crate::registry::BackendProvider).
#[macro_export]
macro_rules! register_backend_providers {
    {} => {};
    { $( $(#[$a:meta])* $provider:path ),+ $(,)? } => {
        $(
        $(#[$a])*
        const _: () = {
            static PROVIDER_INSTANCE: $provider = $provider;

            #[$crate::registry::private::linkme::distributed_slice(
                $crate::registry::private::BACKEND_PROVIDERS
            )]
            #[linkme(crate = $crate::registry::private::linkme)]
            static PROVIDER: Option<&'static dyn $crate::registry::BackendProvider> =
                Some(&PROVIDER_INSTANCE);
        };
        )*
    };
}

#[doc(hidden)]
pub mod private {
    // UNSAFETY: Needed for linkme.
    #![expect(unsafe_code)]

    use super::BackendProvider;
    pub use linkme;

    // Use Option<&X> in case the linker inserts some stray nulls, as we think it
    // might on Windows.
    //
    // See <https://devblogs.microsoft.com/oldnewthing/20181108-00/?p=100165>.
    #[linkme::distributed_slice]
    pub static BACKEND_PROVIDERS: [Option<&'static dyn BackendProvider>] = [..];

    // Always have at least one entry to work around linker bugs.
    //
    // See <https://github.com/llvm/llvm-project/issues/65855>.
    #[linkme::distributed_slice(BACKEND_PROVIDERS)]
    static WORKAROUND: Option<&'static dyn BackendProvider> = None;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::BackendContext;
    use crate::backend::BackendError;
    use crate::backend::BackendIo;
    use crate::backend::BufferMemoryKind;
    use crate::backend::ControlPathTerms;
    use crate::backend::CreditOwner;
    use pal_async::async_test;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU32;
    use std::sync::atomic::Ordering;

    #[derive(Default)]
    struct TestProvider {
        enabled: AtomicU32,
        disabled: Arc<AtomicU32>,
        fail: AtomicBool,
    }

    struct Enabled(Arc<AtomicU32>);

    impl Drop for Enabled {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct TestBackend {
        description: BackendDescription,
        _provider: Arc<Enabled>,
    }

    #[async_trait]
    impl BackendProvider for TestProvider {
        fn id(&self) -> &'static str {
            "test"
        }

        async fn enable(&self) -> Result<Arc<dyn EnabledProvider>, ProviderError> {
            if self.fail.load(Ordering::Relaxed) {
                return Err(ProviderError::ResourceUnavailable("in use".into()));
            }
            self.enabled.fetch_add(1, Ordering::Relaxed);
            // Let a concurrent request run.
            futures::pending!();
            Ok(Arc::new(Enabled(self.disabled.clone())))
        }
    }

    #[async_trait]
    impl EnabledProvider for Enabled {
        fn probe(&self) -> BackendDescription {
            BackendDescription {
                connections: 1,
                connection_policy: ConnectionPolicy::Shared,
                buffered_guest_memory: true,
                direct_placement: None,
                credit_owner: CreditOwner::Transport,
                link_encryption: None,
                buffer_memory: BufferMemoryKind::Dynamic,
                max_frame_payload: 1,
                control_path: ControlPathTerms {
                    send_backlog: None,
                    receive_backlog: None,
                    uninterrupted_unit: None,
                    read_ahead: 0,
                },
            }
        }

        async fn create(
            self: Arc<Self>,
            payload: mesh::OwnedMessage,
            _params: BackendParams,
        ) -> Result<Box<dyn Backend>, ProviderError> {
            let Payload { connections } = payload.parse().map_err(ProviderError::Decode)?;
            Ok(Box::new(TestBackend {
                description: BackendDescription {
                    connections,
                    ..self.probe()
                },
                _provider: self,
            }))
        }
    }

    #[async_trait]
    impl Backend for TestBackend {
        fn description(&self) -> &BackendDescription {
            &self.description
        }

        async fn start(
            self: Box<Self>,
            _context: BackendContext,
        ) -> Result<Arc<dyn BackendIo>, BackendError> {
            Err(BackendError::Unsupported("test"))
        }
    }

    fn registry() -> (&'static TestProvider, BackendRegistry) {
        let provider: &'static TestProvider = Box::leak(Box::default());
        (provider, BackendRegistry::new([provider as _]))
    }

    #[derive(mesh::MeshPayload)]
    struct Payload {
        connections: u32,
    }

    /// Polls `future` until it is ready. The test provider yields once.
    async fn run<T>(future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        std::future::poll_fn(|cx| {
            cx.waker().wake_by_ref();
            future.as_mut().poll(cx)
        })
        .await
    }

    #[async_test]
    async fn provider_is_enabled_on_first_use_and_released_after_the_last_backend() {
        let (provider, registry) = registry();
        let policy = ProviderPolicy::allow(["test"]);
        let create = || {
            run(registry.create(
                BackendHandle::new("test", Payload { connections: 3 }),
                &policy,
                BackendParams::new(Role::Source),
            ))
        };
        assert_eq!(registry.candidates().collect::<Vec<_>>(), ["test"]);
        assert_eq!(provider.enabled.load(Ordering::Relaxed), 0);

        // Concurrent requests share one provider.
        let (a, b) = futures::join!(create(), create());
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_eq!(a.description().connections, 3);
        assert_eq!(provider.enabled.load(Ordering::Relaxed), 1);
        drop(a);
        assert_eq!(provider.disabled.load(Ordering::Relaxed), 0);
        drop(b);
        assert_eq!(provider.disabled.load(Ordering::Relaxed), 1);

        let description = run(registry.probe("test", &policy)).await.unwrap();
        assert_eq!(description.connections, 1);
        assert_eq!(provider.enabled.load(Ordering::Relaxed), 2);
        assert_eq!(provider.disabled.load(Ordering::Relaxed), 2);
    }

    #[async_test]
    async fn policy_and_failures_prevent_use() {
        let (provider, registry) = registry();
        let probe =
            async |id, policy: ProviderPolicy| run(registry.probe(id, &policy)).await.unwrap_err();
        assert!(matches!(
            probe("test", ProviderPolicy::default()).await,
            ProviderError::NotAllowed(_)
        ));
        assert!(matches!(
            probe("other", ProviderPolicy::allow(["test", "other"])).await,
            ProviderError::Unknown(_)
        ));
        assert_eq!(provider.enabled.load(Ordering::Relaxed), 0);

        // A failure is not cached.
        let policy = ProviderPolicy::allow(["test"]);
        provider.fail.store(true, Ordering::Relaxed);
        assert!(matches!(
            probe("test", policy.clone()).await,
            ProviderError::ResourceUnavailable(_)
        ));
        provider.fail.store(false, Ordering::Relaxed);
        run(registry.probe("test", &policy)).await.unwrap();
    }
}
