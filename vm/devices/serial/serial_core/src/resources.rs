// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Serial resources, for use with [`vm_resource`].

use super::SerialIo;
use mesh::MeshPayload;
use pal_async::driver::Driver;
use vm_resource::CanResolveTo;
use vm_resource::Resource;
use vm_resource::ResourceId;
use vm_resource::kind::SerialBackendHandle;

impl CanResolveTo<ResolvedSerialBackend> for SerialBackendHandle {
    type Input<'a> = ResolveSerialBackendParams<'a>;
}

/// Input parameters for serial backend resolution.
pub struct ResolveSerialBackendParams<'a> {
    /// The driver to use for polling IO.
    pub driver: Box<dyn Driver>,
    #[doc(hidden)]
    // Work around for async_trait not working well with GAT input parameters.
    // Remove once we stop using async_trait for async resolvers.
    pub _async_trait_workaround: &'a (),
}

/// A resolved [`SerialBackend`].
pub struct ResolvedSerialBackend(pub Box<dyn SerialBackend>);

impl<T: 'static + SerialBackend> From<T> for ResolvedSerialBackend {
    fn from(value: T) -> Self {
        Self(Box::new(value))
    }
}

/// Trait implemented by types that resolve from [`SerialBackendHandle`].
pub trait SerialBackend: SerialIo {
    /// Reclaims the resource.
    fn into_resource(self: Box<Self>) -> Resource<SerialBackendHandle>;
}

impl<T: 'static + SerialIo + Into<Resource<SerialBackendHandle>>> SerialBackend for T {
    fn into_resource(self: Box<Self>) -> Resource<SerialBackendHandle> {
        (*self).into()
    }
}

/// Handle for a disconnected serial backend.
#[derive(MeshPayload)]
pub struct DisconnectedSerialBackendHandle;

impl ResourceId<SerialBackendHandle> for DisconnectedSerialBackendHandle {
    const ID: &'static str = "disconnected";
}

/// Handle for a connected serial backend that discards output.
#[derive(MeshPayload)]
pub struct NullSerialBackendHandle;

impl ResourceId<SerialBackendHandle> for NullSerialBackendHandle {
    const ID: &'static str = "null";
}

/// Handle to the backend of a serial port that a migration can move.
///
/// Whoever resolves this opens the backend again with the settings of the VM.
#[derive(MeshPayload)]
pub struct MovableSerialHandle {
    /// Identifies the port on both nodes, for example `serial/0`.
    pub name: String,
    /// The backend. `None` if the port moves to this node later.
    pub backend: Option<Resource<SerialBackendHandle>>,
}

impl ResourceId<SerialBackendHandle> for MovableSerialHandle {
    const ID: &'static str = "movable";
}
