// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The backend providers of the live migration data transport that are
//! available in OpenVMM.
//!
//! A binary that links this crate can create their backends with
//! [`BackendRegistry::global`](migration_transport::registry::BackendRegistry::global).

#![forbid(unsafe_code)]

migration_transport::register_backend_providers! {
    migration_transport_tcp::TcpBackendProvider,
}
