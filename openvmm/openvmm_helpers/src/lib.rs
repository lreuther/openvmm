// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Functions used by OpenVMM entry points to help construct resources.

#![forbid(unsafe_code)]

pub mod config;
pub mod disk;
pub mod file_lock;
pub mod hypervisor;
pub mod shared_memory;
pub mod snapshot;
pub mod underhill;
