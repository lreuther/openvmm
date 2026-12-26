// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Transfers the content of the VM.
//!
//! The tasks report what they did. Only the cores decide what follows, and open
//! the gates that the tasks wait for.

mod checksums;
pub mod memory;
pub mod page_receiver;
mod page_service;
mod page_waits;
pub mod passes;
mod received_pages;
pub mod units;
mod walkers;
