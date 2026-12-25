// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Transfers the content of the VM.
//!
//! The tasks report what they did. Only the cores decide what follows, and open
//! the gates that the tasks wait for.

mod checksums;
pub mod memory;
mod received_pages;
pub mod sender;
pub mod units;
