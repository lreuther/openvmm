// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! State machines of the synchronization layer.
//!
//! They contain no locks, no I/O and no clock. The channel protects them with
//! its lock and does what they return. This makes them easy to test
//! exhaustively.

pub(crate) mod receive;
pub(crate) mod send;
