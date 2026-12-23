// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Checks what a binary gets by linking the crate.

#![forbid(unsafe_code)]

extern crate migration_transport_providers as _;

use migration_transport::registry::BackendRegistry;
use test_with_tracing::test;

#[test]
fn linked_providers_are_registered() {
    let providers: Vec<_> = BackendRegistry::global().candidates().collect();
    assert_eq!(providers, ["tcp"]);
}
