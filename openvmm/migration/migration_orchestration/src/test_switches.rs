// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Lets a test with a real VM cause situations that are otherwise rare.
//!
//! None of them can lead to a wrong result. They only make a migration slower.

/// The environment variable with the names of the switches, separated by commas.
const VARIABLE: &str = "OPENVMM_MIGRATION_TEST";

/// The switches of a process.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub struct TestSwitches {
    /// With missing pages, the source treats all memory as changed. Each page that a unit
    /// needs for its restore, and that the source does not know of, is then missing.
    pub all_pages_missing: bool,
    /// With missing pages, the pages for the restore are missing, too.
    pub no_restore_pages: bool,
    /// The source sends each missing page twice.
    pub repeated_pages: bool,
    /// Each request to a disk needs more time, so that requests are in progress when the
    /// devices stop.
    pub slow_disks: bool,
}

impl TestSwitches {
    /// Returns the switches of this process.
    pub fn from_environment() -> Self {
        let mut switches = Self::default();
        let names = std::env::var(VARIABLE).unwrap_or_default();
        if names.is_empty() {
            return switches;
        }
        for name in names.split(',') {
            match name {
                "all_pages_missing" => switches.all_pages_missing = true,
                "no_restore_pages" => switches.no_restore_pages = true,
                "repeated_pages" => switches.repeated_pages = true,
                "slow_disks" => switches.slow_disks = true,
                // PHASE 3: remove this together with the switch of the VM service.
                "devices" => {}
                _ => tracing::warn!(name, "unknown test switch in {VARIABLE}"),
            }
        }
        tracing::warn!(?switches, "{VARIABLE} makes this migration slower");
        switches
    }
}
