// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Lets a test with a real VM cause situations that are otherwise rare.
//!
//! None of them can lead to a wrong result. They only make a migration slower.

/// The environment variable with the names of the switches, separated by commas.
const VARIABLE: &str = "OPENVMM_MIGRATION_TEST";

#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub struct TestSwitches {
    /// With missing pages, the source treats all memory as changed. Each page that a unit
    /// needs for its restore, and that the source does not know of, is then missing.
    pub all_pages_missing: bool,
    /// With missing pages, the pages for the restore are missing, too.
    pub no_restore_pages: bool,
    /// The source sends each missing page twice.
    pub repeated_pages: bool,
}

impl TestSwitches {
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
                _ => tracing::warn!(name, "unknown test switch in {VARIABLE}"),
            }
        }
        tracing::warn!(?switches, "{VARIABLE} makes this migration slower");
        switches
    }
}
