// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The description of the VM, and the comparison of both nodes.

use super::MAX_SETUP;
use super::error::shorten_item;
use crate::vm::Vm;
use memory_range::MemoryRange;
use mesh::payload::Protobuf;
use openvmm_defs::migration::MigrationErrorItem;
use openvmm_defs::migration::VmSettings;
use std::collections::BTreeMap;

/// Describes the VM of the source. The destination compares it with its own one.
#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct VmDescription {
    #[mesh(1)]
    pub architecture: String,
    #[mesh(2)]
    pub page_size: u64,
    #[mesh(3)]
    pub processors: u32,
    #[mesh(4)]
    pub ram: Vec<Range>,
    #[mesh(5)]
    pub settings: VmSettings,
    /// The position of a unit defines its channel.
    #[mesh(6)]
    pub units: Vec<UnitDescription>,
    /// The features that the destination must support for this VM.
    #[mesh(7)]
    pub required_features: Vec<u32>,
    /// The features that the source uses if the destination supports them.
    #[mesh(8)]
    pub optional_features: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct UnitDescription {
    /// Equal on both nodes.
    #[mesh(1)]
    pub name: String,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct Range {
    #[mesh(1)]
    pub start: u64,
    #[mesh(2)]
    pub end: u64,
}

impl From<&MemoryRange> for Range {
    fn from(range: &MemoryRange) -> Self {
        Self {
            start: range.start(),
            end: range.end(),
        }
    }
}

/// The result of the comparison on the destination.
#[derive(Debug, Clone, Default, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct Comparison {
    /// All differences, with the values of both nodes. Empty: compatible.
    #[mesh(1)]
    pub differences: Vec<MigrationErrorItem>,
    /// The optional features that the destination also supports.
    #[mesh(2)]
    pub optional_features: Vec<u32>,
    /// The number of differences that do not fit into the message.
    #[mesh(3)]
    pub omitted_differences: u32,
    /// How many bytes per second the destination can add to the memory of a running VM,
    /// if the source requires [`POST_COPY`]. 0 if this is not known, or not a limit.
    #[mesh(4)]
    pub installation_rate: u64,
}

/// What the source uses.
#[derive(Debug, Clone, Default, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct Selection {
    #[mesh(1)]
    pub features: Vec<u32>,
    /// The channels that both nodes open now.
    #[mesh(2)]
    pub channels: Vec<String>,
}

/// The VM can run on the destination before all of its memory has arrived.
pub const POST_COPY: u32 = 1;

/// The features that this build supports, unless the source requires them.
const FEATURES: &[u32] = &[];

/// Whether the destination can run its VM before all memory has arrived.
pub enum PostCopySupport {
    Supported {
        /// See [`Comparison::installation_rate`].
        installation_rate: u64,
    },
    /// The reasons why this is not possible.
    NotSupported(Vec<MigrationErrorItem>),
}

impl VmDescription {
    /// `required_features` is only for the source.
    pub fn new(vm: &Vm, settings: VmSettings, required_features: Vec<u32>) -> Self {
        let units = vm.units.iter().map(|unit| UnitDescription {
            name: unit.name.clone(),
        });
        Self {
            architecture: std::env::consts::ARCH.into(),
            page_size: guestmem::PAGE_SIZE as u64,
            processors: vm.processors,
            ram: vm.ram.iter().map(Range::from).collect(),
            settings,
            units: units.collect(),
            required_features,
            optional_features: FEATURES.to_vec(),
        }
    }

    /// Whether the source wants to be able to run the VM on the destination before all
    /// memory has arrived.
    pub fn requires_post_copy(&self) -> bool {
        self.required_features.contains(&POST_COPY)
    }

    /// Returns the position of each unit of the source in the units of the
    /// destination, or `None` if the units are not the same.
    pub fn match_units(&self, destination: &Self) -> Option<Vec<usize>> {
        let mut positions = destination.unit_positions();
        let units = self.units.iter();
        let matches = units
            .map(|unit| positions.remove(unit.name.as_str()))
            .collect::<Option<Vec<_>>>()?;
        positions.is_empty().then_some(matches)
    }

    fn unit_positions(&self) -> BTreeMap<&str, usize> {
        let units = self.units.iter().enumerate();
        units
            .map(|(index, unit)| (unit.name.as_str(), index))
            .collect()
    }

    /// Compares the VM of the source with the one of the destination.
    pub fn compare(&self, destination: &Self, post_copy: &PostCopySupport) -> Comparison {
        let installation_rate = match post_copy {
            PostCopySupport::Supported { installation_rate } if self.requires_post_copy() => {
                *installation_rate
            }
            _ => 0,
        };
        let mut comparison = Comparison {
            differences: self.differences(destination, post_copy),
            optional_features: self
                .optional_features
                .iter()
                .copied()
                .filter(|feature| FEATURES.contains(feature))
                .collect(),
            omitted_differences: 0,
            installation_rate,
        };
        // The texts contain values of the source, which can have any size.
        for item in &mut comparison.differences {
            *item = shorten_item(item);
        }
        while mesh::payload::encode(comparison.clone()).len() > MAX_SETUP as usize / 2 {
            let half = comparison.differences.len() / 2;
            let omitted = comparison.differences.split_off(half);
            comparison.omitted_differences += omitted.len() as u32;
        }
        comparison
    }

    fn differences(
        &self,
        destination: &Self,
        post_copy: &PostCopySupport,
    ) -> Vec<MigrationErrorItem> {
        let mut items = Vec::new();
        let mut compare = |name: &str, source: String, destination: String| {
            if source != destination {
                let error = format!("{source} on the source, {destination} on the destination");
                items.push(MigrationErrorItem::new(name, error).values(source, destination));
            }
        };
        macro_rules! compare {
            ($($name:literal: $($field:ident).*,)*) => {
                $(compare(
                    $name,
                    self.$($field).*.to_string(),
                    destination.$($field).*.to_string(),
                );)*
            };
        }
        compare! {
            "architecture": architecture,
            "page size": page_size,
            "processors": processors,
            "hypervisor": settings.hypervisor,
            "Hyper-V enlightenments": settings.hyperv_enlightenments,
            "VMBus": settings.vmbus,
        }
        let ram = |vm: &Self| {
            let ranges = vm.ram.iter();
            ranges
                .map(|range| format!("{:#x}-{:#x}", range.start, range.end))
                .collect::<Vec<_>>()
                .join(", ")
        };
        compare("guest memory", ram(self), ram(destination));
        let ports = |vm: &Self| format!("{:?}", vm.settings.serial_ports);
        compare("serial ports", ports(self), ports(destination));
        let mut missing = destination.unit_positions();
        for UnitDescription { name } in &self.units {
            if missing.remove(name.as_str()).is_none() {
                let error = "the destination does not have this state unit, or it is not unique";
                items.push(MigrationErrorItem::new(name, error));
            }
        }
        for name in missing.into_keys() {
            let error = "the source does not have this state unit";
            items.push(MigrationErrorItem::new(name, error));
        }
        if let PostCopySupport::NotSupported(reasons) = post_copy
            && self.requires_post_copy()
        {
            items.extend(reasons.iter().cloned());
        }
        for feature in &self.required_features {
            if *feature != POST_COPY && !FEATURES.contains(feature) {
                let error = "the source requires it, and the destination does not support it";
                items.push(MigrationErrorItem::new(format!("feature {feature}"), error));
            }
        }
        items
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    fn description() -> VmDescription {
        let settings = VmSettings {
            hypervisor: "test".into(),
            hyperv_enlightenments: true,
            vmbus: true,
            serial_ports: vec![0],
        };
        VmDescription {
            architecture: "x86_64".into(),
            page_size: 4096,
            processors: 1,
            ram: vec![Range {
                start: 0,
                end: 4096,
            }],
            settings,
            units: units(&["a", "b"]),
            required_features: Vec::new(),
            optional_features: Vec::new(),
        }
    }

    fn units(names: &[&str]) -> Vec<UnitDescription> {
        let names = names.iter().map(|&name| name.into());
        names.map(|name| UnitDescription { name }).collect()
    }

    /// The nodes can create their units in a different order.
    #[test]
    fn units_must_be_the_same() {
        let post_copy = PostCopySupport::NotSupported(Vec::new());
        for (source, matches, differences) in [
            (&["a", "b"][..], Some(vec![0, 1]), &[][..]),
            (&["b", "a"], Some(vec![1, 0]), &[]),
            (&["a"], None, &["b"]),
            (&["a", "b", "c"], None, &["c"]),
            (&["a", "a"], None, &["a", "b"]),
        ] {
            let source = VmDescription {
                units: units(source),
                ..description()
            };
            assert_eq!(source.match_units(&description()), matches);
            let comparison = source.compare(&description(), &post_copy);
            let names = comparison.differences.iter().map(|item| item.name.as_str());
            assert!(names.eq(differences.iter().copied()), "{comparison:?}");
        }
    }

    #[test]
    fn unknown_required_feature_is_a_difference() {
        let mut source = description();
        source.required_features = vec![7];
        source.optional_features = vec![8];
        let post_copy = PostCopySupport::NotSupported(Vec::new());
        let comparison = source.compare(&description(), &post_copy);
        assert_eq!(comparison.optional_features, []);
        let [item] = comparison.differences.as_slice() else {
            panic!("{comparison:?}");
        };
        assert_eq!(item.name, "feature 7");
        assert_eq!(
            description().compare(&description(), &post_copy),
            Comparison::default()
        );
    }

    /// The reasons only matter if the source needs the feature.
    #[test]
    fn reasons_against_post_copy_are_differences() {
        let mut source = description();
        let reason = MigrationErrorItem::new("RAM", "it is not shared");
        let not_supported = PostCopySupport::NotSupported(vec![reason.clone()]);
        let supported = PostCopySupport::Supported {
            installation_rate: 5,
        };
        for post_copy in [&not_supported, &supported] {
            let comparison = source.compare(&description(), post_copy);
            assert_eq!(comparison, Comparison::default());
        }
        source.required_features = vec![POST_COPY];
        let comparison = source.compare(&description(), &not_supported);
        assert_eq!(comparison.differences, [reason]);
        assert_eq!(comparison.installation_rate, 0);
        let comparison = source.compare(&description(), &supported);
        assert_eq!(comparison.differences, []);
        assert_eq!(comparison.installation_rate, 5);
    }

    /// The result must fit into a message, whatever the source sends.
    #[test]
    fn size_of_the_result_is_limited() {
        let mut source = description();
        source.architecture = "x".repeat(MAX_SETUP as usize);
        source.required_features = (2..100_002).collect();
        let post_copy = PostCopySupport::NotSupported(Vec::new());
        let comparison = source.compare(&description(), &post_copy);
        assert_eq!(
            comparison.differences.len() as u32 + comparison.omitted_differences,
            100_001
        );
        assert!(mesh::payload::encode(comparison).len() < MAX_SETUP as usize);
    }
}
