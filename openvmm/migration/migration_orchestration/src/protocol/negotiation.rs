// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The negotiation of the message types.
//!
//! The offer and the reply are the only messages without a negotiation. Only new
//! optional fields can be added to them. A new field must not change the meaning
//! of the existing ones, because an older node ignores it.

use super::MessageType;
use mesh::payload::Protobuf;
use openvmm_defs::migration::MigrationErrorItem;
use std::collections::BTreeSet;
use thiserror::Error;

/// The first message of the source.
#[derive(Debug, Clone, Default, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct ProtocolOffer {
    /// The groups that the source knows.
    #[mesh(1)]
    pub groups: Vec<MessageGroup>,
    /// The message types that the source knows in addition to the groups.
    #[mesh(2)]
    pub message_types: Vec<u32>,
    /// The message types of the groups that the source does not support.
    #[mesh(3)]
    pub excluded_types: Vec<u32>,
    /// The message types that the destination must know.
    #[mesh(4)]
    pub required_types: Vec<u32>,
}

/// The first message of the destination. It defines the common set.
#[derive(Debug, Clone, Default, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct ProtocolReply {
    /// The groups of the offer that the destination also knows, each with the
    /// highest revision that both nodes know.
    #[mesh(1)]
    pub groups: Vec<MessageGroup>,
    /// The single message types of the offer that the destination also knows.
    #[mesh(2)]
    pub message_types: Vec<u32>,
    /// The message types of these groups that at least one node does not support.
    #[mesh(3)]
    pub excluded_types: Vec<u32>,
    /// The message types that one node requires, and the other one does not know.
    /// If it is not empty, the attempt ends.
    #[mesh(4)]
    pub missing_types: Vec<u32>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Protobuf)]
#[mesh(package = "openvmm.migration")]
pub struct MessageGroup {
    #[mesh(1)]
    pub id: u32,
    /// Includes all lower revisions. The first one is 1.
    #[mesh(2)]
    pub revision: u32,
}

/// What a node knows.
#[derive(Debug)]
pub struct Protocol {
    groups: &'static [GroupDefinition],
    message_types: &'static [MessageType],
    excluded_types: &'static [MessageType],
    required_types: &'static [MessageType],
}

#[derive(Debug)]
struct GroupDefinition {
    id: u32,
    /// The message types that each revision adds.
    revisions: &'static [&'static [MessageType]],
}

const MESSAGES: &[MessageType] = &[
    MessageType::VM_AND_FEATURE_DESCRIPTION,
    MessageType::VM_AND_FEATURE_COMPARISON,
    MessageType::FEATURE_AND_CHANNEL_SELECTION,
    MessageType::CLOCK_COMPARISON_REQUEST,
    MessageType::CLOCK_COMPARISON_REPLY,
    MessageType::GUEST_MEMORY_PAGES,
    MessageType::STATE_UNIT_DATA,
    MessageType::GUEST_MEMORY_CHECKSUMS,
    MessageType::OWNERSHIP_TRANSFER_READY,
    MessageType::VM_RESTORE_COMPLETE,
    MessageType::DESTINATION_BLACKOUT_ENDED,
];

/// Only for the feature [`POST_COPY`](super::POST_COPY).
const POST_COPY_MESSAGES: &[MessageType] = &[
    MessageType::ALL_PAGES_PRESENT,
    MessageType::CANCELLATION_REQUEST,
    MessageType::PAGE_REQUEST,
    MessageType::RESIDENCY_MAP_BLOCK,
    MessageType::RESIDENCY_MAP_COMPLETE,
];

/// The protocol of this build. Each message type of the first revision is required.
pub const PROTOCOL: Protocol = Protocol {
    groups: &[GroupDefinition {
        id: 1,
        revisions: &[MESSAGES, POST_COPY_MESSAGES],
    }],
    message_types: &[],
    excluded_types: &[],
    required_types: MESSAGES,
};

/// The message types that both nodes know.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageSet(BTreeSet<u32>);

impl MessageSet {
    pub fn contains(&self, message_type: MessageType) -> bool {
        self.0.contains(&message_type.0)
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ReplyError {
    #[error("the reply contains {0}, which was not offered")]
    NotOffered(String),
    #[error("a required message type is missing")]
    Missing(Vec<u32>),
}

impl Protocol {
    pub fn offer(&self) -> ProtocolOffer {
        ProtocolOffer {
            groups: self
                .groups
                .iter()
                .map(|group| MessageGroup {
                    id: group.id,
                    revision: group.revisions.len() as u32,
                })
                .collect(),
            message_types: numbers(self.message_types),
            excluded_types: numbers(self.excluded_types),
            required_types: numbers(self.required_types),
        }
    }

    /// Returns the answer of the destination to `offer`. Leaves out everything
    /// that this node does not know.
    pub fn reply(&self, offer: &ProtocolOffer) -> (ProtocolReply, MessageSet) {
        let groups = self
            .groups
            .iter()
            .filter_map(|group| {
                let offered = offer.groups.iter().find(|offered| offered.id == group.id)?;
                let revision = offered.revision.min(group.revisions.len() as u32);
                (revision != 0).then_some(MessageGroup {
                    id: group.id,
                    revision,
                })
            })
            .collect::<Vec<_>>();
        let known = self.known();
        let message_types = offer
            .message_types
            .iter()
            .copied()
            .filter(|message_type| known.contains(message_type))
            .collect::<BTreeSet<_>>();
        let excluded_types = self
            .types_of(&groups)
            .into_iter()
            .filter(|message_type| {
                offer.excluded_types.contains(message_type)
                    || self.excluded_types.contains(&MessageType(*message_type))
            })
            .collect();
        let mut reply = ProtocolReply {
            groups,
            message_types: message_types.into_iter().collect(),
            excluded_types,
            missing_types: Vec::new(),
        };
        let set = self.set(&reply);
        let required = offer.required_types.iter().copied();
        reply.missing_types = required
            .chain(numbers(self.required_types))
            .filter(|message_type| !set.0.contains(message_type))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        (reply, set)
    }

    /// Checks the reply of the destination to the offer of this node.
    pub fn accept(&self, reply: &ProtocolReply) -> Result<MessageSet, ReplyError> {
        let offer = self.offer();
        for group in &reply.groups {
            let offered = offer.groups.iter().any(|offered| {
                offered.id == group.id && (1..=offered.revision).contains(&group.revision)
            });
            if !offered {
                let MessageGroup { id, revision } = group;
                let name = format!("revision {revision} of the group {id}");
                return Err(ReplyError::NotOffered(name));
            }
        }
        for message_type in &reply.message_types {
            if !offer.message_types.contains(message_type) {
                let name = format!("the message type {message_type}");
                return Err(ReplyError::NotOffered(name));
            }
        }
        if !reply.missing_types.is_empty() {
            return Err(ReplyError::Missing(reply.missing_types.clone()));
        }
        let set = self.set(reply);
        let mut missing = offer.required_types;
        missing.retain(|message_type| !set.0.contains(message_type));
        if !missing.is_empty() {
            return Err(ReplyError::Missing(missing));
        }
        Ok(set)
    }

    fn known(&self) -> BTreeSet<u32> {
        let groups = self.groups.iter().flat_map(|group| group.revisions);
        groups
            .flat_map(|types| types.iter())
            .chain(self.message_types)
            .filter(|message_type| !self.excluded_types.contains(message_type))
            .map(|message_type| message_type.0)
            .collect()
    }

    fn types_of(&self, groups: &[MessageGroup]) -> BTreeSet<u32> {
        let known = |group: &MessageGroup| self.groups.iter().find(|known| known.id == group.id);
        groups
            .iter()
            .filter_map(|group| Some((group.revision, known(group)?)))
            .flat_map(|(revision, known)| known.revisions.iter().take(revision as usize))
            .flat_map(|types| numbers(types))
            .collect()
    }

    fn set(&self, reply: &ProtocolReply) -> MessageSet {
        let mut types = self.types_of(&reply.groups);
        types.retain(|message_type| !reply.excluded_types.contains(message_type));
        types.extend(&reply.message_types);
        MessageSet(types)
    }
}

fn numbers(types: &[MessageType]) -> Vec<u32> {
    types.iter().map(|message_type| message_type.0).collect()
}

/// Returns an item for each message type that one node requires, and the other
/// one does not know. The list can come from the other node.
pub fn missing_items(types: &[u32]) -> Vec<MigrationErrorItem> {
    let error = "one node requires it, and the other one does not know it";
    types
        .iter()
        .map(|&number| {
            MigrationErrorItem::new(format!("message type {:?}", MessageType(number)), error)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    const A: MessageType = MessageType(100);
    const B: MessageType = MessageType(101);
    const C: MessageType = MessageType(102);
    const SINGLE: MessageType = MessageType(200);
    const UNKNOWN: MessageType = MessageType(300);

    /// Knows two revisions of group 1, group 2, and a single type.
    const NEW: Protocol = Protocol {
        groups: &[
            GroupDefinition {
                id: 1,
                revisions: &[&[A], &[B]],
            },
            GroupDefinition {
                id: 2,
                revisions: &[&[C]],
            },
        ],
        message_types: &[SINGLE],
        excluded_types: &[],
        required_types: &[A],
    };
    /// Knows only the first revision of group 1.
    const OLD: Protocol = Protocol {
        groups: &[GroupDefinition {
            id: 1,
            revisions: &[&[A]],
        }],
        message_types: &[],
        excluded_types: &[],
        required_types: &[A],
    };

    fn negotiate(source: &Protocol, destination: &Protocol) -> Result<Vec<u32>, ReplyError> {
        let (reply, set) = destination.reply(&source.offer());
        let accepted = source.accept(&reply)?;
        // Both nodes use the same set.
        assert_eq!(accepted, set);
        Ok(accepted.0.into_iter().collect())
    }

    #[test]
    fn unknown_elements_are_left_out() {
        assert_eq!(negotiate(&NEW, &NEW), Ok(vec![A.0, B.0, C.0, SINGLE.0]));
        // An unknown revision, group, and single type.
        assert_eq!(negotiate(&NEW, &OLD), Ok(vec![A.0]));
        assert_eq!(negotiate(&OLD, &NEW), Ok(vec![A.0]));
        // A type with a defect.
        let excluding = Protocol {
            excluded_types: &[B],
            ..NEW
        };
        assert_eq!(negotiate(&NEW, &excluding), Ok(vec![A.0, C.0, SINGLE.0]));
        assert_eq!(negotiate(&excluding, &NEW), Ok(vec![A.0, C.0, SINGLE.0]));
        // A group that the source does not know exists as single types there.
        let single = Protocol {
            groups: OLD.groups,
            message_types: &[C],
            ..NEW
        };
        assert_eq!(negotiate(&single, &NEW), Ok(vec![A.0, C.0]));
    }

    #[test]
    fn required_types_must_be_known() {
        let requires = Protocol {
            required_types: &[A, B, SINGLE],
            ..NEW
        };
        let missing = || Err(ReplyError::Missing(vec![B.0, SINGLE.0]));
        assert_eq!(negotiate(&requires, &OLD), missing());
        assert_eq!(negotiate(&OLD, &requires), missing());
        // The destination claims that nothing is missing.
        let (mut reply, _) = OLD.reply(&requires.offer());
        reply.missing_types.clear();
        assert_eq!(
            requires.accept(&reply),
            Err(ReplyError::Missing(vec![B.0, SINGLE.0]))
        );
    }

    #[test]
    fn reply_contains_only_what_was_offered() {
        let (valid, _) = NEW.reply(&NEW.offer());
        let group = |id, revision| MessageGroup { id, revision };
        for (groups, message_types, name) in [
            (vec![group(1, 3)], vec![], "revision 3 of the group 1"),
            (vec![group(1, 0)], vec![], "revision 0 of the group 1"),
            (vec![group(9, 1)], vec![], "revision 1 of the group 9"),
            (vec![], vec![UNKNOWN.0], "the message type 300"),
        ] {
            let mut reply = valid.clone();
            reply.groups.extend(groups);
            reply.message_types.extend(message_types);
            let error = ReplyError::NotOffered(name.into());
            assert_eq!(NEW.accept(&reply), Err(error));
        }
    }

    /// The offer comes from the other node, and can contain anything.
    #[test]
    fn any_offer_gets_a_reply() {
        let offer = ProtocolOffer {
            groups: vec![
                MessageGroup { id: 1, revision: 0 },
                MessageGroup {
                    id: u32::MAX,
                    revision: u32::MAX,
                },
            ],
            message_types: vec![0, u32::MAX, SINGLE.0, SINGLE.0],
            excluded_types: vec![A.0, u32::MAX],
            required_types: vec![u32::MAX],
        };
        let (reply, _) = NEW.reply(&offer);
        assert_eq!(reply.groups, []);
        assert_eq!(reply.message_types, [SINGLE.0]);
        assert_eq!(reply.missing_types, [A.0, u32::MAX]);
    }
}
