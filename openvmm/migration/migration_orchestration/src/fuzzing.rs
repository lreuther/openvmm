// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Gives a fuzzer access to the parsers of the messages.

use crate::protocol::ControlMessage;
use crate::protocol::GuestMemoryPages;
use crate::protocol::MEMORY_CHUNK;
use crate::protocol::MemoryChecksum;
use crate::protocol::MemoryContent;
use crate::protocol::MessageType;
use crate::protocol::PageRange;
use crate::protocol::decode_memory;
use crate::protocol::decode_request;
use crate::protocol::decode_state;
use crate::protocol::encode_header;
use crate::protocol::encode_map_block;
use crate::protocol::encode_request;

/// Returns a message that lists the missing pages of a block. The values do not have to
/// match.
pub fn missing_pages(block: u64, pages: u32, ranges: u32, content: &[u8]) -> Vec<u8> {
    let mut data = crate::protocol::encode_map_header(block, pages, ranges);
    data.extend(content);
    data
}

/// Returns a message with guest memory, or a request for it. The ranges consist of the
/// first page and the number of pages, and do not have to be valid.
pub fn pages(ranges: &[(u64, u64)], content: Option<&[u8]>) -> Vec<u8> {
    let kind = match content {
        Some(_) => MessageType::GUEST_MEMORY_PAGES,
        None => MessageType::PAGE_REQUEST,
    };
    let ranges = ranges.iter();
    let ranges = ranges.map(|&(first, count)| PageRange { first, count });
    // Both messages have the same header.
    let header = GuestMemoryPages {
        ranges: ranges.collect(),
    };
    let mut data = encode_header(kind, header);
    data.extend(content.unwrap_or_default());
    data
}

/// Decodes `data` as a message of each channel, and checks what the receivers rely on.
pub fn decode(data: &[u8]) {
    if let Ok(message) = ControlMessage::decode(data) {
        let encoded = message.encode();
        let again = ControlMessage::decode(&encoded).expect("the message is valid");
        assert_eq!(again.encode(), encoded);
    }
    match decode_memory(data) {
        Ok(MemoryContent::Pages(parts)) => {
            assert!(!parts.is_empty());
            for (range, content) in parts {
                assert!(!range.is_empty());
                assert_eq!(range.len(), content.len() as u64);
            }
        }
        Ok(MemoryContent::Checksums(checksums)) => {
            for MemoryChecksum { range, ignored, .. } in checksums {
                assert!(!range.is_empty() && range.len() <= MEMORY_CHUNK);
                for bytes in ignored {
                    assert!(bytes.start >= range.start() && bytes.end <= range.end());
                }
            }
        }
        Ok(MemoryContent::MissingPages(block, pages)) => {
            assert!(!pages.is_empty());
            let data = encode_map_block(block, &pages);
            let Ok(MemoryContent::MissingPages(again, listed)) = decode_memory(&data) else {
                panic!("the list is valid");
            };
            assert!(again == block && listed.runs().eq(pages.runs()));
        }
        Ok(MemoryContent::MapComplete(_)) | Err(_) => {}
    }
    if let Ok(ranges) = decode_request(data) {
        assert!(!ranges.is_empty() && ranges.iter().all(|range| !range.is_empty()));
        assert_eq!(decode_request(&encode_request(&ranges)).unwrap(), ranges);
    }
    let _ = decode_state(data);
}
