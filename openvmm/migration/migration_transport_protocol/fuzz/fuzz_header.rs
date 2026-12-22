// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![cfg_attr(all(target_os = "linux", target_env = "gnu"), no_main)]
#![expect(missing_docs)]

use arbitrary::Arbitrary;
use migration_transport_protocol::block::BlockSize;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::extension::Extensions;
use migration_transport_protocol::header::FRAME_HEADER_SIZE;
use migration_transport_protocol::header::FrameHeader;
use migration_transport_protocol::header::FrameKind;
use migration_transport_protocol::header::HeaderContext;
use xtask_fuzz::fuzz_target;
use zerocopy::FromBytes;

#[derive(Debug, Arbitrary)]
struct Input<'a> {
    connection: u8,
    compression: bool,
    header: [u8; FRAME_HEADER_SIZE],
    extensions: &'a [u8],
}

fn do_fuzz(input: Input<'_>) {
    let header = FrameHeader::read_from_bytes(&input.header).unwrap();
    let context = HeaderContext {
        connection: input.connection.into(),
        compression: input.compression.then_some(BlockSize::DEFAULT),
    };
    if let Ok(kind) = header.validate(&context) {
        // Receivers rely on these properties.
        assert_eq!(kind == FrameKind::Control, header.channel_id.get() == 0);
        assert!(kind != FrameKind::Control || input.connection == 0);
        assert!(!header.flags().compressed() || input.compression);
        assert!(ExtensionBytes::for_receive(header.ext_words).is_ok());
    }

    if let Ok(extensions) = Extensions::parse(input.extensions) {
        let mut encoded = ExtensionBytes::new();
        for extension in extensions.iter() {
            encoded.push(extension).unwrap();
        }
        assert_eq!(encoded.as_bytes(), input.extensions);
    }
}

fuzz_target!(|input: Input<'_>| {
    xtask_fuzz::init_tracing_if_repro();
    do_fuzz(input)
});
