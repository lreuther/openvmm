// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![cfg_attr(all(target_os = "linux", target_env = "gnu"), no_main)]
#![expect(missing_docs)]

use arbitrary::Arbitrary;
use migration_transport_protocol::MAX_CONTROL_PAYLOAD;
use migration_transport_protocol::capability::OfferedCapability;
use migration_transport_protocol::capability::encode_capabilities;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::header::FrameType;
use xtask_fuzz::fuzz_target;

#[derive(Debug, Arbitrary)]
struct Input<'a> {
    frame_type: u8,
    payload: &'a [u8],
}

fn do_fuzz(input: Input<'_>) {
    let Ok(message) = ControlMessage::parse(FrameType(input.frame_type), input.payload) else {
        return;
    };
    assert_eq!(message.frame_type().0, input.frame_type);

    // Each accepted payload has exactly one encoding.
    let mut buffer = [0xcc; MAX_CONTROL_PAYLOAD];
    let len = message.encode(&mut buffer).unwrap();
    assert_eq!(&buffer[..len], input.payload);

    if let ControlMessage::Capabilities(capabilities) = message {
        let known: Option<Vec<_>> = capabilities
            .iter()
            .map(|entry| {
                Some(OfferedCapability {
                    capability: entry.capability?,
                    required: entry.required,
                })
            })
            .collect();
        if let Some(known) = known {
            let len = encode_capabilities(&known, &mut buffer).unwrap();
            assert_eq!(&buffer[..len], input.payload);
        }
    }
}

fuzz_target!(|input: Input<'_>| {
    xtask_fuzz::init_tracing_if_repro();
    do_fuzz(input)
});
