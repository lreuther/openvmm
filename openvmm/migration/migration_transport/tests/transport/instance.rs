// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Setup, signals and shutdown of instances.

use crate::support::*;
use futures::FutureExt;
use migration_transport::BlockSize;
use migration_transport::CompressionPolicy;
use migration_transport::FatalError;
use migration_transport::MAX_TRACE_CONTEXT_LEN;
use migration_transport::Protection;
use migration_transport::ProtectionPolicy;
use migration_transport::ProtocolError;
use migration_transport::Role;
use migration_transport::SetupError;
use migration_transport::Signal;
use migration_transport::TransportError;
use migration_transport::TransportInstance;
use migration_transport_loopback::LoopbackBackend;
use migration_transport_loopback::LoopbackConfig;
use migration_transport_loopback::Mutation;
use migration_transport_protocol::MAX_CONTROL_PAYLOAD;
use migration_transport_protocol::capability::Capability;
use migration_transport_protocol::capability::CapabilityId;
use migration_transport_protocol::capability::OfferedCapability;
use migration_transport_protocol::control::ControlMessage;
use migration_transport_protocol::extension::Extension;
use migration_transport_protocol::extension::ExtensionBytes;
use migration_transport_protocol::extension::ExtensionType;
use migration_transport_protocol::header::FrameType;
use pal_async::DefaultDriver;
use pal_async::async_test;
use std::time::Duration;
use test_with_tracing::test;

fn lz4_policy(block_size: u32, required: bool) -> CompressionPolicy {
    CompressionPolicy::Lz4 {
        block_size: BlockSize::new(block_size).unwrap(),
        required,
    }
}

#[async_test]
async fn negotiates_and_shuts_down(driver: DefaultDriver) {
    let loopback = LoopbackConfig {
        connections: 3,
        ..Default::default()
    };
    let (source, destination) = within(&driver, establish(&driver, &loopback)).await;
    for instance in [&source, &destination] {
        let negotiated = instance.negotiated();
        assert_eq!(negotiated.version, 1);
        assert_eq!(negotiated.connections, 3);
        assert_eq!(negotiated.compression, None);
        assert_eq!(negotiated.protection, Protection::None);
    }
    let mut signals = destination.signals();

    // The destination ends when the source does.
    within(&driver, source.shutdown()).await.unwrap();
    assert!(within(&driver, signals.recv()).await.is_none());
    assert!(matches!(
        destination.send_signal(1, &[]),
        Err(TransportError::ChannelClosed)
    ));
    within(&driver, destination.shutdown()).await.unwrap();
}

#[async_test]
async fn compression_needs_the_same_block_size(driver: DefaultDriver) {
    let cases = [
        (lz4_policy(65536, false), lz4_policy(65536, false), Ok(true)),
        (
            lz4_policy(65536, false),
            lz4_policy(16384, false),
            Ok(false),
        ),
        (lz4_policy(65536, true), lz4_policy(16384, false), Err(())),
        (lz4_policy(65536, false), lz4_policy(16384, true), Err(())),
        (lz4_policy(65536, false), CompressionPolicy::Off, Ok(false)),
        (CompressionPolicy::Off, lz4_policy(65536, true), Err(())),
    ];
    for (a, b, expected) in cases {
        let mut source = config(&driver, Role::Source);
        source.compression = a;
        let mut destination = config(&driver, Role::Destination);
        destination.compression = b;
        let pair = LoopbackBackend::pair(&LoopbackConfig::default());
        let results = within(&driver, try_establish(pair, source, destination)).await;
        // Both nodes get the same result.
        for result in [results.0, results.1] {
            match (result, expected) {
                (Ok(instance), Ok(compressed)) => {
                    assert_eq!(instance.negotiated().compression.is_some(), compressed);
                }
                (Err(SetupError::CapabilityMissing(id)), Err(())) => {
                    assert_eq!(id, CapabilityId::COMPRESSION_LZ4);
                }
                (result, _) => panic!("{a:?} {b:?}: {:?}", result.err()),
            }
        }
    }
}

#[async_test]
async fn protection_is_never_weaker_than_required(driver: DefaultDriver) {
    use ProtectionPolicy::*;
    let establish = async |a, b| {
        let mut source = config(&driver, Role::Source);
        source.protection = a;
        let mut destination = config(&driver, Role::Destination);
        destination.protection = b;
        let pair = LoopbackBackend::pair(&LoopbackConfig::default());
        let (a, b) = within(&driver, try_establish(pair, source, destination)).await;
        [a.err().unwrap(), b.err().unwrap()]
    };
    for error in establish(None, SoftwareOrLink).await {
        assert!(matches!(error, SetupError::ProtectionMismatch), "{error:?}");
    }
    // The loopback backend has no link protection.
    for error in establish(SoftwareOrLink, SoftwareOrLink).await {
        assert!(
            matches!(error, SetupError::SoftwareEncryptionUnavailable),
            "{error:?}"
        );
    }
    let [error, _] = establish(Software, Software).await;
    assert!(matches!(error, SetupError::SoftwareEncryptionUnavailable));
}

#[async_test]
async fn rejects_a_peer_of_another_attempt(driver: DefaultDriver) {
    let source = || config(&driver, Role::Source);
    let mut other_id = config(&driver, Role::Destination);
    other_id.instance_id = "other".to_owned();
    for destination in [source(), other_id] {
        let pair = LoopbackBackend::pair(&LoopbackConfig::default());
        let (a, b) = within(&driver, try_establish(pair, source(), destination)).await;
        assert!(matches!(a.err(), Some(SetupError::InstanceMismatch)));
        assert!(matches!(b.err(), Some(SetupError::InstanceMismatch)));
    }
}

#[async_test]
async fn rejects_invalid_configurations(driver: DefaultDriver) {
    let check = async |change: fn(&mut migration_transport::InstanceConfig)| {
        let mut config = config(&driver, Role::Source);
        change(&mut config);
        let (backend, _peer) = LoopbackBackend::with_raw_peer(&LoopbackConfig {
            connections: 2,
            ..Default::default()
        });
        let result = TransportInstance::establish(Box::new(backend), config).await;
        assert!(matches!(result.err(), Some(SetupError::InvalidConfig(_))));
    };
    check(|config| config.instance_id.clear()).await;
    check(|config| config.instance_id = "x".repeat(129)).await;
    check(|config| config.trace_context = Some(vec![0; MAX_TRACE_CONTEXT_LEN + 1])).await;
    check(|config| config.limits.max_connections = 1).await;
    check(|config| config.limits.control_buffers = 0).await;
}

#[async_test]
async fn version_mismatch_reports_both_ranges(driver: DefaultDriver) {
    let (backend, raw) = LoopbackBackend::with_raw_peer(&LoopbackConfig::default());
    let peer = Peer::new(raw);
    peer.send(&ControlMessage::Hello {
        min_version: 7,
        max_version: 9,
        role: migration_transport_protocol::Role::Destination,
        instance_id: INSTANCE_ID,
    });
    let result = within(
        &driver,
        TransportInstance::establish(Box::new(backend), config(&driver, Role::Source)),
    )
    .await;
    let Some(SetupError::VersionMismatch { local, peer: range }) = result.err() else {
        panic!("unexpected result")
    };
    assert_eq!((local, range), ((1, 1), (7, 9)));
    // The peer still gets the frame that it needs to find the same error.
    let frame = within(&driver, peer.receive()).await.unwrap();
    assert_eq!(frame.header.frame_type, FrameType::HELLO);
    assert!(within(&driver, peer.receive()).await.is_none());
}

#[async_test]
async fn negotiates_with_a_newer_peer(driver: DefaultDriver) {
    let mut offered = capabilities(1);
    offered.insert(0, lz4(65536, false));
    let (result, peer) =
        establish_with_peer(&driver, config(&driver, Role::Source), &offered).await;
    assert_eq!(result.unwrap().negotiated().compression, None);
    drop(peer);

    // A different number of connections is an error.
    let (result, _peer) =
        establish_with_peer(&driver, config(&driver, Role::Source), &capabilities(2)).await;
    assert!(matches!(
        result.err(),
        Some(SetupError::CapabilityMissing(CapabilityId::CONNECTIONS))
    ));
}

#[async_test]
async fn trace_contexts_are_exchanged(driver: DefaultDriver) {
    let w3c = b"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_vec();
    let longest = vec![0xa5; MAX_TRACE_CONTEXT_LEN];
    for (a, b) in [(Some(w3c.clone()), None), (Some(longest), Some(vec![]))] {
        let mut source = config(&driver, Role::Source);
        source.trace_context = a.clone();
        let mut destination = config(&driver, Role::Destination);
        destination.trace_context = b.clone();
        let pair = LoopbackBackend::pair(&LoopbackConfig::default());
        let nodes = within(&driver, try_establish(pair, source, destination)).await;
        let nodes = (nodes.0.unwrap(), nodes.1.unwrap());
        assert_eq!(nodes.0.negotiated().peer_trace_context, b);
        assert_eq!(nodes.1.negotiated().peer_trace_context, a);
        shut_down(&driver, nodes).await;
    }

    // The node uses the extension only if both nodes offer the capability.
    for is_offered in [false, true] {
        let mut offered = capabilities(1);
        if is_offered {
            offered.push(OfferedCapability {
                capability: Capability::TraceContext,
                required: false,
            });
            offered.sort_by_key(|offered| offered.capability.id().0);
        }
        let mut extensions = ExtensionBytes::new();
        for (extension_type, data) in [
            (ExtensionType(0x7fff), &b"unknown"[..]),
            (ExtensionType::TRACE_CONTEXT, &w3c),
        ] {
            extensions
                .push(Extension {
                    extension_type,
                    data,
                })
                .unwrap();
        }
        let hello = ControlMessage::Hello {
            min_version: 1,
            max_version: 1,
            role: migration_transport_protocol::Role::Destination,
            instance_id: INSTANCE_ID,
        };
        let mut payload = [0; MAX_CONTROL_PAYLOAD];
        let len = hello.encode(&mut payload).unwrap();
        let (backend, raw) = LoopbackBackend::with_raw_peer(&LoopbackConfig::default());
        let peer = Peer::new(raw);
        peer.send_extended(FrameType::HELLO, &extensions, &payload[..len]);
        peer.send_capabilities(&offered);
        let establish =
            TransportInstance::establish(Box::new(backend), config(&driver, Role::Source));
        let instance = within(&driver, establish).await.unwrap();
        assert_eq!(
            instance.negotiated().peer_trace_context,
            is_offered.then(|| w3c.clone())
        );
    }
}

#[async_test]
async fn silent_peer_causes_a_timeout(driver: DefaultDriver) {
    let (backend, _peer) = LoopbackBackend::with_raw_peer(&LoopbackConfig::default());
    let mut config = config(&driver, Role::Source);
    config.timeouts.negotiation = Duration::from_millis(20);
    let result = within(
        &driver,
        TransportInstance::establish(Box::new(backend), config),
    )
    .await;
    assert!(matches!(result.err(), Some(SetupError::Timeout(_))));
}

#[async_test]
async fn unexpected_frames_fail_the_instance(driver: DefaultDriver) {
    let source = || config(&driver, Role::Source);
    // Before the negotiation is complete.
    for frames in [
        vec![FrameType::CAPABILITIES],
        vec![FrameType::HELLO, FrameType::HELLO],
        vec![FrameType::HELLO, FrameType::GOODBYE],
    ] {
        let (backend, raw) = LoopbackBackend::with_raw_peer(&LoopbackConfig::default());
        let peer = Peer::new(raw);
        for frame in frames {
            match frame {
                FrameType::HELLO => peer.send_hello(),
                FrameType::CAPABILITIES => peer.send_capabilities(&capabilities(1)),
                _ => peer.send(&ControlMessage::Goodbye),
            }
        }
        let establish = TransportInstance::establish(Box::new(backend), source());
        let result = within(&driver, establish).await;
        let Some(SetupError::Failed(error)) = result.err() else {
            panic!("unexpected result")
        };
        assert!(matches!(
            *error,
            FatalError::Protocol(ProtocolError::UnexpectedFrame(_))
        ));
    }

    // Afterwards.
    let (instance, peer) = establish_with_peer(&driver, source(), &capabilities(1)).await;
    let instance = instance.unwrap();
    let mut signals = instance.signals();
    peer.send_hello();
    let Some(Signal::Failed { error }) = within(&driver, signals.recv()).await else {
        panic!("unexpected signal")
    };
    assert!(matches!(
        *error,
        FatalError::Protocol(ProtocolError::UnexpectedFrame(FrameType::HELLO))
    ));
    assert!(matches!(
        within(&driver, instance.shutdown()).await,
        Err(TransportError::Failed(_))
    ));
}

#[async_test]
async fn lost_control_frame_fails_the_instance(driver: DefaultDriver) {
    let (a, b) = LoopbackBackend::pair(&LoopbackConfig::default());
    let faults = a.faults();
    let (source, destination) = within(
        &driver,
        try_establish(
            (a, b),
            config(&driver, Role::Source),
            config(&driver, Role::Destination),
        ),
    )
    .await;
    let (source, destination) = (source.unwrap(), destination.unwrap());
    let mut signals = destination.signals();
    faults.mutate(0, 1, Mutation::Drop);
    for code in 1..=3 {
        source.send_signal(code, b"data").unwrap();
    }
    assert!(matches!(
        within(&driver, signals.recv()).await,
        Some(Signal::Peer { code: 1, .. })
    ));
    let Some(Signal::Failed { error }) = within(&driver, signals.recv()).await else {
        panic!("unexpected signal")
    };
    assert!(matches!(
        *error,
        FatalError::Protocol(ProtocolError::ControlSequence { .. })
    ));
}

#[async_test]
async fn signals_arrive_in_order_in_both_directions(driver: DefaultDriver) {
    let (source, destination) =
        within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    for (from, to) in [(&source, &destination), (&destination, &source)] {
        let mut signals = to.signals();
        for expected in 0..100u32 {
            // The number of queued signals is limited.
            while from.send_signal(expected, &expected.to_le_bytes()).is_err() {
                yield_now().await;
            }
            let Some(Signal::Peer { code, payload }) = within(&driver, signals.recv()).await else {
                panic!("unexpected signal")
            };
            assert_eq!(
                (code, &payload[..]),
                (expected, &expected.to_le_bytes()[..])
            );
        }
        assert!(signals.recv().now_or_never().is_none());
        assert!(matches!(
            from.send_signal(0, &[0; 4096]),
            Err(TransportError::MessageTooLarge { .. })
        ));
    }
}

#[async_test]
async fn queued_signals_are_limited(driver: DefaultDriver) {
    let (source, destination) =
        within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    // Nothing is sent before this test yields.
    let sent = (0..100)
        .take_while(|&code| source.send_signal(code, &[]).is_ok())
        .count();
    assert_eq!(sent, 32);
    let mut signals = destination.signals();
    for _ in 0..sent {
        assert!(within(&driver, signals.recv()).await.is_some());
    }
}

#[async_test]
async fn dropping_an_instance_fails_the_peer(driver: DefaultDriver) {
    let (source, destination) =
        within(&driver, establish(&driver, &LoopbackConfig::default())).await;
    let mut signals = destination.signals();
    drop(source);
    assert!(matches!(
        within(&driver, signals.recv()).await,
        Some(Signal::Failed { .. })
    ));
    assert!(within(&driver, signals.recv()).await.is_none());
}

#[async_test]
async fn shutdown_fails_if_the_peer_does_not_answer(driver: DefaultDriver) {
    let mut config = config(&driver, Role::Source);
    config.timeouts.shutdown = Duration::from_millis(20);
    let (instance, peer) = establish_with_peer(&driver, config, &capabilities(1)).await;
    let Err(TransportError::Failed(error)) = within(&driver, instance.unwrap().shutdown()).await
    else {
        panic!("unexpected result")
    };
    assert!(matches!(*error, FatalError::ShutdownTimeout(_)));
    within(&driver, peer.receive_type(FrameType::GOODBYE)).await;
}

#[async_test]
async fn instance_runs_on_its_own_threads(driver: DefaultDriver) {
    let loopback = LoopbackBackend::pair(&LoopbackConfig {
        connections: 2,
        ..Default::default()
    });
    let mut source = config(&driver, Role::Source);
    let mut destination = config(&driver, Role::Destination);
    source.threading = Default::default();
    destination.threading = Default::default();
    let (source, destination) = within(&driver, try_establish(loopback, source, destination)).await;
    let (source, destination) = (source.unwrap(), destination.unwrap());
    source.send_signal(5, &[]).unwrap();
    assert!(
        within(&driver, destination.signals().recv())
            .await
            .is_some()
    );
    let (a, b) = within(&driver, async {
        futures::join!(source.shutdown(), destination.shutdown())
    })
    .await;
    a.unwrap();
    b.unwrap();
}
