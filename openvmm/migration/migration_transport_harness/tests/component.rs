// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs short scenarios of each workload.

#![forbid(unsafe_code)]

use migration_transport_harness::BackendKind;
use migration_transport_harness::ByteSize;
use migration_transport_harness::FaultKind;
use migration_transport_harness::FaultReport;
use migration_transport_harness::Fill;
use migration_transport_harness::RunReport;
use migration_transport_harness::TransportOptions;
use migration_transport_harness::WorkloadKind;
use migration_transport_harness::WorkloadOptions;
use migration_transport_harness::run_connector;
use migration_transport_harness::run_listener;
use migration_transport_harness::run_local;
use migration_transport_harness::run_loopback;
use pal_async::DefaultDriver;
use pal_async::async_test;
use std::net::Ipv4Addr;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use test_with_tracing::test;

const MIB: u64 = 1024 * 1024;

fn memory(size: u64) -> WorkloadOptions {
    WorkloadOptions {
        size: ByteSize(size),
        message_size: ByteSize(MIB),
        window: 4,
        ..Default::default()
    }
}

fn connections(connections: u32) -> TransportOptions {
    TransportOptions {
        connections,
        ..Default::default()
    }
}

/// Checks the counts. The harness itself has compared the content.
fn check(report: &RunReport) {
    let size = report.workload.size.0 * u64::from(report.workload.passes);
    assert_eq!(report.source.data_bytes, size);
    assert_eq!(report.destination.data_bytes, size);
    assert_eq!(report.source.messages, report.destination.messages);
    assert!(report.goodput_gbps > 0.0);
}

#[async_test]
async fn memory_over_tcp(driver: DefaultDriver) {
    let workload = WorkloadOptions {
        passes: 2,
        ..memory(32 * MIB)
    };
    let driver = Arc::new(driver);
    let report = run_loopback(driver, BackendKind::Tcp, &connections(1), &workload)
        .await
        .unwrap();
    assert!(report.verified);
    check(&report);
}

#[async_test]
async fn scattered_memory_over_several_channels_and_connections(driver: DefaultDriver) {
    let workload = WorkloadOptions {
        range_size: Some(ByteSize(4096)),
        channels: 3,
        writers: 2,
        fill: Fill::Random,
        ..memory(33 * MIB + 4096)
    };
    let transport = TransportOptions {
        dedicated_control: true,
        ..connections(3)
    };
    let driver = Arc::new(driver);
    for backend in [BackendKind::Tcp, BackendKind::Memory] {
        let report = run_loopback(driver.clone(), backend, &transport, &workload)
            .await
            .unwrap();
        assert!(report.verified);
        check(&report);
    }
}

#[async_test]
async fn compressed_memory(driver: DefaultDriver) {
    let transport = TransportOptions {
        compress: true,
        ..connections(2)
    };
    let driver = Arc::new(driver);
    for range_size in [None, Some(ByteSize(4096))] {
        let workload = WorkloadOptions {
            range_size,
            ..memory(32 * MIB)
        };
        let report = run_loopback(driver.clone(), BackendKind::Tcp, &transport, &workload)
            .await
            .unwrap();
        assert!(report.verified);
        check(&report);
        let compression = report.source.transport.compression.unwrap();
        assert!(compression.content_bytes >= report.source.data_bytes);
        assert!(compression.encoded_bytes < compression.content_bytes);
        let connections = &report.source.transport.connections;
        let sent: u64 = connections.iter().map(|c| c.bytes_sent).sum();
        assert!(sent < report.source.data_bytes);
    }
}

/// Control frames and requests are measured under load.
#[async_test]
async fn latency_under_load(driver: DefaultDriver) {
    let workload = WorkloadOptions {
        workload: WorkloadKind::Latency,
        ..memory(64 * MIB)
    };
    let transport = TransportOptions {
        probe_interval_ms: 1,
        control_delay_limit: Some(ByteSize(16 * MIB)),
        // Without a fixed size, the bound depends on the settings of the system.
        receive_buffer: Some(ByteSize(4 * MIB)),
        // Every computer is faster than that.
        service_rate_mbps: Some(10),
        ..connections(2)
    };
    let report = run_loopback(Arc::new(driver), BackendKind::Tcp, &transport, &workload)
        .await
        .unwrap();
    check(&report);
    let latency = report.latency.unwrap();
    assert!(latency.idle.count > 0 && latency.loaded.count > 0);
    let source = &report.source.transport;
    assert!(source.control_round_trips.count > 0);
    assert!(source.outbound_delay_bound.unwrap() <= 16 * MIB);
    let sent: u64 = source.connections.iter().map(|c| c.bytes_sent).sum();
    assert!(sent > report.source.data_bytes);

    // No computer is that fast.
    let transport = TransportOptions {
        service_rate_mbps: Some(1_000_000_000_000),
        ..transport
    };
    let (_thread, driver) = pal_async::DefaultPool::spawn_on_thread("test");
    let result = run_loopback(Arc::new(driver), BackendKind::Tcp, &transport, &workload).await;
    let error = format!("{:#}", result.err().unwrap());
    assert!(error.contains("exceeded the bounds"), "{error}");
}

#[async_test]
async fn state_of_many_units(driver: DefaultDriver) {
    let workload = WorkloadOptions {
        workload: WorkloadKind::State,
        passes: 2,
        ..Default::default()
    };
    let driver = Arc::new(driver);
    for backend in [BackendKind::Tcp, BackendKind::Memory] {
        let report = run_loopback(driver.clone(), backend, &connections(2), &workload)
            .await
            .unwrap();
        assert_eq!(report.source.times["state of a unit"].count, 2 * 42);
        assert_eq!(report.source.messages, report.destination.messages);
        assert_eq!(report.source.data_bytes, report.destination.data_bytes);
        assert!(report.source.data_bytes > 4 * MIB);
    }
}

#[async_test]
async fn destination_requests_memory(driver: DefaultDriver) {
    let workload = WorkloadOptions {
        workload: WorkloadKind::Pull,
        message_size: ByteSize(64 * 1024),
        range_size: Some(ByteSize(4096)),
        ..memory(32 * MIB)
    };
    let driver = Arc::new(driver);
    for backend in [BackendKind::Tcp, BackendKind::Memory] {
        let report = run_loopback(driver.clone(), backend, &connections(2), &workload)
            .await
            .unwrap();
        assert!(report.verified);
        check(&report);
        let times = &report.destination.times["answers to requests for memory"];
        assert_eq!(times.count, report.source.messages);
    }
}

/// The destination checks that no state arrives before its guest memory.
#[async_test]
async fn generations_under_load(driver: DefaultDriver) {
    let workload = WorkloadOptions {
        workload: WorkloadKind::Generations,
        generations: 30,
        ..memory(32 * MIB)
    };
    let driver = Arc::new(driver);
    for backend in [BackendKind::Tcp, BackendKind::Memory] {
        let report = run_loopback(driver.clone(), backend, &connections(3), &workload)
            .await
            .unwrap();
        assert!(report.verified);
        assert_eq!(report.source.times["start of a generation"].count, 30);
        assert_eq!(report.source.messages, report.destination.messages);
        assert!(report.source.data_bytes >= 32 * MIB);
    }
}

/// Runs the workload "faults" in its own process, because it checks that the
/// process leaks no resources.
fn run_faults(args: &str) -> FaultReport {
    let output = Command::new(env!("CARGO_BIN_EXE_migration_transport_harness"))
        .args(args.split(' '))
        .args(["--workload", "faults", "--json", "-"])
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{args}: {error}");
    let report: FaultReport = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        report.resources.is_some(),
        cfg!(any(target_os = "linux", windows))
    );
    report
}

#[test]
fn faults_are_detected() {
    let faults = "connection-loss,stalled-connection,stalled-peer";
    for backend in ["tcp", "memory"] {
        let report = run_faults(&format!(
            "loopback --backend {backend} --connections 3 --passes 6 --faults {faults}"
        ));
        assert_eq!(report.rounds.values().sum::<u64>(), 6);
        // Both nodes detect a fault, unless it had no effect.
        let detections = report.detection.values().map(|times| times.count);
        assert_eq!(detections.sum::<u64>(), 2 * (6 - report.unused_connections));
    }
}

/// An abort must not cause a failure, even if the computer is slow.
#[test]
fn aborts_are_no_failures() {
    let timeouts = "--ping-interval-ms 1000 --liveness-ms 15000 --progress-ms 15000";
    for backend in ["tcp --compress", "memory"] {
        let report = run_faults(&format!(
            "loopback --backend {backend} --connections 2 --passes 10 --faults abort {timeouts}"
        ));
        assert_eq!(report.rounds[&FaultKind::Abort], 10);
    }
}

#[test]
fn terminated_process_is_detected() {
    let report = run_faults("local --connections 2 --passes 6");
    assert_eq!(report.detection[&FaultKind::PeerTermination].count, 6);
}

/// The destination is another process, which gets its sockets through mesh.
#[async_test]
async fn memory_between_two_processes(driver: DefaultDriver) {
    let program = Path::new(env!("CARGO_BIN_EXE_migration_transport_harness"));
    let workload = memory(32 * MIB);
    let report = run_local(Arc::new(driver), Some(program), &connections(2), &workload)
        .await
        .unwrap();
    assert!(report.verified);
    assert!(!report.shared_process);
    check(&report);
}

#[async_test]
async fn memory_between_a_listener_and_a_connector(driver: DefaultDriver) {
    let address = (Ipv4Addr::LOCALHOST, 0).into();
    let transport = connections(2);
    let (send, recv) = mesh::oneshot();
    let listener = run_listener(
        Arc::new(driver.clone()),
        address,
        &transport,
        Some(2),
        |address| send.send(address),
    );
    let connector = async {
        let address = recv.await.unwrap();
        let first = run_connector(&driver, address, &transport, &memory(16 * MIB)).await?;
        let workload = WorkloadOptions {
            discard: true,
            ..memory(16 * MIB)
        };
        let second = run_connector(&driver, address, &transport, &workload).await?;
        anyhow::Ok((first, second))
    };
    let (reports, (first, second)) = futures::try_join!(listener, connector).unwrap();
    assert_eq!(reports.len(), 2);
    assert!(first.verified && !second.verified);
    check(&first);
    check(&second);

    // Another program reads the result.
    let json = serde_json::to_string(&first).unwrap();
    let parsed: RunReport = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed.workload, first.workload);
    assert_eq!(
        parsed.source.usage.is_some(),
        cfg!(any(target_os = "linux", windows))
    );
}
