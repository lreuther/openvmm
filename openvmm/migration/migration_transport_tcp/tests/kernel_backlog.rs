// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Checks the assumption about the kernel that the control delay bound needs.

#![cfg(target_os = "linux")]
// UNSAFETY: Calling an ioctl that no safe API offers.
#![expect(unsafe_code)]

use migration_transport_defs::tcp::ConnectionToken;
use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_tcp::establish::MigrationListener;
use migration_transport_tcp::establish::connect_instance;
use pal_async::DefaultDriver;
use pal_async::async_test;
use socket2::Socket;
use std::io::ErrorKind;
use std::io::Read;
use std::io::Write;
use std::net::Ipv4Addr;
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use test_with_tracing::test;

/// Returns the number of bytes that the kernel has not sent yet.
fn unsent(socket: &Socket) -> u64 {
    let mut value: libc::c_int = 0;
    // SAFETY: calling as documented, with a pointer to a `c_int`.
    let result = unsafe { libc::ioctl(socket.as_raw_fd(), libc::SIOCOUTQNSD, &mut value) };
    assert_eq!(result, 0);
    value as u64
}

/// However much a writer offers, the unsent data never exceeds the term that
/// the establishment function reports.
#[async_test]
async fn unsent_data_stays_below_the_reported_limit(driver: DefaultDriver) {
    let limits = TcpStreamLimits {
        // The small window keeps data in the sending kernel.
        receive_buffer: Some(256 * 1024),
        ..Default::default()
    };
    let token = ConnectionToken([1; 16]);
    let address = (Ipv4Addr::LOCALHOST, 0).into();
    let listener = MigrationListener::bind(Arc::new(driver.clone()), address, &limits).unwrap();
    let (source, destination) = futures::try_join!(
        connect_instance(&driver, listener.local_addr(), token, 1, &limits),
        listener.accept_instance(token, 1),
    )
    .unwrap();
    let limit = source.terms.send_backlog.unwrap();
    let [mut sender] = <[_; 1]>::try_from(source.sockets).unwrap();
    let [mut receiver] = <[_; 1]>::try_from(destination.sockets).unwrap();
    let reader = std::thread::spawn(move || {
        let mut buf = vec![0; 1024 * 1024];
        while receiver.read(&mut buf).unwrap() != 0 {
            std::thread::sleep(Duration::from_micros(200));
        }
    });

    sender.set_nonblocking(true).unwrap();
    let content = vec![0; 4 * 1024 * 1024];
    let mut maximum = 0;
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(1) {
        // The kernel accepts more only when the unsent data is below its limit,
        // but this loop does not wait for that.
        match sender.write(&content) {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Err(error) => panic!("{error}"),
        }
        maximum = maximum.max(unsent(&sender));
    }
    drop(sender);
    reader.join().unwrap();
    assert!(
        maximum <= limit,
        "{maximum} bytes, but the limit is {limit}"
    );
    // The test did fill the socket.
    assert!(
        maximum >= u64::from(limits.notsent_lowat.unwrap()),
        "{maximum}"
    );
}
