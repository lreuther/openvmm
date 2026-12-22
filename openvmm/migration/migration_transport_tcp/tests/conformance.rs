// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Runs the conformance suite against the TCP backend.

#![forbid(unsafe_code)]

use migration_transport_conformance::BackendPair;
use migration_transport_conformance::PairParams;
use migration_transport_defs::tcp::TcpStreamTerms;
use migration_transport_tcp::TcpBackend;
use pal_async::DefaultDriver;
use std::net::TcpListener;
use std::net::TcpStream;
use test_with_tracing::test;

async fn pair(_driver: DefaultDriver, params: PairParams) -> BackendPair {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (a, b) = (0..params.connections)
        .map(|_| {
            let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            (socket.into(), listener.accept().unwrap().0.into())
        })
        .unzip();
    let terms = TcpStreamTerms {
        send_backlog: None,
        receive_backlog: None,
    };
    let backend = |sockets| Box::new(TcpBackend::new(sockets, terms, params.connection_policy));
    (backend(a), backend(b))
}

migration_transport_conformance::backend_conformance_tests!(pair);
