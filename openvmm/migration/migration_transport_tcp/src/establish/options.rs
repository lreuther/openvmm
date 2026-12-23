// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Socket options that limit how much data the kernel holds.

use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_defs::tcp::TcpStreamTerms;
use socket2::Socket;
use std::io;

/// The most data that Linux adds to a connection after its unsent data fell
/// below `TCP_NOTSENT_LOWAT`: one segmentation offload buffer. The kernel limits
/// it to 8 * 65,535 bytes.
const MAX_GSO: u64 = 512 * 1024;

/// Applies the limits to a new socket.
///
/// They must be set before the connection is established, so that the peer
/// never learns of a larger receive window. Accepted sockets inherit them from
/// the listening socket.
pub fn configure(socket: &Socket, limits: &TcpStreamLimits) -> io::Result<()> {
    // Linux doubles the requested sizes, to account for its own overhead.
    let request = |size: u32| {
        if cfg!(target_os = "linux") {
            size as usize / 2
        } else {
            size as usize
        }
    };
    if let Some(size) = limits.receive_buffer {
        socket.set_recv_buffer_size(request(size))?;
    }
    if let Some(size) = limits.send_buffer {
        socket.set_send_buffer_size(request(size))?;
    }
    #[cfg(target_os = "linux")]
    if let Some(size) = limits.notsent_lowat {
        socket.set_tcp_notsent_lowat(size)?;
    }
    Ok(())
}

/// Returns the limits that are in effect for a configured socket.
pub fn effective_terms(socket: &Socket, limits: &TcpStreamLimits) -> io::Result<TcpStreamTerms> {
    let send_buffer = match limits.send_buffer {
        Some(_) => Some(socket.send_buffer_size()? as u64),
        None => None,
    };
    let unsent = limits
        .notsent_lowat
        .filter(|_| cfg!(target_os = "linux"))
        .map(|lowat| u64::from(lowat) + MAX_GSO);
    let receive_backlog = match limits.receive_buffer {
        Some(_) => Some(socket.recv_buffer_size()? as u64),
        None => None,
    };
    Ok(TcpStreamTerms {
        send_backlog: send_buffer.into_iter().chain(unsent).min(),
        receive_backlog,
    })
}
