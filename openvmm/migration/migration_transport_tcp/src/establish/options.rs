// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Socket options that limit how much data the kernel holds.

use super::system;
use super::system::Settings;
use migration_transport_defs::tcp::TcpStreamLimits;
use migration_transport_defs::tcp::TcpStreamTerms;
use socket2::Socket;
use std::io;

/// The most data that Linux adds to a connection after its unsent data fell
/// below `TCP_NOTSENT_LOWAT`: one segmentation offload buffer. The kernel limits
/// it to 8 * 65,535 bytes.
const MAX_GSO: u64 = 512 * 1024;

/// Returns the value to pass to the system for a buffer of `size` bytes.
///
/// Linux doubles the requested sizes, to account for its own overhead.
pub fn request(size: u32) -> usize {
    if cfg!(target_os = "linux") {
        size as usize / 2
    } else {
        size as usize
    }
}

/// Applies the limits to a new socket.
///
/// They must be set before the connection is established, so that the peer
/// never learns of a larger receive window. Accepted sockets inherit them from
/// the listening socket.
pub fn configure(socket: &Socket, limits: &TcpStreamLimits) -> io::Result<()> {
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

/// Returns the limits that are in effect for a connected socket.
///
/// A limit is `None` if there is none, or if this function cannot verify it.
pub fn effective_terms(
    socket: &Socket,
    limits: &TcpStreamLimits,
    settings: &dyn Settings,
) -> io::Result<TcpStreamTerms> {
    let automatic = |name| {
        cfg!(target_os = "linux")
            .then(|| system::autotuning_maximum(settings, name))
            .transpose()
    };
    let receive_buffer = match limits.receive_buffer {
        Some(_) => Some(socket.recv_buffer_size()? as u64),
        None => automatic("tcp_rmem")?,
    };
    let send_buffer = match limits.send_buffer {
        Some(_) => Some(socket.send_buffer_size()? as u64),
        None => automatic("tcp_wmem")?,
    };
    let send_backlog = if cfg!(target_os = "linux") {
        // Linux accepts another buffer as long as the limits are not reached.
        let unsent = limits.notsent_lowat.map(u64::from);
        let limit = send_buffer.into_iter().chain(unsent).min();
        limit.map(|limit| limit + segmentation_offload(socket, limits))
    } else {
        send_buffer
    };
    Ok(TcpStreamTerms {
        send_backlog,
        receive_backlog: receive_buffer,
    })
}

/// Returns the maximum size of a segmentation offload buffer.
fn segmentation_offload(socket: &Socket, limits: &TcpStreamLimits) -> u64 {
    #[cfg(target_os = "linux")]
    if let Some(expected) = limits.gso_bytes.map(u64::from) {
        match super::gso::maximum(socket) {
            Ok(actual) if actual <= expected => return expected,
            Ok(actual) => tracing::warn!(
                expected,
                actual,
                "the network device has a larger segmentation offload size"
            ),
            Err(error) => tracing::warn!(
                error = &error as &dyn std::error::Error,
                "could not verify the segmentation offload size"
            ),
        }
    }
    let _ = (socket, limits);
    MAX_GSO
}
