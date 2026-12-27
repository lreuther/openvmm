// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests with a serial port whose socket OpenVMM creates.
//!
//! The console of all other tests uses the other direction: OpenVMM connects to a socket of the
//! test.

use super::*;
use unix_socket::UnixStream;

const LINE: &str = "second port";

type Client = PolledSocket<UnixStream>;

fn second_port(_: &Path) -> anyhow::Result<Devices> {
    Ok(Devices {
        second_port: true,
        ..Default::default()
    })
}

impl Node {
    /// The socket that OpenVMM creates on this node.
    pub(super) fn second_port(&self) -> PathBuf {
        self.endpoint.rpc.with_extension("com2")
    }
}

impl Lab {
    /// Connects to the second port, and waits until the guest answers.
    pub(super) async fn read_second_port(&self, node: &Node) -> anyhow::Result<Client> {
        let client = self
            .poll("the second port", || {
                Ok(UnixStream::connect(node.second_port()).ok())
            })
            .await?;
        let mut client = PolledSocket::new(&self.driver, client)?;
        let read = async {
            let mut text = String::new();
            while !text.contains(LINE) {
                let mut data = [0; 100];
                let len = client.read(&mut data).await?;
                anyhow::ensure!(len != 0, "the connection ends after {text:?}");
                text += str::from_utf8(&data[..len])?;
            }
            Ok(())
        };
        let mut limit = mesh::CancelContext::new().with_timeout(STEP_TIMEOUT);
        limit.until_cancelled(read).await??;
        Ok(client)
    }
}

/// Waits until OpenVMM has closed the connection.
async fn connection_ends(mut client: Client) -> anyhow::Result<()> {
    let mut data = Vec::new();
    let mut limit = mesh::CancelContext::new().with_timeout(STEP_TIMEOUT);
    limit
        .until_cancelled(client.read_to_end(&mut data))
        .await??;
    Ok(())
}

lab_test!(
    migration_serial_port,
    Protocol::Grpc,
    MULTI_PROCESS,
    "devices",
    second_port
);
/// The client connects to each node on which the VM runs.
async fn migration_serial_port(mut lab: Lab) -> anyhow::Result<()> {
    // The guest waits until somebody is connected.
    lab.source.console.command("second-port")?;
    let client = lab.read_second_port(&lab.source).await?;
    let relay = lab.start_stalled(Timeouts::default()).await?;
    assert!(UnixStream::connect(lab.destination.second_port()).is_err());
    relay.proceed();
    lab.destination.vmm.finalize(ID, Action::Resume).await?;
    lab.source
        .vmm
        .events_until(ID, Event::TransferEnded)
        .await?;
    lab.source.vmm.finalize(ID, Action::Stop).await?;
    // The source does not use its socket any more.
    connection_ends(client).await?;
    assert!(UnixStream::connect(lab.source.second_port()).is_err());
    let _client = lab.read_second_port(&lab.destination).await?;
    lab.check_moved().await?;

    // Nobody can create this socket. The VM does not need it.
    lab.swap();
    let _ = std::fs::remove_file(lab.destination.second_port());
    std::fs::create_dir(lab.destination.second_port())?;
    lab.move_as("back").await?;
    lab.wait_for_ticks(&lab.destination, 10).await?;
    lab.quit().await
}

lab_test!(
    migration_serial_port_returns,
    Protocol::Grpc,
    MULTI_PROCESS,
    "devices",
    second_port
);
/// The source creates its socket again.
async fn migration_serial_port_returns(lab: Lab) -> anyhow::Result<()> {
    lab.source.console.command("second-port")?;
    let client = lab.read_second_port(&lab.source).await?;
    let relay = lab.start_stalled(Timeouts::default()).await?;
    lab.destination.terminate_worker()?;
    relay.proceed();
    lab.return_to_source().await?;
    lab.check_stayed().await?;
    connection_ends(client).await?;
    let _client = lab.read_second_port(&lab.source).await?;
    lab.quit().await
}
