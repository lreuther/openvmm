// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Command line of the component test application for the live migration data
//! transport.

#![forbid(unsafe_code)]

use clap::Parser;
use migration_transport_harness::BackendKind;
use migration_transport_harness::FaultOptions;
use migration_transport_harness::TransportOptions;
use migration_transport_harness::WorkloadKind;
use migration_transport_harness::WorkloadOptions;
use pal_async::DefaultPool;
use serde::Serialize;
use std::fmt::Display;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tracing_subscriber::EnvFilter;

/// Runs the live migration data transport outside of a VM
#[derive(Parser)]
enum Cli {
    /// Run both nodes in this process
    Loopback {
        /// How to connect the nodes
        #[clap(long, value_enum, default_value = "tcp")]
        backend: BackendKind,
        #[clap(flatten)]
        transport: TransportOptions,
        #[clap(flatten)]
        workload: WorkloadOptions,
        #[clap(flatten)]
        faults: FaultOptions,
        #[clap(flatten)]
        output: Output,
    },
    /// Run the destination in another process on this computer
    Local {
        #[clap(flatten)]
        transport: TransportOptions,
        #[clap(flatten)]
        workload: WorkloadOptions,
        #[clap(flatten)]
        faults: FaultOptions,
        #[clap(flatten)]
        output: Output,
    },
    /// Run the destination
    Listen {
        /// The address to listen on
        #[clap(long)]
        bind: SocketAddr,
        /// Wait for other sources after the first one
        #[clap(long)]
        repeat: bool,
        #[clap(flatten)]
        transport: TransportOptions,
    },
    /// Run the source
    Connect {
        /// The address of the destination
        #[clap(long)]
        addr: SocketAddr,
        #[clap(flatten)]
        transport: TransportOptions,
        #[clap(flatten)]
        workload: WorkloadOptions,
        #[clap(flatten)]
        output: Output,
    },
}

#[derive(clap::Args)]
struct Output {
    /// Write the result to a file, or to the standard output with "-"
    #[clap(long, value_name = "FILE")]
    json: Option<PathBuf>,
}

impl Output {
    fn write(&self, report: &(impl Serialize + Display)) -> anyhow::Result<()> {
        let json = serde_json::to_string_pretty(report)?;
        match &self.json {
            Some(path) if path.as_os_str() == "-" => println!("{json}"),
            Some(path) => {
                fs_err::write(path, json + "\n")?;
                print!("{report}");
            }
            None => print!("{report}"),
        }
        Ok(())
    }
}

fn main() -> anyhow::Result<()> {
    let filter = EnvFilter::try_from_env("OPENVMM_LOG").unwrap_or_else(|_| "warn".into());
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .init();
    migration_transport_harness::run_local_destination()?;
    let cli = Cli::parse();
    DefaultPool::run_with(async |driver| match cli {
        Cli::Loopback {
            backend,
            transport,
            workload,
            faults,
            output,
        } => {
            if workload.workload == WorkloadKind::Faults {
                let report = migration_transport_harness::run_loopback_faults(
                    driver, backend, &transport, &workload, &faults,
                )
                .await?;
                return output.write(&report);
            }
            let report = migration_transport_harness::run_loopback(
                Arc::new(driver),
                backend,
                &transport,
                &workload,
            )
            .await?;
            output.write(&report)
        }
        Cli::Local {
            transport,
            workload,
            faults,
            output,
        } => {
            if workload.workload == WorkloadKind::Faults {
                let report = migration_transport_harness::run_local_faults(
                    driver, None, &transport, &workload, &faults,
                )
                .await?;
                return output.write(&report);
            }
            let report = migration_transport_harness::run_local(
                Arc::new(driver),
                None,
                &transport,
                &workload,
            )
            .await?;
            output.write(&report)
        }
        Cli::Listen {
            bind,
            repeat,
            transport,
        } => {
            let listening = |address| {
                println!("listening on {address}");
                // The standard output can be a pipe.
                let _ = std::io::stdout().flush();
            };
            let runs = (!repeat).then_some(1);
            migration_transport_harness::run_listener(
                Arc::new(driver),
                bind,
                &transport,
                runs,
                listening,
            )
            .await?;
            Ok(())
        }
        Cli::Connect {
            addr,
            transport,
            workload,
            output,
        } => {
            let report =
                migration_transport_harness::run_connector(&driver, addr, &transport, &workload)
                    .await?;
            output.write(&report)
        }
    })
}
