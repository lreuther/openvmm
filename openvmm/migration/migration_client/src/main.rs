// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Command line of the sample client for live migration.

#![forbid(unsafe_code)]

use clap::Parser;
use migration_client::Cli;
use pal_async::DefaultPool;
use std::io::Write;
use std::process::ExitCode;
use tracing_subscriber::EnvFilter;

fn main() -> ExitCode {
    let filter = EnvFilter::try_from_env("OPENVMM_LOG").unwrap_or_else(|_| "warn".into());
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .init();
    let cli = Cli::parse();
    let print = |text: &str| {
        println!("{text}");
        // The standard output can be a pipe.
        let _ = std::io::stdout().flush();
    };
    let result =
        DefaultPool::run_with(async |driver| migration_client::run(&driver, cli, &print).await);
    match result {
        Ok(verdict) => ExitCode::from(verdict.exit_code()),
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::FAILURE
        }
    }
}
