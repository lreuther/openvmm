# Live migration

This directory contains the *orchestration* of a live migration, and the
*transport* that moves guest memory and device state between the two hosts, with
its TCP implementation and the tools to test it. This file is for developers who
change or use the code.

The orchestration decides what to send, when to stop the VM, and how to recover
from a failure. It runs in the VM worker. The transport does not know what it
transfers.

The OpenVMM Guide contains the concepts:

- [Live Migration][lm-guide] describes the complete feature, and the rules for
  error reporting.
- [Live Migration Data Transport][guide] describes the behavior of channels and
  failures, and how to tune a run.

[lm-guide]: ../../Guide/src/reference/architecture/openvmm/live-migration.md
[guide]: ../../Guide/src/reference/architecture/openvmm/migration-transport.md

## Directory layout

| Directory | Content |
| --- | --- |
| [`migration_orchestration`](./migration_orchestration/) | Moves a VM over the transport, on the source and on the destination |
| [`migration_transport`](./migration_transport/) | The core: the API for the orchestration, and the contract for backends |
| [`migration_transport_protocol`](./migration_transport_protocol/) | The wire format, i.e. the layout and the validation of all frames. No I/O and no state |
| [`migration_transport_tcp`](./migration_transport_tcp/) | The TCP backend. Its module `establish` creates the connections in a management process |
| [`migration_transport_defs`](./migration_transport_defs/) | The types with which a management process passes the connections to the process that runs the VM |
| [`migration_transport_providers`](./migration_transport_providers/) | Registers the backends that OpenVMM contains |
| [`migration_transport_loopback`](./migration_transport_loopback/) | A backend in memory for tests. It can inject faults and simulate direct placement of guest memory |
| [`migration_transport_conformance`](./migration_transport_conformance/) | The tests that each backend must pass |
| [`migration_transport_harness`](./migration_transport_harness/) | An application that runs the transport without a VM, to test and measure it |

Each crate has its code in `src/`. Integration tests are in `tests/`, and fuzz
targets are in `fuzz/`. The crate documentation in `src/lib.rs` is the best
starting point.

The dependencies point from the tools to the core:

```mermaid
flowchart TB
    orchestration["migration_orchestration"]
    harness["migration_transport_harness"]
    providers["migration_transport_providers"]
    conformance["migration_transport_conformance"]
    tcp["migration_transport_tcp"]
    loopback["migration_transport_loopback"]
    core["migration_transport"]
    defs["migration_transport_defs"]
    protocol["migration_transport_protocol"]
    orchestration --> core
    harness --> tcp
    harness --> loopback
    providers --> tcp
    tcp --> core
    loopback --> core
    conformance --> core
    core --> defs
    core --> protocol
```

An arrow means "depends on". Direct dependencies that also exist through another
crate, and dependencies of tests, are not shown.

### Inside the core

| Path in `migration_transport/src` | Content |
| --- | --- |
| `instance.rs`, `config.rs`, `message.rs`, `signal.rs`, `error.rs`, `stats.rs` | The public API |
| `channel/` | Channels: opening, sending, receiving, generations and abort |
| `sync/` | State machines for receive windows, acknowledgements and generations. They contain no locks and no I/O, so `loom` can check them |
| `core.rs`, `control.rs`, `negotiation.rs` | The lifecycle of an instance, control frames, and the negotiation |
| `monitor.rs`, `probe.rs`, `delay.rs` | Detection of failures, and the limit for the delay of control frames |
| `codec/` | Compression |
| `backend.rs`, `buffer.rs`, `send_queue.rs`, `registry.rs` | The contract for backends, and what they share |
| `metrics.rs`, `inspection.rs` | Observability |

## Build and test

Run the commands in the root of the repository. The first one runs the unit,
conformance and component tests:

```bash
cargo nextest run --profile agent \
    -p migration_transport -p migration_transport_protocol \
    -p migration_transport_defs -p migration_transport_tcp \
    -p migration_transport_loopback -p migration_transport_providers \
    -p migration_transport_harness -p migration_orchestration
```

`cargo xtask fuzz list` shows the fuzz targets. This command runs one of them for
a minute:

```bash
cargo xtask fuzz run fuzz_migration_transport_core_sync -- -- -max_total_time=60
```

To check a change of the core or of a backend under load, disturb the
connections for some minutes:

```bash
cargo run --release -p migration_transport_harness -- loopback \
    --workload faults --duration 10m --connections 3
```

### Manual tests

These tests need more than one computer, so no automated test covers them:

- **Two hosts.** Transfer guest memory between two hosts, also between Linux and
  Windows, with the commands `listen` and `connect`. The
  [Guide][guide] shows them.
- **Data rate and delay of control frames.** Use the workloads `memory` and
  `latency` on the network of the target environment. A result from one computer
  says nothing about the rate between two hosts.
- **Network failures.** Disconnect a cable, or drop the packets of one
  connection, during a transfer. Both nodes must report the failure. The workload
  `faults` cannot simulate lost packets.

## Responsibilities of the orchestration

The transport cannot check the following rules. A violation can corrupt the
guest memory of the destination, or prolong an outage.

- **Order of repeated transfers.** With direct placement, or if a channel
  delivers messages in any order, an older copy of a page can overwrite a newer
  one. Before the orchestration sends the same page again, it must wait until the
  first transfer is complete. A new generation of the same channel does not wait
  for it.
- **Timeouts.** By default, an instance detects a lost peer after 15 seconds.
  While the VM does not run, use `FailureDetection::BLACKOUT` with its timeouts
  of 5 seconds.
- **Security.** The transport does not encrypt or authenticate connections. The
  environment must protect the network.

## Current gaps

- **Encryption** is not implemented.
- **Metrics are not exported.** The transport emits them only as trace events
  with the target `migration_transport::metrics`. The names of the fields follow
  the convention of the crate `tracing-opentelemetry`, so an exporter needs no
  change of the transport. See [OpenVMM Logging][logging] for how to see the
  events, and for the effect on OpenTelemetry traces.
- **Windows and macOS.** The tests ran only on Linux until now.

[logging]: ../../Guide/src/reference/openvmm/logging.md#metrics
