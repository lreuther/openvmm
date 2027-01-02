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
| [`migration_client`](./migration_client/) | A [sample client](#sample-client) for the API of OpenVMM |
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
    client["migration_client"]
    orchestration["migration_orchestration"]
    harness["migration_transport_harness"]
    providers["migration_transport_providers"]
    conformance["migration_transport_conformance"]
    tcp["migration_transport_tcp"]
    loopback["migration_transport_loopback"]
    core["migration_transport"]
    defs["migration_transport_defs"]
    protocol["migration_transport_protocol"]
    client --> tcp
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
    -p migration_transport_harness -p migration_orchestration \
    -p migration_client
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

## Sample client

`migration_client` moves a VM between two OpenVMM processes. One instance runs on
each node. It shows what a management service has to do:

1. The two instances connect to each other. The source describes the disks of its VM.
2. The destination creates its VM. Both instances establish the connections for
   the migration with `migration_transport_tcp::establish`, and pass them to
   their OpenVMM process.
3. The destination runs the VM as soon as OpenVMM allows it, and reports the
   outcome to the source.
4. The source stops its VM only if the VM is on the destination. It continues the
   VM only if the VM never ran on the destination. Otherwise, it asks the
   operator. See `src/decision.rs`.

If the reply to `RESUME` or `STOP` is lost, the client reads the status, and repeats the
request only if OpenVMM still waits for it. After three requests, or without a status, it
prints what an operator can do, and ends with the exit code 4. It does not stop the VM then,
because the last request can still arrive.

**The connections are neither authenticated nor encrypted.** Use the client only
in a protected network.

This example uses one computer. For two hosts, use the address of the
destination. Start both OpenVMM processes, each in its own terminal:

```bash
openvmm --rpc path=/tmp/a.sock
openvmm --rpc path=/tmp/b.sock
```

Create a VM in the first one, wait for it in the second one, and move it:

```bash
VM="--kernel path/to/vmlinux --initrd path/to/initrd --memory 256"
migration_client create-vm --rpc /tmp/a.sock $VM --serial /tmp/a-com1.sock
migration_client destination --rpc /tmp/b.sock --listen 127.0.0.1:47000 \
    $VM --serial /tmp/b-com1.sock &
migration_client source --rpc /tmp/a.sock --connect 127.0.0.1:47000
```

Add `--disk path/to/disk.img` to `VM` for a VM with a SCSI disk. Both nodes must be able to
open the file. The client of the source reads the properties of the disks, and passes them to
the other client.

On Linux, add `--tap <NAME>` to `VM` for a VMBus network adapter with a TAP device. The
device must exist on both nodes, for example in a bridge with the network adapter of the
host. Each `--tap` adds an adapter. Its ID and MAC address depend only on its position, so
they are equal on both nodes.

Both clients print how long the VM did not run. With the option
`--verify-checksums` of the command `source`, the nodes compare the complete guest
memory before the VM runs on the destination.

The source sends the memory while the VM runs. Other options of the command
`source` define when it stops the VM, for example `--target-ms`, `--max-passes` and
`--not-ready`. If the hypervisor of the source cannot find the memory that the VM
changes, use `--max-passes 0`.

By default, the source creates three TCP connections: one for control messages, and two
for the content of the VM. Options of the command `source` change this:

- `--connections 1` uses one connection for everything.
- `--control-connection shared` uses all connections for the content of the VM.
- `--receive-buffer 4` sets a fixed size of the receive buffers, in MiB. By default,
  Linux adapts the size.

The last two only affect one node. Also add them to the command `destination` if both
nodes must use them.

`--compress` compresses what the nodes send with LZ4. Add it to both commands, `source`
and `destination`, or the migration fails. `--codec-threads` sets the threads of one node
that compress and decompress. Compression helps if the network is slower than these
threads.

`--not-ready post-copy` of the source, together with `--allow-post-copy` of the
destination, runs the VM before all of its memory has arrived. **If a node or the
connection fails before that, the VM is lost.** The source only does this if it has an
advantage, or if you add `--force-post-copy`. The [Guide][lm-guide] explains this mode,
and what a destination on Linux needs for it.

The commands `status`, `cancel` and `finalize` inspect and end a migration by
hand. The exit code tells whether the VM moved, see `migration_client --help`.

The VMM tests in `vmm_tests/vmm_tests/tests/tests/ttrpc/migration.rs` use the
library of the client.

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
- **Windows and macOS.** On Windows, the tests of the transport ran only by hand.
  `control_frames_overtake_bulk_frames` of the TCP backend can fail there under
  load. On macOS, no test ran until now.

[logging]: ../../Guide/src/reference/openvmm/logging.md#metrics
