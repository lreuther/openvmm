# Live Migration

A live migration moves a running VM to another OpenVMM process, usually on
another host.

```admonish warning
Live migration is under development. The protocol between the hosts and the API
can still change without notice.
```

These components take part on each node:

| Component | Crate | Responsibility |
| --- | --- | --- |
| VM worker | `openvmm_core` | Owns the VM. Stops, saves, restores and runs it |
| Orchestration | `migration_orchestration` | Decides what to transfer and when, and when the other node may run the VM |
| Change tracking | `membacking`, `virt` | Finds the guest memory that changed: writes of the VM with the hypervisor, and writes of OpenVMM with a log |
| Transport | `migration_transport` | Moves guest memory and state. See [Live Migration Data Transport](./migration-transport.md) |

## VMs that can migrate

| Setting | Supported |
| --- | --- |
| Boot | Linux direct boot |
| Memory | Fixed size, without a backing file or a NUMA configuration |
| Devices | The built-in devices, and COM ports on a local socket |
| Hosts | x86-64, Windows or Linux. Both nodes need the same hypervisor and the same build of OpenVMM |

OpenVMM rejects everything else with the reason `UNSUPPORTED_VM`, and names each
unsupported setting. This includes disks, network adapters, PCIe and isolation.
A VM whose devices or memory size changed after its creation cannot migrate
either.

Each node also checks the VM that exists, and not only its configuration. All
components must be on a list, because the migration has to know who writes the
guest memory. For example, the memory of a VM that `RestoreVM` created is in a
file, so this VM cannot migrate. If you add a device to OpenVMM, a test fails
until you add the device to the list of allowed or of rejected components in
`migration_orchestration/src/allow_list.rs`.

```admonish warning
The nodes do not compare the features of their processors. If they differ, the
guest can crash after the migration.
```

## How a migration works

A *client*, for example a management service, controls both nodes with the
[gRPC or ttrpc API](../../openvmm/management/grpc.md#live-migration). It
establishes the TCP connections between the nodes, and passes the sockets to
OpenVMM.

```mermaid
sequenceDiagram
    participant S as Source
    participant C as Client
    participant D as Destination
    C->>D: CreateVM(migration_destination)
    C->>D: StartMigration(destination, sockets)
    C->>S: StartMigration(source, sockets)
    loop Until the rest is small, or a limit is reached
        S->>D: Changed guest memory
    end
    Note over S: Stops the VM,<br/>and saves its state
    par
        S->>D: Rest of the guest memory, and state
    and
        S-->>C: OWNERSHIP_TRANSFER_READY
        S->>D: Ready
        D-->>C: OWNERSHIP_TRANSFER_READY
        Note over C: Transfers the ownership<br/>of shared resources
        C->>D: FinalizeMigration(RESUME)
    end
    Note over D: Restores and runs the VM
    D->>S: The VM runs
    S-->>C: PEER_BLACKOUT_ENDED
    D-->>C: The VM runs
    C->>S: FinalizeMigration(STOP)
```

The source sends the memory [while the VM runs](#memory-passes), and stops the VM
only for the rest. The clock of the guest stands still while the VM does not run,
so the guest should use NTP.

The source gives up the VM as soon as its state is saved and its devices do not
use any external resource. The transfer of the memory can still be in progress
then. The client can therefore transfer the ownership of shared resources, such
as storage, while the memory moves. It can also send `RESUME` earlier. The
destination runs the VM when it has received everything, and the source has given
up the VM.

The nodes do not need the client during the transfer. A client that lost its
connection connects again, and continues with the migration ID.

### State units

Each state unit of the VM, such as a device or the partition, moves
independently. The orchestration has a task and a channel for each unit. The
source stops a unit after all units that depend on it, and saves the state of all
units in parallel after the last one has stopped. The destination restores and
starts a unit after the units that it depends on. A unit that needs a long time
therefore delays only the units that depend on it.

If the migration fails before the source has given up the VM, each unit undoes
its own steps, and the VM continues on the source.

### Memory passes

The source sends the guest memory in several passes while the VM runs. The first
pass contains all memory, and each other one what changed since the last. After a
pass, the source estimates how long the transfer of the rest would take. It
continues until one of these is true:

- The estimate reaches the target. The source stops the VM.
- A limit is reached: the number of passes, the time, or three passes in a row
  that did not make the rest at least 10% smaller. Then the policy decides whether
  the source stops the VM anyway, or ends the attempt with `NOT_CONVERGED`.

The client sets the policy in `readiness` of the source:

| Field | Default | Effect |
| --- | --- | --- |
| `target_transfer_ms` | 200 | The time for the rest of the memory. The blackout is longer, because it also contains the state of the VM |
| `max_passes` | 10 | The largest number of passes. 0 stops the VM before its memory is sent |
| `max_brownout_ms` | No limit | The time for all passes together |
| `not_ready_action` | `START_BLACKOUT` | What happens if a limit is reached before the target. `ABORT` continues the VM on the source |
| `max_transfer_ms` | No limit | If a limit is reached, and the rest needs longer than this, the attempt ends in any case |
| `blackout_warning_ms` | 8000 | A longer [blackout](#blackout-time) causes a warning in the log of both nodes. No other effect |

`memory_walkers` is the number of threads that find and send the memory. The
default is 4. More threads can use a faster network, but need more processors.

The source needs a hypervisor that finds the memory that the VM changes. OpenVMM
itself records what its devices write.

| Hypervisor | Requirement | What to expect |
| --- | --- | --- |
| KVM | Linux 5.7 or later, but see the warning below | The search for changes hardly depends on the memory size |
| WHP | A version of Windows with the dirty page tracking | Each search reads the state of all memory. The last one is a part of the blackout: about 100 ms for 32 GiB with four threads. Use it for VMs with up to 64 GiB |

```admonish warning title="Linux 6.12 to 7.1 on Intel processors"
These kernels have a defect: KVM can forget that the guest wrote a page. The memory of
the guest is then wrong after the migration. OpenVMM only notices this with
`verify_memory_checksums`. The defect can only affect OpenVMM if a debugger
single-steps the VM during the migration, or if KVM cannot emulate an instruction. Do
not debug a VM during a migration, or use a kernel with
[the fix](https://github.com/torvalds/linux/commit/0ffedf43910e).

The first versions with the fix are 6.12.96, 6.18.39, 7.1.4, and 7.2. Distributions can
have it in other versions, so OpenVMM does not check the version. The defect only
affects processors with a page modification log (PML).
```

`CapabilitiesVM` shows in `memory_passes` whether the host can do this. Otherwise,
OpenVMM rejects each attempt with passes, because it would have to stop the VM for
a long time without asking. The client then must set `max_passes` to 0.

If the VM continues on the source, OpenVMM ends the search for changes while the VM
runs. The attempt ends only then, so `ENDED` can follow seconds after
`BLACKOUT_ENDED`.

To find out why an attempt does not reach the target, search the log of the source
for `memory pass done`. Each message contains what the pass sent, what is left, the
estimated time, and in `refresh` how long the search for changes took. The message
`the memory is complete` contains the same for the blackout. The node
`vm/migration/memory` shows the state during the migration.

## Blackout time

The *blackout time* is how long no virtual processor could run: from the stop on
the source to the start on the destination. The status of both nodes contains it
in `blackout_time`.

The clocks of two hosts are different. The destination compares them during the
setup, and reports the largest possible error of this comparison as
`uncertainty_us`. The clocks can drift apart afterwards, which is not included. No
decision depends on the time.

After a blackout that was longer than `blackout_warning_ms`, both nodes write the
warning `the VM did not run for a long time` to their logs. It names the operations of
this node that define the blackout. The default is 8 seconds, because the TCP
connections of the guest can break after about this time.

If the blackout takes longer than you expect:

1. Search the log of each node for `the source has released the VM` and `the VM
   runs on this node`. These messages contain the operations that define the
   blackout, with their duration.
2. Inspect the node `vm/migration` of OpenVMM during the migration. It shows what
   each state unit does or waits for, and when each operation started and ended.

## Checks of the memory

| Option | Default | Effect |
| --- | --- | --- |
| `verify_received_pages` of the destination | On | Fails if a page of the guest memory never arrived |
| `verify_memory_checksums` of the source | Off | Fails if the memory of both nodes is different before the VM runs. Reads the complete memory during the blackout |

Use the checksums to test a new device: if it writes guest memory after it has
stopped, the migration fails, and the error contains the range.

## Rules for clients

After the connection between the nodes is lost, one node cannot know what happens
on the other one. OpenVMM reports reliable facts, and the client decides.

1. **Until the source reports `OWNERSHIP_TRANSFER_READY`, it continues the VM by
   itself** after a failure or a cancellation. Afterwards, it only waits for
   `FinalizeMigration`.
2. **Resume the destination first.** Stop the source only after this succeeded,
   and after the transfer has ended on the source. Until then, the source is the
   way back.
3. **Resume the source only with proof** that the VM never ran on the
   destination, and cannot start there any more. Each of these is a proof:
   - The client never sent `RESUME` to the destination, and will not send it.
   - `RESUME` failed there, and the status shows `vm_has_run = false`.
   - `CancelMigration` or `STOP` succeeded there, and the status shows
     `vm_has_run = false`.

```admonish danger
OpenVMM cannot enforce the last two rules. A client that resumes both nodes runs
the VM twice, which corrupts everything that the VM shares, such as its storage.
```

After the transfer, the client acts like this:

| Destination | Source | Client |
| --- | --- | --- |
| Accepts `RESUME` | Waits, or its worker terminated | `RESUME` on the destination, then `STOP` on the source |
| Failed | Continued the VM | Nothing |
| Did not run the VM | Waits | `RESUME` on the source |
| `RESUME` failed, `vm_has_run = true` | Waits | `STOP` on both nodes, then boot the VM again |

The decision depends only on `allowed_actions` and `vm_has_run` in the status, not
on the result or the error. A source can report a failure although the
destination has everything, if only the last confirmation was lost.

## Process modes

| Mode | The VM worker crashes | The VM worker hangs |
| --- | --- | --- |
| `--rpc` | The RPC server ends, too. Treat it like a lost node | `STOP` fails after 2 minutes. End the process |
| `--rpc --multi-process` | The client receives the end of the migration | OpenVMM ends the worker process, and `STOP` succeeds |

Use `--multi-process` in production.

OpenVMM asks the worker process to end. A process that is completely blocked
cannot react, so `STOP` fails after 2.5 minutes. Then end OpenVMM and the worker
process. On Windows, the worker process ends together with OpenVMM or earlier. On
Linux, it can remain.

If a client stops the VM during a migration, OpenVMM first tells the other node
the reason. This delays the stop by up to 5 seconds if the other node does not
react.

## Security

The connections are neither encrypted nor authenticated. The client must
authenticate the other node before it passes the sockets, and must protect the
network. A malicious source controls the memory and the state of the VM.

Access to the management endpoint includes access to the guest memory, because
`StartMigration` can send it to another computer.

## Try it

The sample client `migration_client` moves a VM between two OpenVMM processes. See
[`openvmm/migration/README.md`](https://github.com/microsoft/openvmm/blob/main/openvmm/migration/README.md).

## Error reporting

Each error of a live migration names its exact cause. A person who sees only the
error of one node must be able to tell what failed, where, and why. This applies
to rejected calls, failed attempts, and failed actions, and to each new feature
of the live migration.

All errors use the type `MigrationError`. It is a part of the migration status,
and of the `details` of the RPC status when a call fails.

### Rules

1. **Give each kind of failure its own reason.** Do not reuse a reason for a
   different kind of failure. Never report `UNSPECIFIED`. Report `INTERNAL` only
   for errors in OpenVMM, not for anything that a client, a guest, a device, or
   the network can cause.
2. **Do not rely on the code of the RPC status.** gRPC defines only a few codes,
   such as `INVALID_ARGUMENT` and `FAILED_PRECONDITION`. They are categories. The
   reason is in the details.
3. **Name the part that failed** in an item: the state unit, the field of the
   request, the socket, the connection, or the step.
4. **Report all parts that failed**, not only the first one.
5. **Give the values.** An item about a value contains the expected and the
   actual one. An item about a timeout contains the step and the limit.
6. **Keep all causes of an error**, and the error code of the operating system.
   Use `MigrationErrorItem::from_error`. The format `{:#}` shows the causes only
   for errors of `anyhow`.
7. **Tell who caused the end.** `CANCELLED` contains the node and the call.
   `GUEST_INITIATED` contains what the guest did, for example a reset or a
   shutdown.
8. **Report the same error on both nodes.** The node that detects the error sends
   the details to the other one before it ends the transfer.
9. **Keep the type of an error between processes.** Do not convert it to text,
   or to a `RemoteError`.
10. **Do not lose details silently.** If a limit applies, report how many items
    are missing.
11. **Do not include guest data or secrets.** Addresses, sizes, and the names of
    settings are fine. The content of the guest memory and of the saved state is
    not.
12. **Do not trust the errors of the other node.** Limit their size, and do not
    interpret their texts.

### What each error must contain

| Reason | Details |
|---|---|
| `INCOMPATIBLE` | Each difference, with the values of both nodes |
| `SAVE_FAILED`, `RESTORE_FAILED` | Each state unit that failed, with its error |
| `GUEST_INITIATED` | The guest event. For a crash, the virtual processor |
| `CONNECTION_LOST` | The connection, and the error of the operating system or the exceeded limit |
| `SETUP_TIMEOUT`, `PEER_TIMEOUT` | The step, and the limit |
| `PROTOCOL_VIOLATION` | The channel, and the violated rule with its values |
| `CANCELLED` | The node, and the call on this node |
| `WORKER_TERMINATED`, `WORKER_NOT_STOPPED` | The process, and its error or the exceeded limits |
| `RELEASE_FAILED`, `RESOURCE_UNAVAILABLE` | Each external resource, with its error |
| `NOT_CONVERGED` | The limit that was reached, the number of passes, the memory that is left, and the estimated time for it |
| `UNSUPPORTED_VM`, `INVALID_VALUE`, `MISSING_FIELD` | Each setting or field, with its path in the request |
| `SOCKET_NOT_USABLE` | Each socket, with its error |

The comments in `vmservice.proto` describe all reasons.

### Adding a reason

1. Add the value and its description to `MigrationErrorReason` in
   `vmservice.proto`. Describe what the items contain.
2. Add the same value to `MigrationErrorReason` in `openvmm_defs`. A unit test
   compares both.
3. Map it to a code of the RPC status. The mapping has no default, so the build
   fails until this is done.
4. Add a test that causes the error, and checks the reason and the items on both
   nodes.
5. Add the reason to the table above if its details are not obvious.
