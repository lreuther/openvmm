# Live Migration

A live migration moves a running VM to another OpenVMM process, usually on
another host.

```admonish warning
Live migration is under development. The protocol between the hosts and the API
can still change without notice.
```

Three components take part on each node:

| Component | Crate | Responsibility |
| --- | --- | --- |
| VM worker | `openvmm_core` | Owns the VM. Stops, saves, restores and runs it |
| Orchestration | `migration_orchestration` | Decides what to transfer and when, and when the other node may run the VM |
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
    Note over S: Stops the VM
    S->>D: Guest memory and state
    S-->>C: OWNERSHIP_TRANSFER_READY
    S->>D: Ready
    D-->>C: OWNERSHIP_TRANSFER_READY
    Note over C: Transfers the ownership<br/>of shared resources
    C->>D: FinalizeMigration(RESUME)
    Note over D: Runs the VM
    S-->>C: TRANSFER_ENDED
    C->>S: FinalizeMigration(STOP)
```

This version stops the VM first, and then transfers everything once. The time
during which the VM does not run therefore grows with the memory size. The clock
of the guest stands still during that time, so the guest should use NTP.

The nodes do not need the client during the transfer. A client that lost its
connection connects again, and continues with the migration ID.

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
