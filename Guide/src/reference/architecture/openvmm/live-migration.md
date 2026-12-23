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
