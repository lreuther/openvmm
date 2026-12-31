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
| Boot | Linux direct boot, or UEFI. The variables of UEFI can be in a VMGS file, which both nodes share, or which OpenVMM [copies](#vmgs-files) |
| Memory | Fixed size, without a backing file or a NUMA configuration |
| Disks | SCSI disks, and `virtio-blk` with a PCIe port: raw files, VHD1 files with a fixed size, block devices, and physical disks. A disk must not support persistent reservations |
| Network adapters | VMBus adapters, and `virtio-net` with a PCIe port. On Linux also `virtio-net` without a PCIe port. The backend is a persistent TAP device or a port of a Hyper-V switch |
| Serial ports | COM ports on a local socket or a named pipe |
| Other devices | The built-in devices, the guest watchdog, and PCIe ports and switches without an IOMMU |
| Hosts | x86-64, Windows or Linux. Both nodes need the same hypervisor and the same build of OpenVMM |

OpenVMM rejects everything else with the reason `UNSUPPORTED_VM`, and names each
unsupported setting. This includes isolation, NVMe, a TPM, file shares, and the user-mode
network.

OpenVMM must be able to open each file and each network device by its name. A disk or a TAP
device that the client has opened and passed to OpenVMM cannot move.

Both nodes compare the hardware of the VM while it still runs: its state units, disks,
network adapters, PCIe topology, MMIO addresses, SMBIOS strings, and type of boot. An attempt
with a difference ends with `INCOMPATIBLE`, and names it.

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

### Changes of a running VM

**Only what the VM has when the attempt starts matters.** A change that failed, or that a later
one reverted, has no effect. The destination needs the current configuration, so call `CreateVM`
there with all devices that were added to the source.

| Added to the running VM | Can move |
| --- | --- |
| SCSI disk or VMBus adapter, with `ModifyResource` | Yes |
| `virtio-blk` or `virtio-net`, with `AddPcieDevice` on a port without ACPI hotplug | Yes |
| Any other device, with `AddPcieDevice` or `AddVpciDevice` | No. The VM can migrate again after the removal of the device |

An attempt cannot start before all changes have ended. Otherwise, `StartMigration` fails with
`CHANGE_PENDING`, and names the calls. This can also be a call whose caller does not wait any
more. The devices cannot change during an attempt.

On the destination, the VM has all devices from its creation. `RemovePcieDevice` only removes
devices that were added later, so it cannot remove a moved PCIe device there.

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
    loop Until the rest is small, or for max_passes
        S->>D: Changed guest memory
    end
    Note over S: Stops the VM,<br/>and saves its state
    par
        S->>D: Rest of the guest memory, and state
    and
        S-->>C: OWNERSHIP_TRANSFER_READY
        S->>D: Ready
        D-->>C: OWNERSHIP_TRANSFER_READY
        Note over C: Can change what belongs to<br/>a node, such as network routes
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

The source gives up the VM as soon as its state is saved and it has closed all
[external resources](#external-resources). The transfer of the memory can still be in
progress then. The client can therefore reconfigure what belongs to a node, such as network
routes, while the memory moves. It can also send `RESUME` earlier. The destination runs the
VM when it has received everything, and the source has given up the VM.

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

### External resources

Only one node can use a disk, a VMGS file, a network device, or a serial port at a time.
OpenVMM moves them with the VM. The devices do not notice this.

```mermaid
sequenceDiagram
    participant S as Source
    participant R as Disk
    participant D as Destination
    Note over S: Stops the VM, and waits<br/>for its last requests
    S->>R: Writes cached data, and closes the disk
    S->>D: Ready, with what the source has left
    Note over D: The client sends RESUME
    D->>R: Opens the disk, and compares it
    Note over D: Runs the VM
```

**What you must prepare:**

| Resource | Preparation |
| --- | --- |
| Disk | Put it on storage that both hosts can access. The path can be different on each node. Read the properties of all disks from the source with `PropertiesVM`, and pass them to `CreateVM` of the destination. The destination needs them to describe the disks before it can open them |
| VMGS file | Put it on storage that both hosts can access, or let OpenVMM [copy it](#vmgs-files) |
| TAP device | Create a persistent one on each host, and connect it to the network. A device that is not persistent would disappear when OpenVMM closes it |
| Switch port | Create one on each host. OpenVMM uses the one of the destination only after `RESUME`, so an error in its ID appears late |
| Serial port | Nothing. The client of the console must connect again on the destination. To lose no output, set `connect`, and wait for the connection of OpenVMM |

**The adapters keep their MAC addresses.** The client passes the same address to `CreateVM` on
both nodes. Both nodes compare it, and the attempt ends with `INCOMPATIBLE` if it differs.

**A destination opens nothing before `RESUME`,** except for its own TAP devices. It reads
their properties when the VM is created, and closes them again. It never formats or empties a
file, so `create_size_bytes` is not allowed.

**The storage must show a change of one host immediately on the other one.** OpenVMM writes all
cached data before it closes a disk. The operating system of the destination must not have
older data in its cache. OpenVMM opens a file only after the source has closed it, which is
sufficient for NFS with its default settings. SMB and cluster file systems are not tested yet.

```admonish warning
Only use `exclusive_lock` if the storage supports file locks, and always use it if it does.
Without a lock, nothing prevents that two VMs use the same disk, which destroys its content.
OpenVMM always locks a VMGS file if the file system supports this. It only writes a warning
otherwise. If the server of a network file system does not answer, the VM cannot use the file.
```

**Each resource is checked** when a node opens it: the size of a disk, the content of a VMGS
file, and the properties of a network device. If a check fails, `RESUME` fails with
`RESOURCE_UNAVAILABLE`, and names the resource.

**If the VM returns to the source,** the source opens all resources again before the VM
continues. `recovery` in the status of the source shows the result:

| `recovery.state` | Meaning | Action |
| --- | --- | --- |
| `RECOVERED` | The VM is in the state from before the migration | None |
| `RETRYABLE` | A resource cannot be opened again. The VM is stopped, and the source waits for `FinalizeMigration` | Repair the resource, and send `RESUME` again |
| `UNUSABLE` | A device or the processors do not start again, or the VM worker terminated. The VM is lost | Boot the VM again |

`recovery.error` names the parts of the latest failure. `error` still contains why the
migration ended. `CancelMigration` fails on the source if the transfer is cancelled, but the VM
does not continue.

**The network learns the new location of the VM** after the VM runs. OpenVMM sends five RARP
requests with the address of each adapter in the first 350 ms. Without them, the switches would
continue to send packets to the source until the guest sends something.

**A serial port never stops a migration.** If it cannot be opened, the VM continues without it,
and the log contains a warning.

**An attempt starts when the current requests to the disks have ended.** From then on, OpenVMM
tracks each request, so that it can close the disks later. If a request needs longer than the
step timeout, the attempt ends with `RESOURCE_UNAVAILABLE` while the VM runs.

**Before the VM stops,** the devices finish their requests to the disks: a disk controller or a
`virtio-blk` queue only starts 4 requests at the same time. The guest can be slower for this
time, which is a few hundred milliseconds in most cases, and 10 seconds at most.

#### VMGS files

`storage` in `VmgsConfig` tells OpenVMM where the nodes find the VMGS file. Both nodes must use
the same value.

| Value | Meaning |
| --- | --- |
| `STORAGE_SHARED` (default) | Both nodes can open the file. It moves as a disk |
| `STORAGE_LOCAL` | Each node has its own file. OpenVMM copies the content together with the state of the devices |

With `STORAGE_LOCAL`:

1. Set the path of the destination in its `CreateVM`. The file must not exist, because
   OpenVMM never overwrites one. OpenVMM creates it.
2. Migrate the VM. If the VM never ran on the destination, OpenVMM deletes the new file together
   with the VM. The file is gone when `FinalizeMigration` or `TeardownVM` returns.
3. **After the VM runs on the destination, delete the file of the source.** It is outdated, and
   OpenVMM does not delete it. If it still exists when the VM returns to this host, `CreateVM`
   fails.

The VM is stopped while OpenVMM copies the file, so it can have 64 MiB at most. OpenVMM does not
send the parts that contain only zeros. The types of both files can be different, for example a
`.vmgs` file and a raw file.

```admonish warning
If the OpenVMM process of the destination ends unexpectedly before the VM has arrived, the new
file remains. Delete it before the next attempt.
```

### Memory passes

The source sends the guest memory in several passes while the VM runs. The first
pass contains all memory, and each other one what changed since the last. After a
pass, the source estimates how long the transfer of the rest would take. It
continues until one of these is true:

- The estimate reaches the target. The source stops the VM.
- The last pass is done. Then the policy decides whether the source stops the VM anyway,
  ends the attempt with `NOT_CONVERGED`, or uses [post-copy](#post-copy).

A VM that changes its memory as fast as the source can send it uses all passes.

The client sets the policy in `readiness` of the source:

| Field | Default | Effect |
| --- | --- | --- |
| `target_transfer_ms` | 200 | The time for the rest of the memory. The blackout is longer, because it also contains the state of the VM |
| `max_passes` | 10 | The largest number of passes. 0 stops the VM before its memory is sent |
| `not_ready_action` | `START_BLACKOUT` | What happens if the target is not reached after the last pass. `ABORT` continues the VM on the source. `POST_COPY` runs the VM on the destination before all of its memory has arrived |
| `max_transfer_ms` | No limit | If the rest needs longer than this after the last pass, the attempt ends in any case. With `POST_COPY`, this only includes the memory that the destination needs before the VM can run |
| `max_post_copy_ms` | No limit | Only for `POST_COPY`. If memory would be missing on the destination for longer than this, the attempt ends |
| `force_post_copy` | `false` | Only for `POST_COPY`. Always use [post-copy](#post-copy), also if the target is reached or if this has no advantage |
| `blackout_warning_ms` | 8000 | A longer [blackout](#blackout-time) causes a warning in the log of both nodes. No other effect |

The passes have no time limit. A client that does not want to wait longer calls
`CancelMigration`, and the VM continues on the source.

`memory_walkers` is the number of threads that find and send the memory. The
default is 4. More threads can use a faster network, but need more processors.

The source needs a hypervisor that finds the memory that the VM changes. OpenVMM
itself records what its devices write.

| Hypervisor | Requirement | What to expect |
| --- | --- | --- |
| KVM | Linux 5.7 or later, but see the warning below | The search for changes hardly depends on the memory size |
| MSHV | An x86-64 host whose kernel has the ioctl `MSHV_GET_GPAP_RANGE_ACCESS` | The search depends on the memory that the VM accesses. **Only tested on nested hosts:** OpenVMM logs a warning for each migration. Compare the checksums, or do not use passes. Some kernels lose writes of the guest if the host pages out its memory, also without a migration |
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

### Post-copy

Some VMs change their memory faster than the network can transfer it. The passes then
never reach the target, and the blackout is long. With *post-copy*, the VM runs on the
destination before all of its memory has arrived. The blackout stays short, but a failure
can lose the VM.

```admonish danger title="A failure during post-copy loses the VM"
While memory is missing, each node has a part of the VM: the destination has the current
state, and the source has the missing memory. If a host, an OpenVMM process, or the
connection fails in this time, **no node can continue the VM**. You must boot it again.
Its disks are then in the same state as after a power failure.

Without post-copy, the failure of one host never loses the VM.
```

```mermaid
sequenceDiagram
    participant S as Source
    participant D as Destination
    S->>D: Passes over the memory
    Note over S: The last pass is done.<br/>Stops the VM
    S->>D: Changed memory that the restore needs,<br/>and a list of all other changed pages
    S->>D: State
    Note over D: Runs the VM
    par In the background
        S->>D: Missing pages
    and The VM accesses a missing page
        Note over D: The access waits
        D->>S: Request
        S->>D: Page
    end
    Note over D: No page is missing
    D->>S: The memory is complete
```

The destination only starts the VM after it has the state, and the memory that the devices
use for their restore. An access to another missing page waits. The destination requests
this page, and the page overtakes the others.

**OpenVMM only uses post-copy if it has an advantage:** the last pass is done before the
target, and the blackout becomes shorter. Otherwise, the migration has a normal blackout,
without the risk. For example, post-copy does not help if the last search for changes
needs longer than the transfer of the rest.

To use post-copy:

1. Check `migration.post_copy` of `CapabilitiesVM` on the host of the destination.
2. Set `allow_post_copy` in the options of the destination. Otherwise, an attempt with
   post-copy fails with `INCOMPATIBLE`.
3. Set `not_ready_action` of the source to `POST_COPY`, and `max_passes` to 1 or more.
   A small number starts the VM on the destination earlier, but with more missing memory.
4. Limit the time of the risk with `max_post_copy_ms` if you need this. It is an estimate
   before the VM stops. Nothing ends the transfer after the VM runs on the destination.
5. Set `force_post_copy` if the source must always use post-copy, for example in a test.
   The VM is then at risk even without an advantage. `max_transfer_ms` and
   `max_post_copy_ms` still apply, also if the target is reached. OpenVMM never uses
   post-copy for a paused VM, because its memory does not change.

| Part | Requirement |
| --- | --- |
| Hypervisor | KVM or WHP, on x86-64 |
| Destination on Linux | Linux 6.6 or later, and [access to `/dev/userfaultfd`](#access-to-devuserfaultfd) |
| Memory | Shared memory without huge pages, and not populated in advance. Memory of `CreateVM` has these properties by default |
| Checks | `verify_memory_checksums` is off. It needs the complete memory in the blackout |

**While the phase is `POST_COPY`:**

- **Do not end the OpenVMM process of the source,** and do not use `Quit` there. It has a
  part of the VM. OpenVMM cannot prevent this. It only rejects `TeardownVM` on the source,
  from the ownership transfer until the last page has arrived. If `TeardownVM` succeeds
  earlier, the VM never runs on the destination. If the VM worker does not answer within
  10 seconds, `TeardownVM` fails, too.
- `CancelMigration` and `FinalizeMigration` fail on both nodes.
- `RESUME` on the destination has not returned yet, although the VM runs. It returns when
  the memory is complete. Use the event `BLACKOUT_ENDED` to find out when the VM runs.
- A reset or a shutdown by the guest takes effect when the memory is complete.
- `post_copy` in the status shows how much memory was missing, how much is still missing,
  and how many pages the VM or a device had to wait for.
- If the VM or a device waits for a page for more than a second, the destination writes a
  warning to its log. At the end, the message `all missing pages have arrived` contains
  how long the accesses waited.

The end of the transfer follows after the end of the blackout: `POST_COPY_STARTED`,
`BLACKOUT_ENDED`, `TRANSFER_ENDED`. Without post-copy, `TRANSFER_ENDED` precedes
`BLACKOUT_ENDED`.

If the VM is lost, the nodes report `PAGES_LOST`, and `RESUME` fails on both of them. **The
destination decides:** if only the source reports `PAGES_LOST`, the connection can have
failed directly after the last page, and the VM still runs on the destination.

If the connection fails before the source learns that the VM runs, the source reports
`CONNECTION_LOST`, and still accepts `RESUME`. As for each failure, only use it
[with proof](#rules-for-clients) that the VM never ran on the destination.

#### Access to /dev/userfaultfd

On Linux, the destination uses `/dev/userfaultfd` to let accesses to missing memory wait,
including the ones of the kernel. By default, only `root` can open this device. This rule
gives access to the group `kvm`, which can already use `/dev/kvm`:

```bash
echo 'KERNEL=="userfaultfd", GROUP="kvm", MODE="0660"' |
    sudo tee /etc/udev/rules.d/60-openvmm-userfaultfd.rules
sudo udevadm control --reload
sudo udevadm trigger --name-match=userfaultfd
```

```admonish warning
A process with this access can stop a thread of the kernel at a chosen time. This makes it
easier to use other defects of the kernel for an attack. Only give the access to users
that run OpenVMM as the destination of a migration with post-copy.
```

The main process of OpenVMM opens the device for an attempt that allows post-copy, and
passes it to the VM worker. The worker closes it before it receives the first message of
the source.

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
3. With [post-copy](#post-copy), look at `requested_pages_in_blackout` in the status of
   the destination. If it is not 0, a device had to wait for memory that the source did
   not know of. The log of the destination contains the addresses in the message `the
   restore waited for memory`.

## Time limits

| Wait | Limit |
| --- | --- |
| Until both nodes are ready to transfer the VM | `setup_ms` |
| For any sign of the other node | `peer_ms` |
| For one step of the other node | `step_ms` |
| Before the blackout: for the current requests to the disks, and the preparation of a device | `step_ms` or less |
| In the blackout: for the stop, the save, the restore, and the start of a device, and for the release and the opening of a resource | None |
| For the decision of the client | None |

An operation without a limit ends before the attempt does. Otherwise, nobody would know
whether it had an effect, for example whether a disk is still open. If it needs longer than
`step_ms` or 5 seconds, the log contains the warning `an operation needs much time` with the
operation, the device or the resource, and the elapsed time. The warnings repeat in growing
intervals, and `a slow operation has ended` follows at the end.

The only exception is a destination that has failed: after `step_ms`, or after 5 seconds for
the stop of a device, it reports [what it could not close](#process-modes).

**Decide yourself how long you wait.** `CancelMigration` ends the transfer. If an operation of the
source only waits for the current requests to a disk, the VM continues at once. Otherwise, the
attempt ends after the operation. The other node can end the transfer after its `step_ms`.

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
   - The status of the destination, or the details of a failed `RESUME`, show
     `vm_execution = NEVER_RAN`.
4. **Check that the destination does not use the disks.** `unresolved_resources` in its
   status must be empty. Each entry is a resource that the destination can still use, or
   that it still opens. Repeat the call until the list is empty. If this takes too long,
   prevent the access at the storage before you resume the source.

```admonish danger
OpenVMM cannot enforce the last three rules. A client that resumes both nodes runs
the VM twice, which corrupts everything that the VM shares, such as its storage. A disk with
`exclusive_lock` is protected: the second VM cannot open it.

The source rejects `RESUME` after it has reported `PEER_BLACKOUT_ENDED`. Do not rely on this:
the message can be late, or get lost with the connection. The source accepting `RESUME` is
never a proof.
```

`vm_execution` shows whether the processors ran on a node:

| Value | Meaning | Resume the source? |
| --- | --- | --- |
| `MAY_START` | Not yet. They can still start | No |
| `NEVER_RAN` | They did not run, and cannot start any more | Yes |
| `RAN` | They ran | No |
| `UNKNOWN` | They were allowed to run, and the VM worker terminated | No |
| No value, or no answer | Not known | No |

After the transfer, the client acts like this:

| Destination | Source | Client |
| --- | --- | --- |
| Accepts `RESUME` | Waits, or its worker terminated | `RESUME` on the destination, then `STOP` on the source |
| Failed | Continued the VM | Nothing |
| Did not run the VM | Waits | `RESUME` on the source |
| `RESUME` failed with `PAGES_LOST` | Waits | `STOP` on the source, then boot the VM again |
| `RESUME` failed, `vm_execution` is `RAN` or `UNKNOWN` | Waits | `STOP` on both nodes, then boot the VM again |

The decision depends only on `allowed_actions`, `vm_execution`, and
`unresolved_resources` in the status, not on the result or the error. A source can report
a failure although the destination has everything, if only the last confirmation was lost.
`CancelMigration` and `STOP` on the destination fail with `RELEASE_FAILED` while a resource
is not resolved.

## Process modes

| Mode | The VM worker crashes | The VM worker hangs |
| --- | --- | --- |
| `--rpc` | The RPC server ends, too. Treat it like a lost node | `STOP` fails after 2 minutes. End the process |
| `--rpc --multi-process` | The client receives the end of the migration | OpenVMM ends the worker process, and `STOP` succeeds |

Use `--multi-process` in production.

**After a failure, the destination stops the VM and closes its resources.** Accesses to
memory that will never arrive fail, so that no device waits for them. If a device or a
resource does not end, the destination reports the failure and lists what is left in
`unresolved_resources`. The VM worker then has 30 seconds to end. Afterwards:

- With `--multi-process`, OpenVMM ends the worker process. The list is empty when the
  process has ended.
- With `--rpc`, only the end of the OpenVMM process closes everything. `worker_state` is
  `UNKNOWN`, and the process is not usable any more.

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
| `PAGES_LOST` | Why the missing memory cannot arrive, for example the lost connection with its error |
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
