# Live Migration Data Transport

The live migration data transport moves guest memory and device state between
two hosts. It is a library, and it does not decide what to send or when to
switch the VM to the other host. The orchestration does that, see
[Live Migration](./live-migration.md).

```admonish warning
The transport is under development. The protocol between the hosts can still
change without notice.
```

## Structure

Two nodes run one *transport instance* each: the *source*, which the VM leaves,
and the *destination*. An instance has three layers.

```mermaid
flowchart TB
    user["User of the transport"]
    subgraph instance["Transport instance"]
        core["Core: channels, receive windows,<br/>acknowledgements, control frames"]
        backend["Backend: transfers frames"]
    end
    peer["Peer"]
    user -->|"messages"| core
    core -->|"frames"| backend
    backend <-->|"connections"| peer
```

- The **core** implements the behavior that users see. It is the same for all
  backends.
- A **backend** transfers frames over connections. The TCP backend is the only
  one for use between hosts. A backend for tests connects two instances in one
  process.
- A **backend provider** creates backends. A binary contains the providers that
  it links, and the configuration of the environment decides which of them a
  migration can use.

The crates are in `openvmm/migration/`:

| Crate | Purpose |
| --- | --- |
| `migration_transport` | Core, API for users, and contract for backends |
| `migration_transport_protocol` | Format of the data between the nodes |
| `migration_transport_tcp` | TCP backend, and functions that establish its connections |
| `migration_transport_defs` | Types for the process that establishes the connections |
| `migration_transport_providers` | Registers the providers that OpenVMM contains |
| `migration_transport_loopback` | Backend for tests, with fault injection |
| `migration_transport_conformance` | Tests that every backend must pass |
| `migration_transport_harness` | Application that runs the transport without a VM |

## Channels and messages

Users send messages over *channels*. Both nodes open a channel with the same
key, in any order.

- The two directions of a channel are independent. Each one has a *receive
  window*: a fixed number of buffers of a fixed size. A node sends a message
  only when the peer has a free buffer for it, so a slow receiver stops its own
  channel but no other one.
- The receiver settles each message after it processed the content. The sender
  can wait for that. A message that was only received does not count as
  processed.
- A channel is not tied to a connection. Its messages use all connections and
  can arrive in a different order. A receiver can ask for delivery in order.
- A message can be a request. The peer answers it with a response.
- Guest memory in a message does not pass through a buffer of the channel. The
  backend reads it when it sends the message, so the content can be newer than
  the message.

### Generations

A state can depend on guest memory that another channel transfers. The
destination must then not process the state before the memory. *Generations*
guarantee this without a message between the users of the two channels.

```mermaid
sequenceDiagram
    participant S as User of the state channel
    participant T as Transport (source)
    participant M as User of the memory channel
    participant D as Destination
    M->>D: Memory of generation 4
    S->>T: Begin generation 5
    T->>M: Request to end generation 4
    M->>T: End generation 4
    D-->>T: All memory of generation 4 is processed
    T-->>S: Generation 5 has begun
    S->>D: State of generation 5
```

The state channel depends on the memory channel here. Its generation 5 starts
only after the destination processed all memory of generation 4. Until then, new
messages on the state channel wait.

A generation does not wait for earlier messages of its own channel. If the same
guest memory is sent again, the user of the transport is responsible for the
order: ask for delivery in order, or wait until the first message is processed.
With direct placement, only waiting is possible.

### Direct placement

A backend can support *direct placement*: it writes guest memory of the source
into the guest memory of the destination, without a receive buffer and without a
message to the receiver. The TCP backend does not support it. The loopback
backend simulates it for tests.

## Compression

If both nodes enable compression with the same block size, they compress
messages with LZ4 on separate threads. It splits a message into blocks, so
several threads can work on one message. A block that does not shrink enough is
sent as it is, and a block of zeros needs almost no space.

Compression helps if the network is slower than the codec. On a fast network, it
can reduce the rate. A channel or a message can override the setting.

A live migration uses compression if the client requests it on both nodes, see
[gRPC / ttrpc](../../openvmm/management/grpc.md#live-migration). The block size is then 64 KiB, and
setup fails if only one node requests it.

## Connections and security

A management process establishes the TCP connections and passes the sockets to
the process that runs the VM. The latter therefore needs no permission to create
connections. The module `migration_transport_tcp::establish` contains the
functions for both nodes.

A node can use the first connection only for control frames, for example
acknowledgements, so that guest memory does not delay them. This is the default
if there are several connections. The setting `ConnectionPolicy` of each node
applies to what the node sends. A single connection carries everything.

```admonish warning
The connections are neither encrypted nor authenticated. The token that both
nodes use only prevents accidental mix-ups between migrations. The environment
must protect the network, or authenticate the sockets before it passes them on.
```

The transport treats the peer as untrusted in one respect: invalid data ends the
instance, but it does not cause a panic or an unlimited use of memory.

## Aborts and failures

An *abort* ends the transfer, but not the instance. All operations on the
channels of the transfer end with an error on both nodes. Channels that both
nodes opened as exempt still work, for example to agree on how to continue.

A *failure* ends the instance and all its operations. There is no reconnection.
The user decides how to continue. An instance fails if

- a connection is closed or reports an error,
- the peer sends invalid data,
- no data arrives from the peer for the liveness timeout, although the instance
  sent probes, or
- a connection with data to send, or data that the peer has not received, makes
  no progress for the progress timeout.

The timeouts are 15 seconds by default. A user can change them while the instance
runs. While the VM is stopped, use the setting `FailureDetection::BLACKOUT`: its
timeouts are 5 seconds, and it detects a stalled connection after at most 6.25
seconds and one round trip.

## Observing the transport

| Source | Content |
| --- | --- |
| Statistics | Counters and rates of each connection and channel, the time that sends waited, and the round trips of control frames |
| `Inspect` | The complete state of an instance. For a generation that has not started, this includes the channels that delay it |
| Trace events | State changes and failures. Each instance and channel has a span |
| [Metrics](../../openvmm/logging.md#metrics) | The statistics as periodic trace events |

Control frames can share a connection with guest memory. The transport computes
how many bytes can be ahead of a control frame in each direction. The number
depends on the size of the messages and of the socket buffers. If the system
adapts the size of a buffer, the largest possible size counts. A user can set a
limit for the number, and measure the round trips during a transfer.

To relate the traces of both nodes, a user can pass a trace context to the peer,
for example a W3C `traceparent`.

## Running the transport without a VM

`migration_transport_harness` runs a workload, checks the result, and measures
the data rate and the CPU time. To run both nodes in one process:

```bash
cargo run --release -p migration_transport_harness -- loopback \
    --size 4GiB --message-size 4MiB --connections 2
```

To use two hosts, start the destination first:

```bash
# On the destination
cargo run --release -p migration_transport_harness -- listen \
    --bind 0.0.0.0:<PORT> --connections 2

# On the source
cargo run --release -p migration_transport_harness -- connect \
    --addr <DESTINATION_ADDRESS>:<PORT> --connections 2 \
    --size 4GiB --message-size 4MiB --json path/to/result.json
```

Both nodes must use the same number of connections and the same compression
settings. The destination gets the parameters of the workload from the source.
`--help` lists all parameters.

```admonish note
A result from connections within one host says nothing about the rate between
two hosts.
```

The command `local` runs the destination in a second process on the same
computer. It passes the connections to this process like a management process
does.

### Workloads

Select a workload with `--workload`:

| Workload | Purpose |
| --- | --- |
| `memory` | Transfers guest memory. Measures the data rate |
| `latency` | Also sends small requests. Measures how long they take without and with load |
| `pull` | Transfers the guest memory that the destination requests. Measures how long each request takes |
| `state` | Transfers the state of many devices at the same time, each on its own channel |
| `generations` | Starts generations while guest memory is transferred. Checks that no state arrives too early |
| `faults` | Aborts the transfer, or closes or stalls connections, at random points. Checks that both nodes notice it, that all operations end, and that no threads or handles are leaked (on Windows, it tolerates a few more). With `local`, it terminates the destination |

For example, this command looks for problems for ten minutes:

```bash
cargo run --release -p migration_transport_harness -- loopback \
    --workload faults --duration 10m --connections 3
```

### Tuning

- **Connections:** Each connection has one thread on each node. The result shows
  how busy the threads are. If one is busy all the time, add connections.
  `--processors` binds these threads to processors. Without
  `--dedicated-control`, all connections carry guest memory.
- **Compression:** `--compress` enables it. If the threads `migration-codec-<N>`
  are busy all the time, increase `--codec-threads`.
- **Receive buffers:** Linux adapts their size by default. A fixed size
  (`--receive-buffer`) limits how much data is ahead of a control frame on a
  shared connection. But if the receiver is briefly too slow, Linux can drop
  packets, and the connection then stalls for 200 ms or longer.
- **Limits of the system:** Linux limits the size of socket buffers. If the
  limit is lower than the requested size, the harness logs a warning.
  `--raise-system-limits` raises the limit. This needs root, affects the whole
  system, and lasts until the next restart.

## Adding a backend

Implement the traits in `migration_transport::backend` and run the tests of
`migration_transport_conformance` against the implementation. The crate
`migration_transport_loopback` is the smallest example. Registering a provider
in `migration_transport_providers` makes the backend available in OpenVMM.
