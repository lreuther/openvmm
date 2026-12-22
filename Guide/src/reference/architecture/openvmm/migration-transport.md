# Live Migration Data Transport

The live migration data transport moves guest memory and device state between
two hosts. It is a library, and it does not decide what to send or when to
switch the VM to the other host. The component that uses it does that.

```admonish warning
The transport is under development. OpenVMM contains it, but nothing uses it
yet, so there is no live migration. The protocol between the hosts can still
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

## Connections and security

A management process establishes the TCP connections and passes the sockets to
the process that runs the VM. The latter therefore needs no permission to create
connections. The module `migration_transport_tcp::establish` contains the
functions for both nodes.

```admonish warning
The connections are neither encrypted nor authenticated. The token that both
nodes use only prevents accidental mix-ups between migrations. The environment
must protect the network, or authenticate the sockets before it passes them on.
```

The transport treats the peer as untrusted in one respect: invalid data ends the
instance, but it does not cause a panic or an unlimited use of memory. There is
no reconnection. If a connection fails, the instance fails, and the user decides
how to continue.

## Running the transport without a VM

`migration_transport_harness` transfers synthetic guest memory, compares the
result, and measures the data rate and the CPU time. To run both nodes in one
process:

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

Both nodes must use the same number of connections. The destination gets all
other parameters from the source. `--help` lists all parameters.

```admonish note
A result from connections within one host says nothing about the rate between
two hosts.
```

## Adding a backend

Implement the traits in `migration_transport::backend` and run the tests of
`migration_transport_conformance` against the implementation. The crate
`migration_transport_loopback` is the smallest example. Registering a provider
in `migration_transport_providers` makes the backend available in OpenVMM.
