# LQTT Protocol & Implementation

This project defines **LQTT**, a lightweight publish/subscribe wire protocol designed for constrained/wireless edge nodes, alongside a reference implementation in C. Because the protocol specification and the implementation are independent, any implementation that adheres to the packet specification is valid even if implementation details differ. The specification and the reference implementation are documented separately below.

---

## How to Run and Test the Implementation

### Pre-setup Steps (if Mininet is not installed natively)

1. Download `Mininet-VM.ova` from https://utoronto-my.sharepoint.com/:u:/g/personal/alexander_caza_mail_utoronto_ca/IQCpH7J8ZWzOQbVmLb0vp84vAa6TebMOQc3fVg_-NIMauD0?e=lfn5bq.
2. Install `Mininet-VM.ova` as a virtual machine in VirtualBox.
3. If you see an adapter 2 error about `vboxnet0` being missing:
   - In the main VirtualBox Manager window, go to **File > Tools > Network Manager**.
   - Under the **Host-only Networks** tab, click **Create** to automatically generate `vboxnet0`.
   - Retry launching the VM.
4. Launch the VM (the default username and password, if prompted, are both `mininet`).
5. In the VM CLI, run `ip -4 addr show scope global` and note the IP address.
6. In your host console, connect via X11 forwarding:
   ```bash
   ssh -Y mininet@<IP>
   ```
7. Enter the `CSCD58 Final Project` directory in the Mininet VM terminal and follow the steps below.

### Build the code
```bash
make
```

If needed clean stale objects with:
```bash
make clean
```


### Build the Mininet topology
```bash
sudo python3 topo.py
```
*(Or if running on a VM with X11 forwarding issues, use: `sudo DISPLAY="$DISPLAY" XAUTHORITY="$HOME/.Xauthority" python3 topo.py`)*

### Launch the node terminals
Inside the Mininet CLI:
```bash
xterm b1 c1 c2 c3
```

### Boot the nodes
In the `b1` CLI:
```bash
./broker_node b1-eth0
```

In the `c1` CLI:
```bash
./client_node c1-eth0 1
```

In the `c2` CLI:
```bash
./client_node c2-eth0 2
```

In the `c3` CLI:
```bash
./client_node c3-eth0 3
```

### Commands on a Client

- `sub <topicId>` *(e.g., `sub 1`)* — Subscribe to `<topicId>` with default QoS 0.
- `sub -qos=1 <topicId>` *(e.g., `sub -qos=1 1`)* — Subscribe to `<topicId>` requesting QoS 1 delivery from the broker. The broker expects a `PUBACK` from the client on that topic and will retransmit if it is not received.
- `publish <topicId> <message>` *(e.g., `publish 1 hello`)* — Publish `<message>` to subscribers of `<topicId>` using default flags (`qos=0`, `retain=0`).
- `publish -qos=1 <topicId> <message>` *(e.g., `publish -qos=1 1 hello`)* — Publish `<message>` with QoS 1 enabled ("at-least-once" delivery to the broker using `PUBACK` tracking and retransmissions).
- `publish -retain=1 <topicId> <message>` *(or `publish -qos=1 -retain=1 <topicId> <message>`)* — Instruct the broker to retain the message so late or reconnecting subscribers receive it.
- `unsub <topicId>` *(e.g., `unsub 1`)* — Unsubscribe from `<topicId>`.

### Inject packet loss from `c1` to `b1`
```bash
c1 tc qdisc replace dev c1-eth0 root netem loss 50%
```

### Inject bit corruption from `b1` to clients
```bash
b1 tc qdisc replace dev b1-eth0 root netem corrupt 50%
```

### Testing the retain flag
1. In the `c1` CLI:
   ```text
   publish -retain=1 1 hello
   ```
2. In the `c1` CLI:
   ```text
   publish -retain=1 1 good day
   ```
3. In the `c2` CLI:
   ```text
   sub 1
   ```

`c2` receives both sent messages even though they were published before it subscribed. *(Note: Subscribing is only required to receive messages on a topic; an unsubscribed client can still publish messages.)*

---

## Project Structure Overview

- **`packet.c` / `packet.h`:** Used to structure LQTT frames, defines header/flag/message-type constants, and provides helper functions for computing and verifying the 8-bit ones'-complement checksum.
- **`lqtt_client.c` / `lqtt_client.h`:** Implements client-side protocol state and packet builders for SUBSCRIBE, UNSUBSCRIBE, PUBLISH, and PUBACK.
- **`lqtt_broker.c` / `lqtt_broker.h`:** Implements broker-side protocol state, including subscription tables, per-topic retain ring buffers, and packet builders for SUBACK, UNSUBACK, PUBLISH, and PUBACK.
- **`client_controller.c` / `client_controller.h`:** Provides an interface for apps to use LQTT as a client.
- **`broker_controller.c` / `broker_controller.h`:** Provides an interface for apps to use LQTT as a broker.
- **`raw_ethernet.c` / `raw_ethernet.h`:** Handles raw Ethernet socket and frames over the underlying network interface to send and receive LQTT packets over the Ethernet broadcast address to simulate a radio link.
- **`client_node.c`:** Runs the interactive client CLI application over a non-blocking raw Ethernet socket using `poll()` and monotonic tick timers. Supports `sub`, `publish`, and `unsub` with optional `-qos` and `-retain` flags.
- **`broker_node.c`:** Runs the broker node over a non-blocking raw Ethernet socket using `poll()` and monotonic tick timers, handling incoming frames and periodic controller ticks.

---

## Protocol Specification

### Packet Structure

LQTT packets have an 8-byte header followed by an optional payload (up to 120 bytes), with a maximum total packet size of 128 bytes:

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  Length (1B)  |  MsgType (1B) |   Flags (1B)  |  TopicID (1B) |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|          NodeID (2B)          |   MsgID (1B)  | Checksum (1B) |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
| Payload (up to 120 bytes) ...                                 |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

- **Length (1 byte):** Total packet length in bytes (maximum of 128 due to the 8-bit field width).
- **MsgType (1 byte):** Message type identifier (`1`–`6`; see table below).
- **Flags (1 byte):** Bitfield encoding `QoS`, `Retain`, and `Dupe` flags.
- **TopicID (1 byte):** Topic identifier (`0`–`255`).
- **NodeID (2 bytes):** Identifier of the sending node (`0`–`65535`).
- **MsgID (1 byte):** Message identifier (`0`–`255`). Should be unique among active in-flight messages for a given `(client, TopicID)` pair.
- **Checksum (1 byte):** 8-bit complement checksum computed across all packet bytes except the `Checksum` field itself.
- **Payload (0–120 bytes):** Application message payload.

### Message Types

| Value | Message | Direction / Purpose |
| :--- | :--- | :--- |
| `1` | **Subscribe** | Client requests subscription to a `TopicID` from the broker. |
| `2` | **Subscribe-ACK** | Broker acknowledges that the client is subscribed to the `TopicID`. |
| `3` | **Unsubscribe** | Client requests unsubscription from a `TopicID`. |
| `4` | **Unsubscribe-ACK** | Broker acknowledges receipt and completion of unsubscription from the `TopicID`. |
| `5` | **Publish** | Client sends a message to the broker, or the broker forwards/publishes a message to a client. |
| `6` | **Publish-ACK** | Broker acknowledges a valid `Publish` from a client, or a client acknowledges a valid `Publish` from the broker. |

### Flags Byte

The `Flags` byte uses its three least-significant bits as follows:

- **Bit 0 (LSB) — QoS:**
  - `0`: No acknowledgment required.
  - `1`: Expects an ACK; retransmits up to an implementation-defined number of times with jitter until acknowledged.
- **Bit 1 — Retain:**
  - `0`: Do not retain the message.
  - `1`: Retain the message for delivery to new or reconnecting subscribers until evicted by newer retained messages (maximum retain buffer size is implementation-defined).
- **Bit 2 — Dupe:**
  - `0`: Original transmission.
  - `1`: Retransmission of a previously sent message.

---

## Reference Implementation

The C implementation separates protocol state machines from transport/medium handling so raw LQTT frames can be passed across any underlying medium. It is organized into **client** and **broker** controllers.

### Client Controller (`client_controller.h` / `client_controller.c`)

- `bool client_controller_init(client_controller_t *controller, int sock, uint16_t client_id, client_message_callback_t on_message)`
  Initializes the client controller, socket binding, node ID, and incoming message callback (`typedef void (*client_message_callback_t)(uint8_t topic_id, const uint8_t *payload, uint8_t payload_len)`). Returns `true` on success and `false` on failure.
- `bool client_subscribe(client_controller_t *controller, uint8_t topic_id, bool qos1)`
  Sends a `SUBSCRIBE` packet for `topic_id` at the requested QoS level and tracks/retransmits until `SUBACK` or timeout.
- `bool client_unsubscribe(client_controller_t *controller, uint8_t topic_id)`
  Sends an `UNSUBSCRIBE` packet for `topic_id` and tracks it until `UNSUBACK` or timeout.
- `bool client_publish(client_controller_t *controller, uint8_t topic_id, bool qos1, bool retain, const uint8_t *payload, uint8_t payload_len)`
  Publishes a payload to `topic_id` with the specified QoS 1 and retain flags.
- `void client_process_packet(client_controller_t *controller, const uint8_t *buf, size_t len)`
  Entry point for raw incoming LQTT packets from the transport medium. Validates length and checksum, clears matching in-flight entries upon receiving ACKs, deduplicates QoS messages, and invokes `on_message` for valid deliveries.
- `void client_controller_tick(client_controller_t *controller)`
  Advances retransmission counters by one tick for unacknowledged `SUBSCRIBE`, `UNSUBSCRIBE`, and QoS 1 `PUBLISH` packets. Intended to simulate periodic timer ticks on synchronous/Linux hosts (where an embedded RTOS might instead use hardware/kernel timers such as Zephyr `k_timer`).

### Broker Controller (`broker_controller.h` / `broker_controller.c`)

- `bool broker_controller_init(broker_controller_t *controller, int sock)`
  Initializes the broker controller, its internal `lqtt_broker_node_t` state, and socket binding. Returns `true` on success and `false` on failure.
- `void broker_process_packet(broker_controller_t *controller, const uint8_t *buf, size_t len)`
  Entry point for raw incoming LQTT packets from the transport medium. Validates length and checksum, manages subscriptions/unsubscriptions, updates the retain ring buffer, sends ACKs, and fans out published messages to subscribed clients.
- `void broker_controller_tick(broker_controller_t *controller)`
  Advances QoS 1 retransmission counters by one tick and flushes pending retained messages to clients that have fallen behind. Simulates periodic timer execution on synchronous/Linux hosts.

### Tuning & Resource Parameters

Current implementation defaults balance reliability, memory footprint, and testability:

#### Client
- **Max in-flight QoS 1 messages per client:** `32`
- **Max retries (client -> broker ACK-required messages):** `5`
- **Retry interval:** `200` ticks *(set intentionally high to make QoS behavior easier to observe/test)*
- **Retry jitter:** `0` to `15` ticks
- **Tick duration:** `10 ms`

#### Broker
- **Max in-flight QoS 1 messages per client:** `8`
- **Max retries (broker -> client ACK-required messages):** `5`
- **Retry interval:** `20` ticks
- **Retry jitter:** `0` to `15` ticks
- **Tick duration:** `50 ms`