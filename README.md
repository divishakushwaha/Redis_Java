 # Redis Clone – Non-Blocking I/O Server & Pub/Sub

A Java-based Redis-inspired server implementing TCP communication, RESP protocol parsing, command execution, persistence, and Publish/Subscribe messaging. This project explores core backend engineering concepts, with a focus on networking, concurrency, event-driven architecture, and efficient client connection management.

## Overview

The project evolves from a traditional thread-per-client server into a **Non-Blocking I/O (NIO) event-driven architecture**.

Instead of allocating a dedicated thread for every connected client, the NIO server uses a single event loop to monitor multiple client connections through Java NIO's Selector API.

This reduces thread overhead and allows the server to handle multiple simultaneous connections without requiring a separate thread for each client.

### Threaded Server vs. NIO Server

An illustrative measurement from a single sandbox run with 300 idle clients:

| Metric | EchoServer (Threaded) | NioServer (Event Loop) |
|---|---:|---:|
| Threads | 315 | 15 |
| Memory Usage | 88 MB | 44 MB |

*Note: These figures represent one sandbox run, not a controlled benchmark. Actual results depend on the environment and workload.*

## Architecture

The NIO server follows an event-driven communication model:

```text
             Client Connections
                     |
                     v
              NioServer
                     |
              Java Selector
                     |
          +----------+----------+
          |          |          |
         READ       WRITE      ACCEPT
          |          |          |
          v          v          |
     Connection   Output Queue  |
          |                     |
          v                     |
    RespFrameParser             |
          |                     |
          v                     |
    CommandExecutor              |
          |                     |
          v                     |
       Data Store                |
          |                     |
          v                     |
      RESP Response              |
          |                     |
          v                     |
     Connection Queue ----------+
          |
          v
       Client
```

### Core Components

| Component | Responsibility |
|---|---|
| `NioServer.java` | Main event loop. Monitors client connections, handles ready sockets, processes commands, flushes output, and routes Pub/Sub operations. |
| `Connection.java` | Maintains per-client state, including input buffers, output queues, and channel subscriptions. |
| `RespFrameParser.java` | Parses incoming RESP frames without blocking while waiting for incomplete data. |
| `CommandExecutor.java` | Executes Redis-style commands such as SET, GET, and DEL independently of networking logic. |
| `PubSubManager.java` | Maintains channel-to-subscriber mappings and manages Publish/Subscribe operations. |
| `AofLoader.java` | Separates Append Only File (AOF) replay/loading functionality into its own component. |
| `Resp.java` | Provides RESP response construction and serialization helpers. |


## Publish/Subscribe (Pub/Sub)

The project also implements Redis-style Publish/Subscribe messaging.
The `PubSubManager` maintains a mapping between channels and their subscribed client connections.

### How It Works

1. A client subscribes to a channel using `SUBSCRIBE`.
2. The manager registers the connection against that channel.
3. Another client publishes a message using `PUBLISH`.
4. The message is encoded once and added to each subscriber's output queue.
5. The NIO event loop handles the actual socket writes.

Because the event loop manages socket writes, multiple publisher threads cannot interleave data on the same client socket.

### Supported Behaviours

- Subscribe to channels.
- Unsubscribe from channels.
- Publish messages to subscribers.
- Maintain subscriber counts.
- Automatically remove disconnected clients from their subscribed channels.
- Keep Pub/Sub traffic separate from AOF persistence.

### RESP Reply Formats

Subscription acknowledgements:

```text
[subscribe, channel, count]
```

Published messages:

```text
[message, channel, payload]
```

The response lengths follow RESP byte-length conventions.

### Restrictions for Subscribed Clients

While subscribed, clients are restricted to:

- `SUBSCRIBE`
- `UNSUBSCRIBE`
- `PING`
- `QUIT`

Other commands return an error.

In subscribed mode, `PING` responds with the Pub/Sub-style `[pong, ""]` array.


## Prerequisites

The NIO implementation builds upon components introduced in earlier development stages.

The following components must already be available:

- `RespParser`
- `AofWriter`
- `EchoServer`

The implementation also depends on the existing store interface:

```java
set(String, String, long)
get(...)
delete(...)
getTTL(...)
```

The NIO server uses:
- `RespParser.ProtocolException`
- `AofWriter.FsyncPolicy`
- `AofWriter.truncate`

## Running the Server

### 1. Configure IntelliJ IDEA

Create a new Run Configuration with:

| Setting | Value |
|---|---|
| Main Class | `redisclone.NioServer` |
| Program Arguments | `always`, `everysec`, or `no` (optional) |
| Port | `6380` |

The persistence argument controls the AOF fsync policy.

### 2. Start the Server

Run `NioServer` through IntelliJ IDEA.

The threaded and NIO servers use the same port (`6380`), so only one should run at a time.

### 3. Test Pub/Sub Manually

Open three terminal windows.

**Terminal 1 – Subscribe:**

```bash
redis-cli -p 6380 SUBSCRIBE news
```

**Terminal 2 – Subscribe:**

```bash
redis-cli -p 6380 SUBSCRIBE news
```

**Terminal 3 – Publish:**

```bash
redis-cli -p 6380 PUBLISH news hello
```

Both subscribed clients should receive the published message.

## Testing

The project includes Python-based test suites to validate server functionality and networking behaviour.

### Available Test Files

| Test File | Purpose |
|---|---|
| `test_server.py` | Tests server behaviour and client-server interactions. |
| `test_nio_extras.py` | Tests additional NIO functionality and edge cases. |

### Running the Tests

Stop the running server before executing the test suites.

Run:

```bash
python3 tests/test_server.py out/production/<module> redisclone.NioServer
```

Then:

```bash
python3 tests/test_nio_extras.py out/production/<module>
```

Replace `<module>` with the actual IntelliJ compilation output module directory.

### Verification

The implementation was tested against scenarios involving:

- Multiple simultaneous client connections.
- Pipelined commands.
- Large payload handling.
- Partial socket writes.
- Client disconnections.
- Subscriber cleanup.
- Write-readiness handling.

Two intentional regressions were introduced during verification:
1. Removing subscriber cleanup on disconnect.
2. Removing write-readiness handling.

The tests detected both issues, including a timeout in the large-reply scenario.

**Testing limitations:**
- Real power-loss recovery has not been tested.
- Performance benchmarking using `redis-benchmark` has not yet been performed.
- Pub/Sub response formats were tested against the project's own client, not independently validated against real Redis.

## Known Limitations

- `always` fsync blocks the event loop during every write. `everysec` is preferable for avoiding this blocking behaviour.
- The parser is stateless, meaning pipelined arrays with very large numbers of elements may be re-scanned across reads.
- Pattern-based subscriptions (`PSUBSCRIBE`) are not implemented.
- RESP3 is not supported.
- `CommandExecutor` currently duplicates some command logic still present in `ClientHandler`. Refactoring `ClientHandler` to use the shared executor remains a possible improvement.

## Future Improvements

Potential next steps include:

1. **Performance Benchmarking:** Compare the threaded and NIO implementations using `redis-benchmark`.
2. **Pipelining Benchmarks:** Measure performance with different pipeline depths.
3. **JUnit Testing:** Add dedicated unit tests for incremental RESP parsing, especially incomplete-frame handling.
4. **Command Layer Refactoring:** Remove duplicated command logic by integrating `CommandExecutor` into `ClientHandler`.
5. **Protocol Expansion:** Explore RESP3 and pattern-based Pub/Sub subscriptions.
6. **Parser Optimization:** Reduce repeated parsing work for large pipelined arrays.

Suggested benchmark commands:

```bash
redis-benchmark -p 6380 -t set,get -c 50 -n 100000 -q
```

For pipelined requests:

```bash
redis-benchmark -p 6380 -t set,get -c 50 -n 100000 -P 16 -q
```

Benchmark both server implementations under the same conditions before drawing performance conclusions.

---

**Built with:** Java · Java NIO · TCP Sockets · RESP · Python Testing

