# AdaskoTheBeAsT.Hare master plan

Independent .NET clients for RabbitMQ®, written from the protocol specifications. No code is copied from the official clients.

RabbitMQ is a trademark of Broadcom, Inc. in the U.S. and other countries. This project is not affiliated with or endorsed by Broadcom.

## 1. Goal and packages

| Package | Protocol | Replaces |
|---|---|---|
| `AdaskoTheBeAsT.Hare.Core` | none (shared transport, buffers, flow control, AMQP 1.0 message codec) | |
| `AdaskoTheBeAsT.Hare.Streams` | RabbitMQ Streams binary protocol, port 5552 | `RabbitMQ.Stream.Client` |
| `AdaskoTheBeAsT.Hare.Amqp` | AMQP 1.0, port 5672, RabbitMQ 4.x | `RabbitMQ.AMQP.Client` |
| `AdaskoTheBeAsT.Hare.Amqp091` | AMQP 0-9-1, port 5672 | `RabbitMQ.Client` |
| `AdaskoTheBeAsT.Hare.DependencyInjection` | registration, options validation | |

Targets: `net11.0` (primary, `runtime-async=on`) and `net10.0`. All packages are AOT compatible, nullable, and MIT licensed.

```text
src/
test/unit/
test/integration/      Testcontainers, RabbitMQ 4.x, fault-injection proxy
test/performance/      BenchmarkDotNet, comparison with the official clients
```

## 2. What is wrong in the original projects

Sources: code audits of the three local clones, their changelogs, and their GitHub issue trackers (December 2026).

### 2.1 Root causes shared by all three

| # | Root cause | Examples |
|---|---|---|
| R1 | **Nobody owns shutdown.** Work is abandoned after fixed timeouts, and `Dispose` blocks on async code. | stream #205, #251, #310, #514 and `UPSTREAM-ISSUE.md`; client #1759, #1960, #1988, #2022, #2177, #2230; amqp A1, A4, A8 |
| R2 | **User code runs on the socket reader.** A slow or throwing handler stalls or kills the connection. | client audit L1, D1, C6, #2118; stream `Client.cs:641` |
| R3 | **Late replies are guessed.** A timed-out RPC leaves the reply queue out of step. | client #1964, #1993, #2116, #2117; amqp A17, A18 |
| R4 | **In-flight limits do not limit.** Confirm limiters release early, and queues are unbounded or count items instead of bytes. | client audit C1, C2, D2, P2; amqp A25 |
| R5 | **Recorded topology is replayed.** The recording drifts from what the application declared. | client #1905, #2121, #2147, #2180, #2181, #2183; amqp A12 to A15 |
| R6 | **Locks are held across network calls.** | stream `ConnectionsPool.cs:376-405`; client audit L2, C3, V2; amqp A1, A41 |
| R7 | **State is spread over flags** that can disagree. | client audit L7, #2153, #2020; amqp A2, A6 |
| R8 | **Process-wide mutable state.** | stream `Client.cs:162`; client audit G1; amqp A16, A44 |
| R9 | **Weak wire validation.** | client #2106, #2112, F1 to F3; stream `Connection.cs:266` |
| R10 | **Allocation and copies on hot paths,** and one flush per command. | client audit C4, P3, P4; stream `Connection.cs:166-211`; amqp A45 |

### 2.2 Specific bugs that must not exist here

| Upstream | Bug | Rule here |
|---|---|---|
| `UPSTREAM-ISSUE.md` | Closing a super stream leaves a partition connection open | D1 |
| stream #516 | A consumer that has received nothing skips messages published during a reconnect | S5 |
| stream #498, #489 | Close disconnects before the running handler can store its offset | D6 |
| stream #393 | Missed heartbeats do not trigger a reconnect | D8 |
| stream #363 | A refreshed secret is not used on reconnect | D10 |
| client #2106 | A peer that closes mid-frame makes the reader spin | D9 |
| client #2108, #1930 | A dead write loop leaves a connection that looks open | D1 |
| client #2224, #2102 | Frames are written after `channel.close` | D2 |
| client #1996, #2019 | An RPC timeout looks like cancellation | D5 |
| client V1 | Reconnect has no backoff, limit, or terminal-error check | D11 |
| amqp #191 | A publish racing a detach completes twice | D4 |
| amqp A22, A23 | Publish ignores its token and reports local failures as broker rejections | D5 |
| amqp A31 | A handler exception silently stops the consumer | D6 |

## 3. Design rules

Every rule is a requirement. Section 8 lists the test that proves each one.

- **D1 Ownership tree.** Client → connection → channel, session or entity. A parent starts its children and awaits them on close. `DisposeAsync` returns only when no socket, task or timer remains. Concurrent and repeated calls await the same work. If one connection loop dies, the whole connection dies.
- **D2 One state field.** Lifecycle states change under one lock or by compare-and-swap, in one direction. Nothing is written after a close frame.
- **D3 Graceful close has a deadline, then becomes an abort.** Closing the socket always ends pending I/O. No `.Result`, `.Wait()` or `GetAwaiter().GetResult()` on incomplete work.
- **D4 One completion wins.** Every pending operation is completed by a compare-and-swap that also checks a generation number, so a pooled object cannot receive a stale result.
- **D5 Typed endings.** Every awaited call ends as success, a typed `HareException`, `TimeoutException`, or `OperationCanceledException` for the caller's own token. A lost connection fails all pending calls at once. An unknown publish outcome is reported as unknown, not as rejected.
- **D6 User code never runs on a transport loop.** Each consumer has its own worker or workers. Handler exceptions are contained, reported, and settled by policy. Closing a consumer waits for the running handler before it releases the connection.
- **D7 Bounded memory.** Output is bounded in bytes. Unconfirmed messages are bounded by a window that frees a place only when the broker answers. Consumer queues are bounded by credit or prefetch.
- **D8 Heartbeats use monotonic time** from `TimeProvider`. They never block on the socket. A peer that has sent nothing for 1.5 to 2 heartbeat periods is dead. A reader paused by backpressure does not count as a dead peer.
- **D9 Validate all input.** Frame length is checked against the negotiated maximum. Nested values are parsed from a slice of the declared length. Malformed input becomes `HareProtocolException` and closes the connection.
- **D10 Credentials come from a provider** that is asked on every connection attempt and before expiry.
- **D11 Reconnect is a policy.** Exponential backoff with full jitter, an optional attempt limit, and no retry for errors that cannot heal (for example authentication failures). Only failed attempts make the delay grow without end: the loss of a connection that had opened counts as the third failure at most, because the broker answers.
- **D12 Topology is declared, not recorded.** The application supplies one idempotent function, and it runs after every connect. There is nothing to drift.
- **D13 No lock is held across an `await`.**
- **D14 No process-wide mutable state,** except bounded object pools.
- **D15 Zero allocation per message** in steady state for publish, confirm, deliver and settle on the low-level APIs. Allocation tests enforce this.

### SOLID mapping

| Principle | Application |
|---|---|
| Single responsibility | `FrameConnection` moves bytes. The protocol class interprets frames. `PublishWindow` tracks confirms. A supervisor reconnects. |
| Open/closed | Strategies: `IReconnectPolicy`, `ICredentialsProvider`, `ISaslMechanism`, `ICompressionCodec`, `IPartitionRouter`, `IStreamAddressResolver`, `ITransportFactory`. Reply and delivery frames are dispatched by key. |
| Liskov | No `NotImplementedException` or `NotSupportedException` members. |
| Interface segregation | Publishing, consuming, settling and topology are separate interfaces. |
| Dependency inversion | Protocol code depends on `ITransport`, so unit tests run against an in-memory broker with no network. |

## 4. Core

### 4.1 Connection engine

```text
callers ──write frame under a short lock──▶ OutboundQueue (filling buffer)
                                               │ swap
                                          write loop ──▶ ITransport ──▶ socket
user handler ◀── consumer worker ◀── bounded channel ◀── IFrameProtocol.OnFrameAsync ◀── read loop
heartbeat loop: PeriodicTimer on TimeProvider
```

- **`OutboundQueue`: two swapped buffers instead of a channel of frames.** A caller encodes its frame directly into the filling buffer under a short lock. The write loop swaps buffers and sends everything in one write. This means one copy from caller memory, natural batching under load, no timer, and no allocation per frame. If encoding throws, the buffer is truncated to where the frame began.
- **Coalescing.** If the last frame in the buffer belongs to the same producer, the next message is appended to it and its header is patched. Under load this creates large Streams `Publish` frames and AMQP 1.0 `disposition` ranges without a linger delay.
- **Backpressure.** `WaitForCapacityAsync` waits while more than the high-water mark is queued. Waiting callers go on one after the other. Waking all of them whenever the write loop takes the buffer costs more CPU time than sending large frames.
- **Socket buffers.** Send and receive buffers are 1 MiB on Windows, where the default is 64 KiB. Linux and macOS size them on their own. The client options `SendBufferSize` and `ReceiveBufferSize` change them. Splitting a write so that it fits into the send buffer was tried and made large entries about 20 % slower on Windows.
- **Read loop with one contiguous buffer.** Frames are parsed in place as `ReadOnlySpan<byte>`. A partial frame is moved at most once, into a block large enough for the whole frame.
- **`ReceiveBlock` is reference counted.** A delivery keeps a lease on the block, so bodies reach the handler without a copy. The body is valid until the handler returns. `ToArray()` makes the copy explicit.

Decision: `System.IO.Pipelines` was considered and not used. Frame sizes are bounded and known from the header, so one contiguous buffer makes every parser a simple span parser. The swapped output buffers remove the copy and per-command flush that the current clients pay.

### 4.2 Building blocks

| Type | Purpose |
|---|---|
| `PooledBufferWriter` | `IBufferWriter<byte>` over `ArrayPool`, big-endian writes, truncate, patch |
| `CreditGate` | FIFO async credit counter with pooled waiters |
| `PublishWindow`, `PendingPublish` | Ring of unconfirmed messages with increasing keys, O(1) lookup for dense keys and binary search otherwise; pooled `IValueTaskSource` |
| `ConnectionSupervisor<T>` | One reconnect loop, waiters for the next open connection |
| `AmqpValue`, `AmqpMap` | Union value without boxing, used for AMQP 1.0 and 0-9-1 tables |
| `AmqpReader`, `AmqpWriter`, `AmqpMessage`, `AmqpMessageView` | AMQP 1.0 types and message sections, lazy parsing |
| `HareMetrics` | `Meter` and names as public constants |

### 4.3 Techniques taken from the reference projects

| Technique | Source |
|---|---|
| Pooled `ManualResetValueTaskSourceCore`, version check, producer never touches the item after completing it | Interop ADR-0010 (supersedes ADR-0007) |
| Generation number inside the compare-and-swap (gap found in the survey) | new |
| Options copied and validated in the constructor, `ValidateOnStart` in DI | Interop |
| Public constants for metric and activity names | Interop |
| `ref struct` readers and writers, `Utf8` spans, small string cache per connection | AXON |
| `runtime-async=on`, `IsAotCompatible` | AXON |
| Struct visitors for chunk scanning | TimeSeries |
| Moving a partial tail in a pooled buffer, `System.IO.Hashing.Crc32` | TimeSeries |
| `System.Threading.Lock` for short critical sections | TimeSeries, Interop |

Not used, because the reference projects measured no gain or a loss: hand-written SIMD, prefetching, cache-line padding, immutable-collection CAS.

Runtime async was measured on .NET 11.0.1 before it was used:

| Pattern, one suspension per call | State machine | Runtime async |
|---|---|---|
| Wait inside one long-running loop | 0 B, 0.68 µs | 0 B, 0.57 µs |
| Wait inside a nested `async ValueTask` method | 110 B, 1.34 µs | 45 B, 0.67 µs |
| The same with `PoolingAsyncValueTaskMethodBuilder` | 0 B, 0.89 µs | 43 B (the builder is ignored) |
| The same with `[RuntimeAsyncMethodGeneration(false)]` | | 0 B, 1.00 µs |

So runtime async is on, and methods that can suspend once per message opt out and use the pooling builder.

.NET 11 features: runtime async, `ZstandardEncoder` and `ZstandardDecoder` for Streams compression. `net10.0` uses pluggable codecs for Zstandard.

## 5. Library plans

### 5.1 `Hare.Streams`

Scope: every command in the protocol reference (keys 0x01 to 0x1f), deliver v1 and v2, publish v1 and v2 (filter values), sub-entry batches, GZip (both targets) and Zstandard (`net11.0`), pluggable Snappy and LZ4, super streams, single active consumer, offset tracking, deduplication.

| Rule | Design |
|---|---|
| S1 | `StreamClient` is the root. It owns the locator connection, all entity connections, producers and consumers. |
| S2 | Producers connect to the leader, consumers to a replica when one exists. `IStreamAddressResolver` maps advertised addresses (containers, load balancers). |
| S3 | Many entities share a connection. Entity ids come from a 256-bit bitmap. An id whose delete was not confirmed is not reused on that connection. |
| S4 | Broker capabilities belong to the connection that negotiated them. |
| S5 | A consumer resumes after the last message its handler finished. If it has none, it resumes from the concrete offset resolved at first subscribe (`ResolveOffsetSpec`), not from `Next` again. |
| S6 | Credit is returned after a chunk is processed, so a slow handler slows only itself. |
| S7 | CRC is verified by default. Unknown command keys are logged and skipped. |
| S8 | Closing a super stream producer or consumer awaits every partition. |

### 5.2 `Hare.Amqp` (AMQP 1.0)

Scope: SASL PLAIN, EXTERNAL and ANONYMOUS, open/begin/attach/flow/transfer/disposition/detach/end/close, multi-frame transfers, link credit and session windows, management over the `/management` link pair (queues, exchanges, bindings, purge, token refresh), address v2, stream offsets and filters (Bloom, property, SQL), consumer priority, single active consumer state, anonymous terminus.

| Rule | Design |
|---|---|
| A1 | No dependency on AMQPNetLite. |
| A2 | Management requests are pipelined and matched by `correlation-id`. They fail at once when the link or connection is lost. |
| A3 | Settlement happens once per delivery. A second attempt throws. |
| A4 | Credit is topped up at half of the configured credit, from messages settled, so paused or slow consumers stay bounded. |
| A5 | A link that the broker detaches surfaces its error and is reattached by the resilient wrapper. |
| A6 | Accepted completes the publish. Rejected, released and modified throw `PublishRejectedException` with the outcome. |

### 5.3 `Hare.Amqp091`

Scope: all client methods of 0-9-1 plus RabbitMQ extensions (confirms, nack, exchange bindings, blocked notifications, `update-secret`), transactions, streams and quorum queues through arguments.

| Rule | Design |
|---|---|
| Q1 | RPC replies are matched in order, and an abandoned RPC keeps its place until its reply arrives. A late `consume-ok` is answered with a cancel, and a late `get-ok` with a requeue. |
| Q2 | Method, header and body frames of one publish are written in one critical section. |
| Q3 | Confirm mode is the default for publishers. The returned task completes when the broker confirms. |
| Q4 | `connection.blocked` and `channel.flow` pause publishers. Acks and heartbeats still go out. |
| Q5 | A channel error closes only that channel, with the broker's code and text on every pending call. |
| Q6 | Returned messages are matched to their publish through one private header, added only for `mandatory` publishes and only on the wire. |
| Q7 | Prefetch is required for manual acknowledgement. Automatic acknowledgement uses a bounded queue, then TCP backpressure. |

### 5.4 `Hare.DependencyInjection`

`AddHareStreams`, `AddHareAmqp`, `AddHareAmqp091`. Options use `IValidateOptions<T>` and `ValidateOnStart`. Clients are singletons that connect on first use and are disposed with the container.

## 6. Shared API conventions

- Root types: `StreamClient`, `AmqpClient`, `Amqp091Client`. Each is `IAsyncDisposable`.
- `PublishAsync` returning without an exception means the broker accepted the message.
- Handlers are delegates that return `ValueTask` and receive a `CancellationToken`.
- Options are sealed classes with `init` or `set` properties and a `Validate()` method. Clients copy them at construction.
- Logging uses `[LoggerMessage]`. Secrets and message bodies are never logged.

## 7. Implementation order

1. Core: buffers, flow control, connection engine, supervisor, AMQP 1.0 codec, unit tests.
2. Amqp091, Streams and Amqp on top of Core, each with unit tests against an in-memory broker and integration tests against RabbitMQ 4.x.
3. DependencyInjection.
4. Benchmarks against the official clients.
5. Documentation.

## 8. Verification

| Rule | Proof |
|---|---|
| D1, S8 | Integration: close with the delaying proxy from `UPSTREAM-ISSUE.md`; the proxy must count zero open connections when `DisposeAsync` returns. Unit: `Completion` finished, transport disposed. |
| D2 to D5 | Unit: in-memory broker drops, delays, reorders and duplicates replies. |
| D6 | Unit: a handler that throws and a handler that blocks. Integration: close during a handler. |
| D7 | Unit: a broker that never confirms; the publisher stops at the window size. |
| D8 | Unit: `FakeTimeProvider`, silent peer, paused reader. |
| D9 | Unit: truncated, oversized and random frames, and nested length overruns. |
| D11, D12, S5 | Integration: the proxy kills connections during publish and consume; every confirmed message is received. |
| D15 | Unit: `GC.GetAllocatedBytesForCurrentThread` and `GC.GetTotalAllocatedBytes` checks. Benchmarks with `MemoryDiagnoser`. |
| Interoperability | Integration: publish with the official client and consume with Hare, and the reverse. |

## 9. Not in the first version

- OAuth 2 token acquisition. The provider interface accepts tokens, but no HTTP token client is included.
- Distributed tracing spans. Metrics are included.
- AMQP 1.0 transactions, link recovery and direct reply-to.
- Snappy and LZ4 codecs. The codec interface is public.
- Automatic discovery of partitions added to an existing super stream.
