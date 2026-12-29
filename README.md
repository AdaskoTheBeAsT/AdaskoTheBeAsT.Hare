# AdaskoTheBeAsT.Hare

Independent .NET clients for RabbitMQ®, written from the protocol specifications. MIT licensed.

| Package | Protocol | Default port |
|---|---|---|
| `AdaskoTheBeAsT.Hare.Streams` | RabbitMQ Streams, super streams | 5552 |
| `AdaskoTheBeAsT.Hare.Amqp` | AMQP 1.0 (RabbitMQ 4.x) | 5672 |
| `AdaskoTheBeAsT.Hare.Amqp091` | AMQP 0-9-1 | 5672 |
| `AdaskoTheBeAsT.Hare.DependencyInjection` | Registration of the three clients | |
| `AdaskoTheBeAsT.Hare.Core` | Shared transport, buffers and message codec. The clients bring it in. | |

Targets: `net11.0` and `net10.0`. The packages are nullable and AOT compatible.

## What to expect

These rules hold for all three clients:

- `PublishAsync` returns when the broker accepted the message. Otherwise it throws.
- If the connection is lost before the answer arrives, the outcome is reported as unknown (`PublishOutcomeUnknownException`), not as rejected. You can choose to republish instead.
- `DisposeAsync` returns when no socket, task or timer of the client is left. It waits for running handlers.
- Your handlers never run on the loop that reads the socket. A slow handler slows down only its own consumer.
- Memory is bounded: unconfirmed messages by a window, consumers by credit or prefetch, output by bytes.
- After a lost connection the client reconnects with exponential backoff, runs your topology function again, and resumes its consumers.
- The publish, confirm, deliver and settle paths do not allocate per message in steady state. Tests check this.

A delivery and its body are valid only while the handler runs, because their buffers are reused. Copy what you want to keep.

## Pros and cons

An honest summary of where Hare helps and where the official RabbitMQ .NET clients (`RabbitMQ.Client`, `RabbitMQ.AMQP.Client`, `RabbitMQ.Stream.Client`) remain the safer or faster choice.

### Pros

- **Near-zero steady-state allocations:** Publish, confirm, deliver and settle paths do not allocate per message in steady state (enforced by Release allocation tests for all three protocols). In the [24 December 2026 full comparison](test/performance/results/2026-12-24/README.md), Hare allocated **92% to 99.99% fewer managed bytes per message** across all 56 Linux and Windows cases.
- **Lower client CPU in most workloads:** Concurrent AMQP 0-9-1 and Streams publishing use roughly **1.8× to 4.4× less client CPU per message** than the official clients on Linux, leaving more headroom for application work.
- **Faster across most workloads:** In the full run, Hare was at least 5% faster in **21 of 28** Linux comparisons (within 5% in 6, 5% slower in 1) and **15 of 28** Windows comparisons (within 5% in 10, slower in 3). Recent publish-path improvements (thresholded non-blocking direct writes with flushing outside the publish-window lock, and global ThreadPool queue dispatch for waiter/confirm continuations so `ReadLoop` does not trap caller continuations in its thread-local queue) further improved concurrent and 1 KiB stream publishing (table below).
- **Clear failure and shutdown semantics:** Distinguishes `PublishOutcomeUnknownException` from broker rejection, isolates user handlers and continuations from socket read/write loops, bounds all queues/windows, and waits for in-flight handlers during `DisposeAsync`.
- **Fast connection recovery:** In the 24 December stability checks (234 checks per environment), all clients passed with zero lost messages, and Hare recovered faster in every check type (median 88–164 ms vs 3.0–8.9 s on idle resets; median 2.8–5.0 s vs 25.5–51.8 s on `KillsUnderLoad`).
- **One modern stack for all three protocols:** Shared core, consistent options/DI (`AdaskoTheBeAsT.Hare.DependencyInjection`), nullable annotations, and Native AOT compatibility across AMQP 0-9-1, AMQP 1.0 and Streams.

### Cons and trade-offs

- **Not battle-tested in production yet:** Hare is a new independent library. The official RabbitMQ clients have years of production usage, Broadcom support, and a large community knowledge base.
- **Modern .NET only (`net10.0` and `net11.0`):** No support for `.NET Framework`, `.NET Standard`, `.NET 8` or `.NET 9`.
- **Stricter buffer-lifetime discipline:** Delivery objects and `delivery.Body` reuse pooled buffers and are valid only inside the consumer handler. Retaining a `ReadOnlyMemory<byte>` slice past the handler without copying will corrupt data.
- **Higher retained pool memory between uses (AMQP clients):** Pooled buffers avoid per-message GC churn, but leave more memory in .NET's shared `ArrayPool` after closing. Over 150–480 lifecycle cycles, retained managed memory plateaued (no leak) at roughly **17 MB** for Hare AMQP 0-9-1 (vs ~2.6 MB for Official AMQP 0-9-1) and **6.2 MB** for Hare AMQP 1.0, while Hare Streams kept less (**~10.4 MB** vs ~19 MB for Official Streams). See the [verification notes](test/performance/results/2026-12-24/verification.md#memory-after-closing).
- **Workloads where Hare is at parity or slower:**
  - **Streams `Batch` 100B (0.84× throughput / 1.19× wall-clock time in latest Linux quick run; 0.95× in the full run):** Hare's `Batch` benchmark uses 8 concurrent callers sending 256-message batches across a 1,000-message window and awaiting each batch confirmation asynchronously, which pays ThreadPool wake latency on window refills. The official Streams client uses a single-thread send loop with a synchronous confirmation callback. Hare still uses **2.8× less client CPU** (0.55 vs 1.55 µs/msg) and **73× fewer allocations** (4.8 vs 349.8 B/msg).
  - **Streams `SendLoop` 100B (0.97×) and `EntryLoop` 1024B (0.96× on Linux; 0.91× on Windows full run):** Effectively tied on Linux within 3-iteration broker variance (`SendLoop` 100B steady-state iterations 2–3 were 888 and 908 ns vs Official's 923 ns, offset by a 1,063 ns first iteration; note that Linux `EntryLoop` 1 KiB also used 30%–70% more CPU in the full run, though the latest 3-iteration run measured 0.38 vs 0.43 µs/msg). On Windows over Docker Desktop's port relay, `EntryLoop` 1 KiB was 9% slower in the full run (2% faster to 12% slower across follow-up rounds).
  - **One-at-a-time publishing (`PublishOneByOne`):** Modest gains on Linux (1.05×–1.18×) and essentially flat on Windows, because network round-trip time dominates.
  - **AMQP 1.0 consuming 1 KiB on Linux:** Similar throughput (0.99× in the full run), with ~16%–27% higher client CPU (mostly .NET ThreadPool spinning while waiting for work).
- **Benchmark scope limits:** All benchmarks ran against a single local RabbitMQ 4 container on one host. Multi-node cluster failover, real network latency, TLS overhead, broker memory and tail latency percentiles (p99/p99.9) have not been measured.

### Latest Linux Streams publish snapshot (after direct-write and global-queue optimizations)

Measured in a Linux container next to RabbitMQ 4 (`--quick --allocations`, `net11.0`, 3 timed iterations, 1,000 unconfirmed limit for both clients). Throughput ratio is `Official time / Hare time` (above `1.00×` means Hare is faster).

| Workload | Size | Hare mean | Official mean | Throughput ratio | CPU (Hare / Official) | Alloc (Hare / Official) |
|---|---:|---:|---:|---:|---:|---:|
| `PublishOneByOne` | 100 B | 179.6 µs | 188.1 µs | 1.05× | 121.5 / 146.0 µs | 0.6 / 737.0 B |
| `PublishOneByOne` | 1,024 B | 177.3 µs | 195.7 µs | 1.10× | 119.2 / 147.8 µs | 0.6 / 736.6 B |
| `Publish` (256 callers) | 100 B | 1,680.0 ns | 2,391.1 ns | 1.42× | 2.31 / 10.15 µs | 1.6 / 763.7 B |
| `Publish` (256 callers) | 1,024 B | 2,908.2 ns | 3,619.1 ns | 1.24× | 2.50 / 9.50 µs | 20.8 / 741.2 B |
| `Batch` | 100 B | 1,042.0 ns | 878.5 ns | 0.84× | 0.55 / 1.55 µs | 4.8 / 349.8 B |
| `Batch` | 1,024 B | 2,128.9 ns | 2,262.0 ns | 1.06× | 0.73 / 1.74 µs | 20.8 / 350.8 B |
| `SendLoop` | 100 B | 952.9 ns | 923.0 ns | 0.97× | 0.62 / 1.59 µs | 3.6 / 350.3 B |
| `SendLoop` | 1,024 B | 2,105.1 ns | 2,260.5 ns | 1.07× | 0.81 / 1.42 µs | 40.7 / 350.4 B |
| `EntryLoop` | 100 B | 69.9 ns | 87.4 ns | 1.25× | 0.07 / 0.13 µs | 8.3 / 107.0 B |
| `EntryLoop` | 1,024 B | 464.8 ns | 446.3 ns | 0.96× | 0.38 / 0.43 µs | 8.5 / 108.1 B |

Note: Only Linux Streams publish was re-measured after the latest Core publish-path optimizations; Streams consume, AMQP 0-9-1, AMQP 1.0, Windows and stability runs have not been re-run yet (full Release unit, allocation and broker integration suites pass across all three protocols: 2,079 unit/allocation tests and 295 broker integration tests across `net10.0` and `net11.0`). See the [full 24 December 2026 report](test/performance/results/2026-12-24/README.md) for all three protocols, Windows results and stability checks.

## AMQP 0-9-1

```csharp
await using var client = new Amqp091Client(
    Amqp091ClientOptions.FromUri(new Uri("amqp://guest:guest@localhost:5672/")) with
    {
        Topology = static async (topology, cancellationToken) =>
            await topology.QueueDeclareAsync("orders", cancellationToken: cancellationToken),
    });

await using var publisher = client.CreatePublisher();
await publisher.PublishAsync(exchange: "", routingKey: "orders", "hello"u8.ToArray());

await using var consumer = await client.ConsumeAsync(
    new Amqp091ConsumerOptions { Queue = "orders", Prefetch = 100 },
    static (delivery, cancellationToken) =>
    {
        Console.WriteLine(Encoding.UTF8.GetString(delivery.Body.Span));
        return ValueTask.CompletedTask;
    });
```

The message is acknowledged when the handler finishes. When it throws, the message is requeued, or discarded if you set `OnHandlerError`. Use `AcknowledgeMode = Amqp091AcknowledgeMode.Manual` to settle it yourself.

## AMQP 1.0

```csharp
await using var client = new AmqpClient(
    AmqpClientOptions.FromUri(new Uri("amqp://guest:guest@localhost:5672/")));

await client.Management.DeclareQueueAsync(
    new AmqpQueueDefinition { Name = "orders", Type = AmqpQueueType.Quorum });

await using var publisher = await client.CreatePublisherAsync(
    new AmqpPublisherOptions { Address = AmqpAddress.Queue("orders") });
await publisher.PublishAsync("hello"u8.ToArray());

await using var consumer = await client.ConsumeAsync(
    new AmqpConsumerOptions("orders"),
    static (delivery, cancellationToken) =>
    {
        Console.WriteLine(Encoding.UTF8.GetString(delivery.Body.Span));
        return ValueTask.CompletedTask;
    });
```

AMQP 1.0 also supports local transactions (`BeginTransactionAsync`), durable link recovery across reconnects (`LinkRecovery = true` and `LinkName` on publisher/consumer options), direct reply-to RPC (`CreateRequesterAsync` and `CreateResponderAsync`), IEEE 754 decimal values (`decimal32`, `decimal64`, `decimal128` via `AmqpValue`), and AMQP arrays of lists.

## Streams

```csharp
await using var client = new StreamClient(
    StreamClientOptions.FromUri(new Uri("rabbitmq-stream://guest:guest@localhost:5552/")));

await client.Topology.CreateStreamAsync(
    new StreamDefinition("events") { MaxLengthBytes = 5_000_000_000 });

await using var producer = await client.CreateProducerAsync(new StreamProducerOptions("events"));
await producer.PublishAsync("hello"u8.ToArray());

await using var consumer = await client.ConsumeAsync(
    new StreamConsumerOptions("events")
    {
        Name = "billing",
        Offset = StreamOffset.First,
        Tracking = StreamOffsetTracking.Automatic,
    },
    static (delivery, cancellationToken) =>
    {
        Console.WriteLine($"{delivery.Offset}: {Encoding.UTF8.GetString(delivery.Body.Span)}");
        return ValueTask.CompletedTask;
    });
```

A producer with a `Name` is deduplicated by the broker, so it republishes unconfirmed messages after a reconnect. For super streams use `CreateSuperStreamProducerAsync` and `ConsumeSuperStreamAsync`; both automatically discover partitions added to an existing super stream (`PartitionRefreshInterval` and `RefreshPartitionsAsync`).

Sub-entry compressed batches support GZip, Snappy and LZ4 out of the box (plus Zstandard on `net11.0`), and custom codecs can be registered through `StreamClientOptions.CompressionCodecs`. `Lz4CompressionCodec` also supports LZ4 HC levels (`Lz4CompressionLevel.Level3` to `Level12`) and configurable frame block sizes (`Lz4BlockSize.Size64KiB` to `Size4MiB`) while staying interoperable with standard LZ4 decoders.

If the broker advertises an address that the client cannot reach (containers, load balancers), set `AddressResolver`.

## Publishing fast

Awaiting each publish before starting the next one costs one network round trip per message. These ways avoid that:

- Call `PublishAsync` from many places at once. Every publisher is safe for concurrent use, and frames that are ready together are sent together.
- Pass many messages in one call (`PublishBatchAsync`, and for AMQP 0-9-1 the `PublishAsync` overload that takes messages).
- In a single loop, wait only for the oldest publish when too many are open. Every confirmation then makes room for the next message:

```csharp
var open = new Queue<ValueTask>();
foreach (var body in bodies)
{
    if (open.Count == 1000)
    {
        await open.Dequeue();
    }

    open.Enqueue(producer.PublishAsync(body));
}

while (open.TryDequeue(out var last))
{
    await last;
}
```

- For streams, store many small messages as one entry with `PublishCompressedBatchAsync`. The broker handles the entry like a single message. This works without compression too (`StreamCompression.None`).

## Dependency injection

```csharp
builder.Services.AddHareAmqp091(new Uri("amqp://guest:guest@localhost:5672/"));

builder.Services.AddHareStreams(static provider => new StreamClientOptions
{
    Endpoints = [new HareEndpoint("broker.example.com", 5552)],
    Credentials = provider.GetRequiredService<ICredentialsProvider>(),
});

builder.Services.AddKeyedHareAmqp("reports", static _ => new AmqpClientOptions());
```

The clients are singletons. They connect on first use. The host checks the options at startup. The clients can only be disposed asynchronously, so a service provider that you build without a host needs `await using`.

## Authentication

Pass `StaticCredentialsProvider`, `OAuth2CredentialsProvider` (caches and refreshes OAuth 2.0 access tokens via HTTP), or your own `ICredentialsProvider` to any client's `Credentials` option.

## Metrics and tracing

Both the meter and the `ActivitySource` are named `AdaskoTheBeAsT.Hare`. The tag `hare.protocol` names the client.

| Instrument | Meaning |
|---|---|
| `hare.connections.open`, `hare.connections.lost` | Connections that are open, connections that were lost |
| `hare.messages.published`, `hare.messages.confirmed`, `hare.messages.rejected` | Publishing |
| `hare.messages.consumed`, `hare.handler.errors` | Consuming |

When an OpenTelemetry or `ActivityListener` subscriber listens to `AdaskoTheBeAsT.Hare`, all three clients emit messaging `publish` and `process` spans and propagate W3C `traceparent`/`tracestate` headers (with zero overhead when no listener is registered).

## Building and testing

```powershell
dotnet build AdaskoTheBeAsT.Hare.slnx
dotnet test AdaskoTheBeAsT.Hare.slnx
```

The integration tests start RabbitMQ in containers, so they need Docker. The allocation tests run only in the Release configuration.

See the [benchmark guide](test/performance/README.md) to compare Hare with the official RabbitMQ clients, or open the [measured results](test/performance/results/2026-12-24/README.md).

`master_plan.md` lists the problems found in the official clients, the design rules that avoid them, and the test that covers each rule.

## Trademark

RabbitMQ is a trademark of Broadcom, Inc. in the U.S. and other countries. This project is not affiliated with or endorsed by Broadcom.
