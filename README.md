# 🐇 AdaskoTheBeAsT.Hare

[![CI](https://github.com/AdaskoTheBeAsT/AdaskoTheBeAsT.Hare/actions/workflows/ci.yml/badge.svg)](https://github.com/AdaskoTheBeAsT/AdaskoTheBeAsT.Hare/actions/workflows/ci.yml)
[![Integration Tests](https://github.com/AdaskoTheBeAsT/AdaskoTheBeAsT.Hare/actions/workflows/integration-tests.yml/badge.svg)](https://github.com/AdaskoTheBeAsT/AdaskoTheBeAsT.Hare/actions/workflows/integration-tests.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![.NET](https://img.shields.io/badge/.NET-10%20%7C%2011-512BD4.svg)](https://dotnet.microsoft.com/)
[![Native AOT](https://img.shields.io/badge/Native%20AOT-Compatible-brightgreen.svg)](https://learn.microsoft.com/dotnet/core/deploying/native-aot/)

**High-throughput, near-zero-allocation .NET clients for RabbitMQ®** — built cleanly from the protocol specifications for **Streams**, **AMQP 1.0**, and **AMQP 0-9-1**. MIT licensed.

> 🎉 **v1.0.0** — Ships with Streams, AMQP 1.0 (transactions, durable link recovery, direct reply-to RPC), AMQP 0-9-1, built-in OAuth 2.0 token management, OpenTelemetry metrics & distributed tracing, zero-dependency Snappy & LZ4 (+ LZ4 HC & configurable block sizes) stream codecs, dynamic super-stream partition discovery, and AMQP decimals & arrays of lists.
> See [CHANGELOG.md](CHANGELOG.md) and the [Migration Guide](MIGRATION.md).

---

## ✨ Why Hare?

- ⚡ **Zero steady-state per-message allocations:** Publish, confirm, deliver, and settle paths allocate **0 bytes/msg** in steady state (enforced by Release allocation tests across all three protocols). In [measured benchmarks](test/performance/results/2026-12-24/README.md), Hare allocated **92% to 99.99% fewer managed bytes per message** and used **1.8× to 4.4× less client CPU** than the official RabbitMQ .NET clients.
- 🧩 **One cohesive stack for every RabbitMQ protocol:** Same connection resilience, bounded backpressure, DI extensions, diagnostics, nullable annotations, and **Native AOT** support across **Streams**, **AMQP 1.0 (RabbitMQ 4.x)**, and **AMQP 0-9-1**.
- 🛡️ **Predictable failure & shutdown semantics:** Distinguishes broker rejection from lost connections (`PublishOutcomeUnknownException`), never runs user handlers on socket loops, bounds every queue/window/credit, and waits for in-flight handlers during `DisposeAsync`.
- 🚀 **5×–30× faster connection recovery:** Reconnects with exponential backoff, re-runs your topology callback, and resumes consumers (median 88–164 ms on idle resets and 2.8–5.0 s under load vs 3–9 s / 25–52 s in stability tests).
- 🔋 **Batteries included, zero third-party protocol/codec bloat:** Ships pure-managed **GZip, Snappy, LZ4 (Fast + LZ4 HC levels 3–12 + 64 KiB–4 MiB blocks)**, **Zstandard (`net11.0`)**, **OAuth 2.0**, and **OpenTelemetry metrics & tracing** out of the box.

---

## 📦 Packages

| Package | Protocol / Role | Default Port | Install |
| --- | --- | --- | --- |
| **`AdaskoTheBeAsT.Hare.Streams`** | RabbitMQ Streams & super streams | `5552` | `dotnet add package AdaskoTheBeAsT.Hare.Streams` |
| **`AdaskoTheBeAsT.Hare.Amqp`** | AMQP 1.0 (RabbitMQ 4.x) | `5672` | `dotnet add package AdaskoTheBeAsT.Hare.Amqp` |
| **`AdaskoTheBeAsT.Hare.Amqp091`** | AMQP 0-9-1 | `5672` | `dotnet add package AdaskoTheBeAsT.Hare.Amqp091` |
| **`AdaskoTheBeAsT.Hare.DependencyInjection`** | `IServiceCollection` & keyed client DI | — | `dotnet add package AdaskoTheBeAsT.Hare.DependencyInjection` |
| **`AdaskoTheBeAsT.Hare.Core`** | Shared transport, buffers, auth, tracing, AMQP codec *(transitive)* | — | Included automatically |

Targets **`net10.0`** and **`net11.0`**. Fully nullable-annotated and **Native AOT** compatible.

---

## 🗺️ Feature Matrix

| Capability | AMQP 0-9-1 | AMQP 1.0 | Streams |
| --- | :---: | :---: | :---: |
| Zero-allocation publish / confirm / deliver / settle | ✅ | ✅ | ✅ |
| Automatic reconnect, topology replay & consumer resume | ✅ | ✅ | ✅ |
| Publisher confirms & batch publishing | ✅ | ✅ | ✅ |
| Local transactions | ✅ | ✅ | — |
| Durable link recovery across reconnects | — | ✅ | — |
| Direct reply-to RPC (`Requester` / `Responder`) | — | ✅ | — |
| Super streams & dynamic partition discovery | — | — | ✅ |
| Single Active Consumer & offset tracking | — | — | ✅ |
| Sub-entry compression: GZip, Snappy, LZ4 (+ HC & 64 KiB–4 MiB blocks) | — | — | ✅ |
| Sub-entry compression: Zstandard (`net11.0` built-in, `net10.0` pluggable) | — | — | ✅ |
| OAuth 2.0 token client (`OAuth2CredentialsProvider`) | ✅ | ✅ | ✅ |
| OpenTelemetry Metrics & W3C Distributed Tracing | ✅ | ✅ | ✅ |
| Native AOT & Dependency Injection (including keyed services) | ✅ | ✅ | ✅ |

---

## 🎯 Design Guarantees

These rules hold across all three clients:

- ✅ **`PublishAsync` means broker-confirmed:** Returns only when the broker accepts the message; otherwise throws.
- ⚠️ **No ambiguous outcomes:** If the connection drops before confirmation arrives, Hare throws `PublishOutcomeUnknownException` (not rejected), so you can decide whether to republish.
- 🧹 **Clean shutdown:** `DisposeAsync` waits for running handlers and returns only when every socket, task, and timer is released.
- 🧵 **Isolated socket loops:** User handlers and continuations never execute on the socket read/write loop — one slow handler only slows its own consumer.
- 🧱 **Bounded memory:** Unconfirmed messages are bounded by a window, consumers by credit/prefetch, and outbound writes by byte watermarks.
- ♻️ **Buffer lifetime rule:** A delivery and `delivery.Body` reuse pooled buffers and are valid **only while your handler is running**. Copy any bytes you need to retain past the handler.

---

## ⚖️ Honest Pros, Cons & Benchmarks

Where Hare shines — and where the official RabbitMQ .NET clients (`RabbitMQ.Client`, `RabbitMQ.AMQP.Client`, `RabbitMQ.Stream.Client`) remain the safer or faster choice.

### ✅ Pros

- **Near-zero steady-state allocations:** Enforced by Release allocation tests for all three protocols. In the [24 December 2026 full comparison](test/performance/results/2026-12-24/README.md), Hare allocated **92% to 99.99% fewer managed bytes per message** across all 56 Linux and Windows cases.
- **Lower client CPU in most workloads:** Concurrent AMQP 0-9-1 and Streams publishing use roughly **1.8× to 4.4× less client CPU per message** than the official clients on Linux, leaving more headroom for application work.
- **Faster across most workloads:** In the full run, Hare was at least 5% faster in **21 of 28** Linux comparisons (within 5% in 6, 5% slower in 1) and **15 of 28** Windows comparisons (within 5% in 10, slower in 3). Recent publish-path optimizations (thresholded non-blocking direct writes with flushing outside the publish-window lock, and global ThreadPool queue dispatch for waiter/confirm continuations) further improved concurrent and 1 KiB stream publishing (table below).
- **Clear failure and shutdown semantics:** Distinguishes `PublishOutcomeUnknownException` from broker rejection, isolates handlers from socket loops, bounds all queues/windows, and waits for in-flight handlers during `DisposeAsync`.
- **Fast connection recovery:** In 234 stability checks per environment, all clients passed with zero lost messages, and Hare recovered faster in every check type (median **88–164 ms** vs 3.0–8.9 s on idle resets; median **2.8–5.0 s** vs 25.5–51.8 s on `KillsUnderLoad`).
- **One modern stack for all three protocols:** Shared core, consistent options/DI, nullable annotations, Native AOT, built-in OAuth 2.0, tracing, and Snappy/LZ4/LZ4 HC stream codecs.

### ⚠️ Cons & Trade-offs

- **Newer library:** Hare is a young independent client without the years of production mileage, Broadcom commercial support, or community ecosystem of the official clients.
- **Modern .NET only (`net10.0` and `net11.0`):** No `.NET Framework`, `.NET Standard`, `.NET 8`, or `.NET 9` targets.
- **Stricter buffer-lifetime discipline:** Delivery objects and `delivery.Body` reuse pooled buffers and are valid only inside the consumer handler. Retaining a `ReadOnlyMemory<byte>` slice past the handler without copying will corrupt data.
- **Higher retained pool memory between uses (AMQP clients):** Pooled buffers eliminate per-message GC churn, but leave more arrays in .NET's shared `ArrayPool` after closing. Over 150–480 lifecycle cycles, retained managed memory plateaued (no leak) at ~**17 MB** for Hare AMQP 0-9-1 (vs ~2.6 MB Official) and **6.2 MB** for Hare AMQP 1.0, while Hare Streams kept less (**~10.4 MB** vs ~19 MB Official). See the [verification notes](test/performance/results/2026-12-24/verification.md#memory-after-closing).
- **Workloads where Hare is at parity or slower:**
  - **Streams `Batch` 100B (`0.84×` throughput in latest Linux quick run; `0.95×` full run):** Hare's benchmark uses 8 concurrent callers sending 256-message batches across a 1,000-message window, paying ThreadPool wake latency on window refills vs the official client's single-thread send loop. Hare still uses **2.8× less client CPU** (0.55 vs 1.55 µs/msg) and **73× fewer allocations** (4.8 vs 349.8 B/msg).
  - **Streams `SendLoop` 100B (`0.97×`) and `EntryLoop` 1024B (`0.96×` Linux; `0.91×` Windows full run):** Effectively tied on Linux within 3-iteration broker variance; on Windows over Docker Desktop's port relay, `EntryLoop` 1 KiB was 9% slower in the full run.
  - **One-at-a-time publishing (`PublishOneByOne`):** Modest gains on Linux (`1.05×–1.18×`) and essentially flat on Windows, because network round-trip time dominates.
  - **AMQP 1.0 consuming 1 KiB on Linux:** Similar throughput (`0.99×`), with ~16%–27% higher client CPU (mostly .NET ThreadPool spinning while waiting for work).
- **Benchmark scope limits:** Measured against a single local RabbitMQ 4 container on one host. Multi-node cluster failover, WAN latency, TLS overhead, broker memory, and tail latency percentiles (p99/p99.9) have not been measured.

### 📈 Latest Linux Streams Publish Snapshot

Measured in a Linux container next to RabbitMQ 4 (`--quick --allocations`, `net11.0`, 3 timed iterations, 1,000 unconfirmed limit). Throughput ratio is `Official time / Hare time` (above `1.00×` = Hare is faster).

| Workload | Size | Hare mean | Official mean | Throughput ratio | CPU (Hare / Official) | Alloc (Hare / Official) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `PublishOneByOne` | 100 B | 179.6 µs | 188.1 µs | **1.05×** | 121.5 / 146.0 µs | **0.6** / 737.0 B |
| `PublishOneByOne` | 1,024 B | 177.3 µs | 195.7 µs | **1.10×** | 119.2 / 147.8 µs | **0.6** / 736.6 B |
| `Publish` (256 callers) | 100 B | 1,680.0 ns | 2,391.1 ns | **1.42×** | 2.31 / 10.15 µs | **1.6** / 763.7 B |
| `Publish` (256 callers) | 1,024 B | 2,908.2 ns | 3,619.1 ns | **1.24×** | 2.50 / 9.50 µs | **20.8** / 741.2 B |
| `Batch` | 100 B | 1,042.0 ns | 878.5 ns | 0.84× | 0.55 / 1.55 µs | **4.8** / 349.8 B |
| `Batch` | 1,024 B | 2,128.9 ns | 2,262.0 ns | **1.06×** | 0.73 / 1.74 µs | **20.8** / 350.8 B |
| `SendLoop` | 100 B | 952.9 ns | 923.0 ns | 0.97× | 0.62 / 1.59 µs | **3.6** / 350.3 B |
| `SendLoop` | 1,024 B | 2,105.1 ns | 2,260.5 ns | **1.07×** | 0.81 / 1.42 µs | **40.7** / 350.4 B |
| `EntryLoop` | 100 B | 69.9 ns | 87.4 ns | **1.25×** | 0.07 / 0.13 µs | **8.3** / 107.0 B |
| `EntryLoop` | 1,024 B | 464.8 ns | 446.3 ns | 0.96× | 0.38 / 0.43 µs | **8.5** / 108.1 B |

*Note: Only Linux Streams publish was re-measured after the latest Core publish-path optimizations; see the [full 24 December 2026 report](test/performance/results/2026-12-24/README.md) for all three protocols, Windows results, and stability checks.*

---

## 🚀 Quick Start

### 📨 AMQP 0-9-1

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

Messages are acknowledged automatically when the handler completes, or requeued/discarded on error via `OnHandlerError`. Set `AcknowledgeMode = Amqp091AcknowledgeMode.Manual` to settle deliveries explicitly.

---

### 🔄 AMQP 1.0 (RabbitMQ 4.x)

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

<details>
<summary><strong>More AMQP 1.0 examples: Local Transactions, Direct Reply-To RPC & Durable Link Recovery</strong></summary>

#### Local Transactions
```csharp
await using var tx = await client.BeginTransactionAsync();
await tx.PublishAsync(publisher, "order-created"u8.ToArray());
await tx.PublishAsync(publisher, "audit-log"u8.ToArray());
await tx.CommitAsync();
```

#### Direct Reply-To RPC
```csharp
await using var responder = await client.CreateResponderAsync(
    new AmqpResponderOptions("pricing.rpc") { Concurrency = 4 },
    static (request, cancellationToken) =>
        ValueTask.FromResult<AmqpMessage?>(new AmqpMessage("42.00"u8.ToArray())));

await using var requester = await client.CreateRequesterAsync(
    new AmqpRequesterOptions { Address = AmqpAddress.Queue("pricing.rpc") });

AmqpMessage reply = await requester.RequestAsync("SKU-123"u8.ToArray());
```

#### Durable Link Recovery
```csharp
await using var durableConsumer = await client.ConsumeAsync(
    new AmqpConsumerOptions("orders")
    {
        LinkRecovery = true,
        LinkName = "orders-consumer-1",
    },
    handler);
```

AMQP 1.0 also natively encodes/decodes IEEE 754 `decimal32`, `decimal64`, and `decimal128` (`AmqpValue.FromDecimal`) as well as AMQP arrays of lists (`AmqpValue.FromArray`).

</details>

---

### 🌊 Streams & Super Streams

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

- **Deduplication:** Setting `Name` on a producer enables broker-side deduplication and safe republishing after reconnects.
- **Super streams & live partition discovery:** `CreateSuperStreamProducerAsync` and `ConsumeSuperStreamAsync` automatically discover partitions added to an existing super stream (`PartitionRefreshInterval`, default `60s`, plus on-demand `RefreshPartitionsAsync()`).
- **Sub-entry compression:** Built-in **GZip**, **Snappy**, and **LZ4** on both `net10.0` and `net11.0` (plus **Zstandard** on `net11.0`). Override or tune codecs via `StreamClientOptions.CompressionCodecs` — for example, enabling **LZ4 HC** and larger frame blocks while remaining 100% interoperable with every RabbitMQ Stream client:

```csharp
await using var client = new StreamClient(
    StreamClientOptions.FromUri(new Uri("rabbitmq-stream://guest:guest@localhost:5552/")) with
    {
        CompressionCodecs =
        [
            new Lz4CompressionCodec(Lz4CompressionLevel.Level9, Lz4BlockSize.Size256KiB),
        ],
    });
```

- **NAT / Containers / Load Balancers:** Set `AddressResolver` when the broker's advertised hostname differs from the client's reachable address.

---

## ⚡ Publishing at Maximum Throughput

Awaiting every publish one by one pays one network round trip per message. To saturate the link:

1. **Publish concurrently:** Every publisher is thread-safe, and ready frames are coalesced onto the socket.
2. **Batch messages:** Use `PublishBatchAsync` (or the multi-message `PublishAsync` overload in AMQP 0-9-1).
3. **Sub-entry batching (Streams):** Pack many small messages into one broker entry with `PublishCompressedBatchAsync` (works with `StreamCompression.None`, `GZip`, `Snappy`, `Lz4`, and `Zstandard`).
4. **Slide a bounded window in a single loop:**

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

---

## 🧩 Dependency Injection

```csharp
builder.Services.AddHareAmqp091(new Uri("amqp://guest:guest@localhost:5672/"));

builder.Services.AddHareStreams(static provider => new StreamClientOptions
{
    Endpoints = [new HareEndpoint("broker.example.com", 5552)],
    Credentials = provider.GetRequiredService<ICredentialsProvider>(),
});

builder.Services.AddKeyedHareAmqp("reports", static _ => new AmqpClientOptions());
```

Clients are registered as singletons, connect lazily on first use, validate options at host startup, and dispose asynchronously (`await using` if you build a standalone `ServiceProvider`).

---

## 🔐 Authentication & OAuth 2.0

Pass `StaticCredentialsProvider`, `OAuth2CredentialsProvider`, or your own `ICredentialsProvider` to any client's `Credentials` option:

```csharp
using var oauth = new OAuth2CredentialsProvider(
    new OAuth2CredentialsOptions
    {
        TokenEndpoint = new Uri("https://idp.example.com/oauth/token"),
        ClientId = "orders-service",
        ClientSecret = secret,
        Scope = "rabbitmq.read:*/* rabbitmq.write:*/*",
        AuthenticationMethod = OAuth2ClientAuthenticationMethod.BasicHeader,
    });

await using var client = new AmqpClient(
    AmqpClientOptions.FromUri(new Uri("amqps://broker.example.com:5671/")) with
    {
        Credentials = oauth,
    });
```

Tokens are cached, refreshed automatically before expiry alongside `CredentialRefresher`, and deduplicated across concurrent callers.

---

## 📊 Metrics & OpenTelemetry Distributed Tracing

Both the `Meter` and the `ActivitySource` are named **`AdaskoTheBeAsT.Hare`** (`HareDiagnosticNames.MeterName` / `HareDiagnosticNames.ActivitySourceName`). Every metric and span carries `hare.protocol` (`streams`, `amqp`, or `amqp091`).

```csharp
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics.AddMeter(HareDiagnosticNames.MeterName))
    .WithTracing(tracing => tracing.AddSource(HareDiagnosticNames.ActivitySourceName));
```

| Instrument | Meaning |
| --- | --- |
| `hare.connections.open`, `hare.connections.lost` | Open connections and lost connections |
| `hare.messages.published`, `hare.messages.confirmed`, `hare.messages.rejected` | Publishing lifecycle |
| `hare.messages.consumed`, `hare.handler.errors` | Consuming lifecycle |

When an OpenTelemetry or `ActivityListener` subscriber is attached, all three clients emit messaging `publish` and `process` spans and propagate W3C `traceparent` / `tracestate` headers — with **zero overhead** when no listener is registered.

---

## 📚 Documentation

- 📝 [Changelog](CHANGELOG.md) — `1.0.0` release notes and history
- 🧭 [Migration Guide](MIGRATION.md) — moving from official RabbitMQ .NET clients and adopting `1.0.0` capabilities
- 📐 [Architecture & Design Rules (`master_plan.md`)](master_plan.md) — official-client pitfalls, engineering rules, and test mapping
- 🏁 [Benchmark Guide](test/performance/README.md) & [Measured Results (24 Dec 2026)](test/performance/results/2026-12-24/README.md)

---

## 🛠️ Building & Testing

```powershell
dotnet build AdaskoTheBeAsT.Hare.slnx
dotnet test AdaskoTheBeAsT.Hare.slnx
```

- Integration tests launch RabbitMQ in Testcontainers and require Docker.
- Allocation tests run in the `Release` configuration (`dotnet test -c Release`).

---

## ™️ Trademark

RabbitMQ is a trademark of Broadcom, Inc. in the U.S. and other countries. This project is not affiliated with or endorsed by Broadcom.
