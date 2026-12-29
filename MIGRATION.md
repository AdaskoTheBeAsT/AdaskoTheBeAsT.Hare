# Migration Guide: Official RabbitMQ .NET Clients to AdaskoTheBeAsT.Hare `1.0.0`

This guide helps you move from the official RabbitMQ .NET clients (**`RabbitMQ.Client`**, **`RabbitMQ.AMQP.Client`**, and **`RabbitMQ.Stream.Client`**) to **AdaskoTheBeAsT.Hare `1.0.0`**, and highlights key behavioral differences and built-in capabilities you can adopt immediately.

## Package Mapping

| Official Package | Hare `1.0.0` Package | Protocol |
| --- | --- | --- |
| `RabbitMQ.Client` | `AdaskoTheBeAsT.Hare.Amqp091` | AMQP 0-9-1 |
| `RabbitMQ.AMQP.Client` | `AdaskoTheBeAsT.Hare.Amqp` | AMQP 1.0 (RabbitMQ 4.x) |
| `RabbitMQ.Stream.Client` | `AdaskoTheBeAsT.Hare.Streams` | RabbitMQ Streams |
| *(manual DI setup)* | `AdaskoTheBeAsT.Hare.DependencyInjection` | `IServiceCollection` & keyed services |

All Hare packages target **`net10.0`** and **`net11.0`** and are **Native AOT** compatible.

---

## Key Behavioral Differences to Know First

| Area | Official Clients | Hare `1.0.0` | Action Needed |
| --- | --- | --- | --- |
| **Delivery & `Body` lifetime** | Allocates a new buffer/event args per delivery | Reuses delivery objects and pooled `Body` buffers until the handler returns | Copy `delivery.Body.Span` (e.g., `.ToArray()`) before storing data past the handler return. |
| **Unconfirmed publish on disconnect** | Often surfaces as a generic channel/connection error | Throws `PublishOutcomeUnknownException` (distinct from `PublishRejectedException`) | Catch `PublishOutcomeUnknownException` when deciding whether to republish idempotently. |
| **Socket loop vs user handlers** | Can block or contend with connection dispatch depending on configuration | Handlers never run on the socket read/write loop | One slow consumer only slows itself; tune `Concurrency` and `Prefetch` per consumer. |
| **Shutdown (`DisposeAsync`)** | Varies by client | Waits for running handlers and releases all sockets, tasks, and timers | Always `await using` clients, publishers, and consumers. |
| **Stream Snappy & LZ4 codecs** | Require extra packages/registrations | Built in with zero dependencies on `net10.0` and `net11.0` (plus Zstandard on `net11.0`) | Remove third-party Snappy/LZ4 wrapper packages unless you prefer a custom codec override. |
| **Super-stream partitions** | Resolved on creation | Refreshed automatically every `60s` (`PartitionRefreshInterval`) plus on demand | Set `PartitionRefreshInterval = TimeSpan.Zero` to disable periodic broker queries. |
| **Distributed tracing** | Manual or external instrumentation | Built-in `ActivitySource` `"AdaskoTheBeAsT.Hare"` with W3C `traceparent` / `tracestate` | Subscribe via `AddSource(HareDiagnosticNames.ActivitySourceName)`; zero overhead when unsubscribed. |

---

## 1. Migrating from `RabbitMQ.Client` (AMQP 0-9-1)

### Connection, Topology & Publisher

```csharp
await using var client = new Amqp091Client(
    Amqp091ClientOptions.FromUri(new Uri("amqp://guest:guest@localhost:5672/")) with
    {
        // Replayed automatically on every reconnect before consumers resume.
        Topology = static async (topology, cancellationToken) =>
            await topology.QueueDeclareAsync("orders", cancellationToken: cancellationToken),
    });

await using var publisher = client.CreatePublisher();
await publisher.PublishAsync(exchange: "", routingKey: "orders", "hello"u8.ToArray());
```

- `Amqp091Publisher` is thread-safe and always waits for broker confirms (`PublishAsync` returns only after the broker confirms).
- Use `PublishAsync` with a batch of `Amqp091OutgoingMessage` items or concurrent callers to saturate the link.

### Consumer Settlement & Buffer Lifetime

- **Automatic mode (default):** Returning normally acknowledges the message; throwing applies `OnHandlerError`.
- **Manual mode:** Set `AcknowledgeMode = Amqp091AcknowledgeMode.Manual` and call `delivery.Ack()`, `delivery.Nack()`, or `delivery.Reject()` inside the handler. If you must settle *after* the handler returns, capture `Amqp091DeliveryReceipt receipt = delivery.Receipt;` (and copy any bytes you need from `delivery.Body.Span`).

```csharp
await using var consumer = await client.ConsumeAsync(
    new Amqp091ConsumerOptions
    {
        Queue = "orders",
        Prefetch = 100,
        AcknowledgeMode = Amqp091AcknowledgeMode.Manual,
    },
    static (delivery, cancellationToken) =>
    {
        var copy = delivery.Body.ToArray(); // Copy if retained past handler return
        delivery.Ack();
        return ValueTask.CompletedTask;
    });
```

---

## 2. Migrating from `RabbitMQ.AMQP.Client` (AMQP 1.0)

### Topology, Publisher & Consumer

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
        // delivery.Body and delivery.Message are valid only until the handler returns.
        return ValueTask.CompletedTask;
    });
```

With `AmqpSettleMode.Manual`, `AmqpDelivery` can be settled later (`Accept()`, `Discard()`, `Requeue()`), while `Body` and `Message` still remain valid only during the handler invocation.

### Local Transactions

```csharp
await using var tx = await client.BeginTransactionAsync();
await tx.PublishAsync(publisher, "event-1"u8.ToArray());
await tx.PublishAsync(publisher, "event-2"u8.ToArray());
await tx.CommitAsync(); // Disposing before CommitAsync rolls back automatically
```

Consumers can also settle deliveries atomically inside a transaction via `tx.Accept(delivery)`, `tx.Discard(delivery)`, or `tx.Requeue(delivery)`.

### Durable Link Recovery

```csharp
await using var publisher = await client.CreatePublisherAsync(
    new AmqpPublisherOptions
    {
        Address = AmqpAddress.Queue("orders"),
        LinkRecovery = true,
        LinkName = "orders-publisher-1", // optional; stable name across reconnects
    });

await using var consumer = await client.ConsumeAsync(
    new AmqpConsumerOptions("orders")
    {
        LinkRecovery = true,
        LinkName = "orders-consumer-1",
    },
    handler);
```

### Direct Reply-To RPC

```csharp
// Responder
await using var responder = await client.CreateResponderAsync(
    new AmqpResponderOptions("pricing.rpc") { Concurrency = 4 },
    static (request, cancellationToken) =>
        ValueTask.FromResult<AmqpMessage?>(new AmqpMessage("42.00"u8.ToArray())));

// Requester (attaches a dynamic rabbitmq:volatile-queue direct reply-to link)
await using var requester = await client.CreateRequesterAsync(
    new AmqpRequesterOptions { Address = AmqpAddress.Queue("pricing.rpc") });

AmqpMessage reply = await requester.RequestAsync("SKU-123"u8.ToArray());
```

### AMQP Decimals & Arrays of Lists

`AmqpValue.FromDecimal(19.99m)` / `value.AsDecimal()` (IEEE 754 `decimal32`, `decimal64`, `decimal128`) and `AmqpValue.FromArray(...)` containing `AmqpValueKind.List` items encode and decode natively in `AdaskoTheBeAsT.Hare.Core`.

---

## 3. Migrating from `RabbitMQ.Stream.Client` (Streams & Super Streams)

### Built-in Zero-Dependency Compression Codecs & LZ4 HC

`GZip`, `SnappyCompressionCodec`, and `Lz4CompressionCodec` (default: `Lz4CompressionLevel.Fast`, `Lz4BlockSize.Size64KiB`) are registered automatically on both `net10.0` and `net11.0` (plus Zstandard on `net11.0`). You do not need third-party compression packages:

```csharp
// Default options include GZip, Snappy, and LZ4 (plus Zstandard on net11.0)
var options = new StreamClientOptions();
```

- **Keeping a custom codec:** Any codec passed in `StreamClientOptions.CompressionCodecs` replaces the built-in codec with the same `StreamCompression` code.
- **Opting into LZ4 HC (higher ratio) or larger LZ4 block sizes (`64 KiB`–`4 MiB`):** Register a configured `Lz4CompressionCodec` instance. Frames stay on standard `StreamCompression.Lz4` (code `3`) and decompress seamlessly with default Hare consumers and official RabbitMQ Stream clients:

```csharp
var options = new StreamClientOptions
{
    CompressionCodecs =
    [
        new Lz4CompressionCodec(Lz4CompressionLevel.Level9, Lz4BlockSize.Size256KiB),
    ],
};
```

### Dynamic Super-Stream Partition Discovery

`SuperStreamProducer` and `SuperStreamConsumer` automatically discover partitions added to an existing super stream every **60 seconds** by default:

```csharp
// Producer: poll every 30s, or set TimeSpan.Zero for manual refresh only
await using var producer = await client.CreateSuperStreamProducerAsync(
    new SuperStreamProducerOptions("orders")
    {
        PartitionRefreshInterval = TimeSpan.FromSeconds(30),
    });

// Trigger discovery immediately after scaling partitions
IReadOnlyList<string> partitions = await producer.RefreshPartitionsAsync();
```

```csharp
// Consumer: same option on StreamConsumerOptions
await using var consumer = await client.ConsumeSuperStreamAsync(
    new StreamConsumerOptions("orders")
    {
        Name = "billing",
        Offset = StreamOffset.First,
        Tracking = StreamOffsetTracking.Automatic,
        PartitionRefreshInterval = TimeSpan.Zero, // manual refresh only
    },
    handler);

await consumer.RefreshPartitionsAsync();
```

If you write a custom `IPartitionRouter` that caches partition mappings, implement `IPartitionTopologyObserver` to invalidate cached state when partitions change (the built-in `BindingKeyPartitionRouter` already implements it):

```csharp
public sealed class CachingPartitionRouter : IPartitionRouter, IPartitionTopologyObserver
{
    public string Route(PartitionRoutingContext context) { /* ... */ }

    public void OnPartitionsChanged(ReadOnlyMemory<string> partitions)
    {
        // Clear or rebuild route caches using the updated partition list
    }
}
```

---

## 4. Built-in OAuth 2.0 Token Management (`OAuth2CredentialsProvider`)

Replace hand-rolled OAuth 2.0 token refreshers with `OAuth2CredentialsProvider` across AMQP 0-9-1, AMQP 1.0, and Streams:

```csharp
using var credentials = new OAuth2CredentialsProvider(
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
        Credentials = credentials,
    });
```

- By default, `CacheReuseRatio` is `0.75`, so concurrent connections share a valid token while `CredentialRefresher` (which refreshes connections at `0.80` of lifetime) obtains a fresh token before expiry.
- Dispose `OAuth2CredentialsProvider` when shutting down if it creates its own `HttpClient`, or pass a caller-managed `HttpClient` via `new OAuth2CredentialsProvider(options, httpClient)` (for example, from `IHttpClientFactory`).

---

## 5. Enabling OpenTelemetry Metrics & Distributed Tracing

All three clients emit metrics on the `Meter` and spans on the `ActivitySource` named **`"AdaskoTheBeAsT.Hare"`**:

```csharp
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics.AddMeter(HareDiagnosticNames.MeterName))
    .WithTracing(tracing => tracing.AddSource(HareDiagnosticNames.ActivitySourceName));
```

- When no listener is subscribed to `"AdaskoTheBeAsT.Hare"`, Hare skips span creation and header injection completely (zero allocations).
- When tracing is enabled, Hare injects W3C `traceparent` (and `tracestate` when set) into outgoing AMQP 0-9-1 headers and AMQP 1.0 / Streams `ApplicationProperties` without mutating caller-owned maps or messages.
- Caller-supplied `traceparent` headers are preserved rather than overwritten, so you can adopt built-in tracing incrementally and remove manual propagation glue code.
