# Migration Guide: `1.0.0` to `1.1.0`

**AdaskoTheBeAsT.Hare `1.1.0`** is a **drop-in minor upgrade** from `1.0.0` with **no breaking API changes** across any package (`Core`, `Amqp091`, `Amqp`, `Streams`, `DependencyInjection`).

## 📋 Summary of Behavioral Changes

While all existing `1.0.0` code continues to compile and run unchanged, review these three new defaults before upgrading:

| Area | `1.0.0` Behavior | `1.1.0` Default | Action Needed |
| --- | --- | --- | --- |
| **Snappy & LZ4 Stream Codecs** | Not built in (threw `NotSupportedException` unless registered manually) | Built in automatically on `net10.0` and `net11.0` | Optional: remove third-party wrappers if desired. Custom entries in `CompressionCodecs` still override built-ins. |
| **Super-Stream Partitions** | Resolved once on producer/consumer creation | Refreshed every `60s` (`PartitionRefreshInterval`) + on demand | Set `PartitionRefreshInterval = TimeSpan.Zero` to disable periodic broker queries. |
| **Distributed Tracing** | Not emitted | Emitted when an `ActivityListener` / OpenTelemetry subscriber listens to `"AdaskoTheBeAsT.Hare"` | None if unsubscribed (zero overhead). If you already trace manually, see [section 3](#3-enabling-opentelemetry-distributed-tracing). |

---

## 1. Stream Compression: Dropping Custom Snappy / LZ4 Wrappers (or Enabling LZ4 HC)

In `1.0.0`, using `StreamCompression.Snappy` or `StreamCompression.Lz4` required registering custom `ICompressionCodec` implementations backed by third-party packages.

In `1.1.0`, `SnappyCompressionCodec` and `Lz4CompressionCodec` (default: `Lz4CompressionLevel.Fast`, `Lz4BlockSize.Size64KiB`) are registered automatically.

- **Keeping an existing custom codec:** No change needed. Any codec registered in `StreamClientOptions.CompressionCodecs` replaces the built-in codec with the same `StreamCompression` code.
- **Switching to Hare's built-in zero-dependency codecs:** Remove your custom wrapper registration and third-party compression package references:

```csharp
// 1.0.0
var options = new StreamClientOptions
{
    CompressionCodecs = [new MyThirdPartySnappyCodec(), new MyThirdPartyLz4Codec()],
};

// 1.1.0 (GZip, Snappy, LZ4 on net10.0/net11.0 + Zstandard on net11.0 are built in)
var options = new StreamClientOptions();
```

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

---

## 2. Dynamic Super-Stream Partition Discovery

`SuperStreamProducer` and `SuperStreamConsumer` now automatically discover partitions added to an existing super stream every **60 seconds** by default.

### Tuning or Disabling Periodic Discovery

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

### Custom Partition Routers That Cache Routes

If you wrote a custom `IPartitionRouter` that caches partition mappings, implement `IPartitionTopologyObserver` to invalidate cached state when partitions change (the built-in `BindingKeyPartitionRouter` already implements it):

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

## 3. Enabling OpenTelemetry Distributed Tracing

All three clients emit spans on the `ActivitySource` named `"AdaskoTheBeAsT.Hare"` (`HareDiagnosticNames.ActivitySourceName`).

### Subscribe with OpenTelemetry

```csharp
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics.AddMeter(HareDiagnosticNames.MeterName))
    .WithTracing(tracing => tracing.AddSource(HareDiagnosticNames.ActivitySourceName));
```

### Notes for Apps With Existing Manual Trace Propagation

- When no listener is subscribed to `"AdaskoTheBeAsT.Hare"`, Hare skips span creation and header injection completely (zero allocations).
- When tracing is enabled, Hare injects W3C `traceparent` (and `tracestate` when set) into outgoing AMQP 0-9-1 headers and AMQP 1.0 / Streams `ApplicationProperties` without mutating caller-owned maps or messages.
- If your application already sets `traceparent` explicitly on a message, Hare preserves your header rather than overwriting it. Once you enable `AddSource(HareDiagnosticNames.ActivitySourceName)`, you can remove manual propagation glue code.

---

## 4. Migrating Custom OAuth 2.0 Providers to `OAuth2CredentialsProvider`

If you implemented a custom `ICredentialsProvider` to fetch tokens for RabbitMQ's OAuth 2.0 plugin in `1.0.0`, you can replace it with `OAuth2CredentialsProvider`:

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

- By default, `CacheReuseRatio` is `0.75`, so concurrent connections share a valid token while `CredentialRefresher` (which refreshes connections at `0.80` of lifetime) is guaranteed to obtain a fresh token before expiry.
- Dispose `OAuth2CredentialsProvider` when shutting down if it creates its own `HttpClient`, or pass a caller-managed `HttpClient` via `new OAuth2CredentialsProvider(options, httpClient)` (for example, from `IHttpClientFactory`).

---

## 5. Adopting New AMQP 1.0 Capabilities

All new AMQP 1.0 capabilities in `1.1.0` are strictly opt-in:

### Local Transactions

```csharp
await using var tx = await client.BeginTransactionAsync();
await tx.PublishAsync(publisher, "event-1"u8.ToArray());
await tx.PublishAsync(publisher, "event-2"u8.ToArray());
await tx.CommitAsync(); // Disposing before CommitAsync rolls back automatically
```

Consumers can also settle deliveries atomically within a transaction via `tx.Accept(delivery)`, `tx.Discard(delivery)`, or `tx.Requeue(delivery)`.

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

`AmqpValue.FromDecimal(19.99m)` / `value.AsDecimal()` (IEEE 754 `decimal32`, `decimal64`, `decimal128`) and `AmqpValue.FromArray(...)` containing `AmqpValueKind.List` items now encode and decode natively in `AdaskoTheBeAsT.Hare.Core` without throwing `NotSupportedException`.
