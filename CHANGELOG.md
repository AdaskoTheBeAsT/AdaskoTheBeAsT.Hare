# Changelog

All notable changes to **AdaskoTheBeAsT.Hare** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Migrating from the official RabbitMQ .NET clients (`RabbitMQ.Client`, `RabbitMQ.AMQP.Client`, `RabbitMQ.Stream.Client`)? See the [Migration Guide](MIGRATION.md).

## [1.0.0] - 2026-12-29

### Added

#### Core Runtime, Transport & Dependency Injection (`AdaskoTheBeAsT.Hare.Core`, `AdaskoTheBeAsT.Hare.DependencyInjection`)
- Initial release of `AdaskoTheBeAsT.Hare.Core`, `AdaskoTheBeAsT.Hare.Amqp091`, `AdaskoTheBeAsT.Hare.Amqp`, `AdaskoTheBeAsT.Hare.Streams`, and `AdaskoTheBeAsT.Hare.DependencyInjection` targeting `net10.0` and `net11.0`, fully nullable-annotated and **Native AOT** compatible.
- Zero steady-state per-message allocations across publish, confirm, deliver, and settle paths (enforced by Release allocation tests across all three protocols).
- Bounded memory and predictable lifecycle guarantees: isolated socket read/write loops (user handlers never run on transport threads), bounded publish windows/prefetch/watermarks, `PublishOutcomeUnknownException` to distinguish lost connections from broker rejection, exponential-backoff reconnect with topology replay and consumer resume, and clean `DisposeAsync` waiting for in-flight handlers.
- Full `IServiceCollection` and keyed-service DI extensions (`AddHareAmqp091`, `AddHareAmqp`, `AddHareStreams`, and keyed overloads) with lazy connection startup, startup options validation, and async disposal.

#### AMQP 0-9-1 Client (`AdaskoTheBeAsT.Hare.Amqp091`)
- Built from the AMQP 0-9-1 protocol specification with `Amqp091Client`, `Amqp091Connection`, `Amqp091Channel`, `Amqp091Publisher`, and `Amqp091Consumer`.
- Supports publisher confirms, batch publishing, local channel transactions, automatic and manual acknowledgement (`Amqp091AcknowledgeMode`, `Amqp091Delivery.Receipt`), configurable handler error policy (`OnHandlerError`), and automatic topology and consumer recovery.

#### AMQP 1.0 Client (`AdaskoTheBeAsT.Hare.Amqp`)
- Built from the AMQP 1.0 specification for RabbitMQ 4.x with `AmqpClient`, `AmqpConnection`, management topology declarations (`AmqpClient.Management`), publishers, consumers, confirms, and batch publishing.
- **Local transactions:** `AmqpClient.BeginTransactionAsync`, `AmqpConnection.BeginTransactionAsync`, and `AmqpTransaction` (`PublishAsync`, `PublishBatchAsync`, `Accept`, `Discard`, `Requeue`, `CommitAsync`, `RollbackAsync`), plus transactional overloads on `AmqpPublisher` and `AmqpDelivery`.
- **Durable link recovery:** `LinkRecovery` and `LinkName` on `AmqpPublisherOptions` and `AmqpConsumerOptions` (plus `AmqpPublisher.LinkName` and `AmqpConsumer.LinkName`) to resume links across reconnects and reconcile unsettled deliveries via AMQP 1.0 attach unsettled maps.
- **Direct reply-to RPC:** `AmqpClient.CreateRequesterAsync`, `AmqpClient.CreateResponderAsync`, `AmqpRequester`, `AmqpRequesterOptions`, `AmqpResponder`, `AmqpResponderOptions`, and `AmqpRequestHandler` supporting RabbitMQ's `rabbitmq:volatile-queue` direct reply-to (or an explicit `ReplyToAddress`) with automatic correlation and reconnect survival.

#### Streams & Super-Streams Client (`AdaskoTheBeAsT.Hare.Streams`)
- Built from the RabbitMQ Stream binary protocol specification with `StreamClient`, `StreamTopology`, deduplicating `StreamProducer`, `StreamConsumer`, `SuperStreamProducer`, `SuperStreamConsumer`, Single Active Consumer, offset tracking, and NAT/container `AddressResolver`.
- **Built-in zero-dependency compression codecs:** Pure-managed `GZip`, `SnappyCompressionCodec` (`application/x-snappy-framed`, `StreamCompression.Snappy`), and `Lz4CompressionCodec` (LZ4 frame format, `StreamCompression.Lz4`) registered automatically on both `net10.0` and `net11.0`, plus built-in Zstandard on `net11.0`.
- **LZ4 HC & configurable block sizes:** `Lz4CompressionLevel` (`Fast`, lazy HC `Level3`–`Level9`, optimal-parsing HC `Level10`–`Level12`) and `Lz4BlockSize` (`Size64KiB`, `Size256KiB`, `Size1MiB`, `Size4MiB`) with 100% wire interoperability with standard RabbitMQ Stream clients and zero steady-state allocations.
- **Dynamic super-stream partition discovery:** Automatic discovery of partitions added to an existing super stream for `SuperStreamProducer` and `SuperStreamConsumer` via `PartitionRefreshInterval` (default `60s`, set `TimeSpan.Zero` to disable periodic polling), on-demand `RefreshPartitionsAsync()`, and `IPartitionTopologyObserver` (implemented by `BindingKeyPartitionRouter`).

#### OAuth 2.0 Token Client (`AdaskoTheBeAsT.Hare.Core`)
- `OAuth2CredentialsProvider`, `OAuth2CredentialsOptions`, and `OAuth2ClientAuthenticationMethod` (`FormBody` and `BasicHeader`) for authenticating with RabbitMQ's OAuth 2.0 plugin across AMQP 0-9-1, AMQP 1.0, and Streams.
- Supports `client_credentials` and `refresh_token` grant types, optional `scope`, `resource` (RFC 8707), `audience`, and custom `AdditionalParameters`.
- Includes thread-safe single-flight token fetching, configurable token reuse caching (`CacheReuseRatio`, default `0.75` to coordinate cleanly with `CredentialRefresher`), JWT `exp` claim fallback when `expires_in` is omitted, bounded response reads (`MaxResponseBytes`), and caller-owned or provider-owned `HttpClient` support.

#### OpenTelemetry Metrics & Distributed Tracing (`Core`, `Amqp091`, `Amqp`, `Streams`)
- Unified `Meter` and `ActivitySource` `"AdaskoTheBeAsT.Hare"` (`HareDiagnosticNames.MeterName` / `HareDiagnosticNames.ActivitySourceName`) across all three clients.
- Emits OpenTelemetry messaging `publish` (`ActivityKind.Producer`) and `process` (`ActivityKind.Consumer`) spans with semantic attributes (`messaging.system.name`, `messaging.operation.name`, `messaging.operation.type`, `messaging.destination.name`, `rabbitmq.destination.routing_key`, `messaging.message.id`, `messaging.message.conversation_id`, `messaging.message.body.size`, `messaging.batch.message_count`, `error.type`, and `hare.protocol`).
- Automatically propagates W3C `traceparent` and `tracestate` headers on outgoing messages (preserving caller-supplied trace headers without mutating caller maps) and links consumer spans to remote parent contexts, with zero allocation overhead when no listener is subscribed.

#### AMQP 1.0 Type System Completeness (`AdaskoTheBeAsT.Hare.Core`)
- Full AMQP 1.0 binary encoding and decoding, including IEEE 754 `decimal32`, `decimal64`, and `decimal128` (`AmqpWriter.WriteDecimal`, `AmqpReader.ReadDecimal`, `AmqpValue.FromDecimal`, `AmqpValue.AsDecimal`) and AMQP arrays whose elements are lists (`AmqpValue.FromArray`).

[1.0.0]: https://github.com/AdaskoTheBeAsT/AdaskoTheBeAsT.Hare/releases/tag/v1.0.0
