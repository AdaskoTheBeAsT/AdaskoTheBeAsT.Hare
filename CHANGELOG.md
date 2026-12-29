# Changelog

All notable changes to **AdaskoTheBeAsT.Hare** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Upgrading from `1.0.0`? See the [Migration Guide (1.0.0 to 1.1.0)](MIGRATION.md).

## [1.1.0] - 2026-12-29

### Added

#### 🔐 OAuth 2.0 Token Client (`AdaskoTheBeAsT.Hare.Core`)
- Added `OAuth2CredentialsProvider`, `OAuth2CredentialsOptions`, and `OAuth2ClientAuthenticationMethod` (`FormBody` and `BasicHeader`) for authenticating with RabbitMQ's OAuth 2.0 plugin across AMQP 0-9-1, AMQP 1.0, and Streams.
- Supports `client_credentials` and `refresh_token` grant types, optional `scope`, `resource` (RFC 8707), `audience`, and custom `AdditionalParameters`.
- Includes thread-safe single-flight token fetching, configurable token reuse caching (`CacheReuseRatio`, default `0.75` to coordinate cleanly with `CredentialRefresher`), JWT `exp` claim fallback when `expires_in` is omitted, bounded response reads (`MaxResponseBytes`), and caller-owned or provider-owned `HttpClient` support.

#### 🔭 OpenTelemetry Distributed Tracing (`Core`, `Amqp091`, `Amqp`, `Streams`)
- Added `HareTracing` and `ActivitySource` `"AdaskoTheBeAsT.Hare"` (`HareDiagnosticNames.ActivitySourceName`) across all three clients.
- Emits OpenTelemetry messaging `publish` (`ActivityKind.Producer`) and `process` (`ActivityKind.Consumer`) spans with semantic attributes (`messaging.system.name`, `messaging.operation.name`, `messaging.operation.type`, `messaging.destination.name`, `rabbitmq.destination.routing_key`, `messaging.message.id`, `messaging.message.conversation_id`, `messaging.message.body.size`, `messaging.batch.message_count`, `error.type`, and `hare.protocol`).
- Automatically propagates W3C `traceparent` and `tracestate` headers on outgoing messages (preserving caller-supplied trace headers without mutating caller maps) and links consumer spans to remote parent contexts.
- Guards hot paths with `ActivitySource.HasListeners()` so untraced messaging has zero allocation overhead.

#### 🔄 AMQP 1.0 Transactions, Durable Link Recovery & Direct Reply-To RPC (`AdaskoTheBeAsT.Hare.Amqp`)
- **Local transactions:** Added `AmqpClient.BeginTransactionAsync`, `AmqpConnection.BeginTransactionAsync`, and `AmqpTransaction` (`PublishAsync`, `PublishBatchAsync`, `Accept`, `Discard`, `Requeue`, `CommitAsync`, `RollbackAsync`), along with transactional overloads on `AmqpPublisher` and `AmqpDelivery`.
- **Durable link recovery:** Added `LinkRecovery` and `LinkName` on `AmqpPublisherOptions` and `AmqpConsumerOptions` (plus `AmqpPublisher.LinkName` and `AmqpConsumer.LinkName`) to resume links across reconnects and reconcile unsettled deliveries via AMQP 1.0 attach unsettled maps.
- **Direct reply-to RPC:** Added `AmqpClient.CreateRequesterAsync`, `AmqpClient.CreateResponderAsync`, `AmqpRequester`, `AmqpRequesterOptions`, `AmqpResponder`, `AmqpResponderOptions`, and `AmqpRequestHandler` supporting RabbitMQ's `rabbitmq:volatile-queue` direct reply-to (or an explicit `ReplyToAddress`) with automatic correlation and reconnect survival.

#### 🗜️ Built-in Stream Compression Codecs & LZ4 HC (`AdaskoTheBeAsT.Hare.Streams`)
- Added zero-dependency, pure-managed `SnappyCompressionCodec` (`application/x-snappy-framed`, `StreamCompression.Snappy`) and `Lz4CompressionCodec` (LZ4 frame format, `StreamCompression.Lz4`) registered automatically on both `net10.0` and `net11.0`.
- Added `Lz4CompressionLevel` (`Fast`, lazy HC `Level3`–`Level9`, and optimal-parsing HC `Level10`–`Level12`) and `Lz4BlockSize` (`Size64KiB`, `Size256KiB`, `Size1MiB`, `Size4MiB`) to `Lz4CompressionCodec`, maintaining 100% wire interoperability with standard RabbitMQ Stream clients and zero steady-state allocations.

#### 🌊 Dynamic Super-Stream Partition Discovery (`AdaskoTheBeAsT.Hare.Streams`)
- Added automatic discovery of partitions added to an existing super stream for both `SuperStreamProducer` and `SuperStreamConsumer`.
- Added `PartitionRefreshInterval` (default `60s`, set `TimeSpan.Zero` to disable periodic polling) on `SuperStreamProducerOptions` and `StreamConsumerOptions`, plus on-demand `RefreshPartitionsAsync()` on `SuperStreamProducer` and `SuperStreamConsumer`.
- Added `IPartitionTopologyObserver` (implemented by `BindingKeyPartitionRouter`) so partition routers can react to topology changes and invalidate cached routes.

#### 🧮 AMQP 1.0 Type System Completeness (`AdaskoTheBeAsT.Hare.Core`)
- Added IEEE 754 `decimal32`, `decimal64`, and `decimal128` encoding and decoding (`AmqpWriter.WriteDecimal`, `AmqpReader.ReadDecimal`, `AmqpValue.FromDecimal`, `AmqpValue.AsDecimal`).
- Added encoding and decoding support for AMQP arrays whose elements are lists (`AmqpValue.FromArray`).

### Changed
- Updated `README.md` with full `1.1.0` capabilities, feature matrix, quick-start guides, and documentation links.
- Added [MIGRATION.md](MIGRATION.md) for upgrading from `1.0.0` to `1.1.0`.

## [1.0.0] - 2026-12-29

### Added
- Initial release of `AdaskoTheBeAsT.Hare.Core`, `AdaskoTheBeAsT.Hare.Amqp091`, `AdaskoTheBeAsT.Hare.Amqp`, `AdaskoTheBeAsT.Hare.Streams`, and `AdaskoTheBeAsT.Hare.DependencyInjection` targeting `net10.0` and `net11.0` with Native AOT compatibility and zero steady-state per-message allocations.

[1.1.0]: https://github.com/AdaskoTheBeAsT/AdaskoTheBeAsT.Hare/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/AdaskoTheBeAsT/AdaskoTheBeAsT.Hare/releases/tag/v1.0.0
