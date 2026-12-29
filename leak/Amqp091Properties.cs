//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091ClientOptions.cs
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Settings of <see cref="Amqp091Client"/>.</summary>
public sealed record Amqp091ClientOptions
{
    private const int DefaultPort = 5672;
    private const int SmallestFrameSize = 4096;

    /// <summary>
    /// Gets the nodes of the cluster. The client starts with a random one and tries the others when it does not work.
    /// </summary>
    public IReadOnlyList<HareEndpoint> Endpoints { get; init; } = [new HareEndpoint("localhost", DefaultPort)];

    public string VirtualHost { get; init; } = "/";

    /// <summary>Gets the source of the user name and the password. It is asked for every connection attempt.</summary>
    public ICredentialsProvider Credentials { get; init; } = new StaticCredentialsProvider("guest", "guest");

    /// <summary>Gets the SASL mechanisms in the order of preference.</summary>
    public IReadOnlyList<ISaslMechanism> SaslMechanisms { get; init; } = Core.Security.SaslMechanisms.Default;

    /// <summary>Gets the name that the management UI shows for the connection.</summary>
    public string? ClientName { get; init; }

    /// <summary>Gets the TLS settings, or <see langword="null"/> for a connection without TLS.</summary>
    public TlsOptions? Tls { get; init; }

    /// <summary>
    /// Gets the heartbeat timeout in whole seconds. The broker may lower it. <see cref="TimeSpan.Zero"/> switches
    /// heartbeats off.
    /// </summary>
    public TimeSpan Heartbeat { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Gets the time for connecting to one endpoint, including the login.</summary>
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets the time to wait for the answer to a request such as a queue declaration.</summary>
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Gets the time that each step of a graceful close may take: running handlers, open confirms, and the goodbye of
    /// the broker.
    /// </summary>
    public TimeSpan CloseTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>Gets the policy for connecting and subscribing again.</summary>
    public IReconnectPolicy ReconnectPolicy { get; init; } = new ExponentialBackoffReconnectPolicy();

    /// <summary>Gets the factory for connections, or <see langword="null"/> for TCP. Tests can replace it.</summary>
    public ITransportFactory? TransportFactory { get; init; }

    /// <summary>Gets the number of queued output bytes from which publishers have to wait.</summary>
    public int OutputHighWaterMark { get; init; } = 1024 * 1024;

    /// <summary>Gets the largest frame. The broker may lower it.</summary>
    public int MaxFrameSize { get; init; } = 128 * 1024;

    /// <summary>Gets the largest number of open channels per connection. The broker may lower it.</summary>
    public int MaxChannels { get; init; } = 2047;

    /// <summary>Gets the largest body that is accepted from the broker. A larger one closes the connection.</summary>
    public int MaxMessageSize { get; init; } = 512 * 1024 * 1024;

    /// <summary>
    /// Gets the function that declares the queues, exchanges and bindings. It runs on its own channel after every
    /// connect, so it must be repeatable.
    /// </summary>
    public Func<IAmqp091Topology, CancellationToken, ValueTask>? Topology { get; init; }

    /// <summary>
    /// Creates options from an address such as <c>amqps://user:password@host/vhost</c>. Change the rest with a
    /// <see langword="with"/> expression.
    /// </summary>
    public static Amqp091ClientOptions FromUri(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);
        var parsed = ConnectionUri.Parse(uri.OriginalString);
        var options = new Amqp091ClientOptions
        {
            Endpoints = [parsed.Endpoint],
            VirtualHost = parsed.VirtualHost,
            Tls = parsed.UseTls ? new TlsOptions() : null,
        };
        return parsed.UserName is null
            ? options
            : options with { Credentials = new StaticCredentialsProvider(parsed.UserName, parsed.Password ?? string.Empty) };
    }

    /// <summary>Throws an <see cref="ArgumentException"/> when a value cannot work.</summary>
    public void Validate()
    {
        ArgumentNullException.ThrowIfNull(Endpoints);
        if (Endpoints.Count == 0)
        {
            throw new ArgumentException("At least one endpoint is needed.", nameof(Endpoints));
        }

        ArgumentNullException.ThrowIfNull(VirtualHost);
        ArgumentNullException.ThrowIfNull(Credentials);
        ArgumentNullException.ThrowIfNull(SaslMechanisms);
        if (SaslMechanisms.Count == 0)
        {
            throw new ArgumentException("At least one SASL mechanism is needed.", nameof(SaslMechanisms));
        }

        ArgumentNullException.ThrowIfNull(ReconnectPolicy);
        ArgumentOutOfRangeException.ThrowIfLessThan(Heartbeat, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(Heartbeat.TotalSeconds, ushort.MaxValue, nameof(Heartbeat));
        ValidateTimeout(ConnectTimeout, nameof(ConnectTimeout));
        ValidateTimeout(RequestTimeout, nameof(RequestTimeout));
        ValidateTimeout(CloseTimeout, nameof(CloseTimeout));
        ArgumentOutOfRangeException.ThrowIfLessThan(OutputHighWaterMark, SmallestFrameSize);
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxFrameSize, SmallestFrameSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxChannels);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxChannels, ushort.MaxValue);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxMessageSize);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxMessageSize, Array.MaxLength);
    }

    private static void ValidateTimeout(TimeSpan value, string name)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero, name);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(value.TotalMilliseconds, int.MaxValue, name);
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091ChannelOptions.cs
using System;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Settings of an <see cref="Amqp091Channel"/>.</summary>
public sealed record Amqp091ChannelOptions
{
    private const int LargestWindow = 1 << 20;

    /// <summary>
    /// Gets a value indicating whether the broker confirms every message. It must be <see langword="false"/> for
    /// transactions.
    /// </summary>
    public bool PublisherConfirms { get; init; } = true;

    /// <summary>Gets the number of messages that may wait for a confirm. Further publishes wait for a free place.</summary>
    public int MaxUnconfirmed { get; init; } = 1024;

    /// <summary>Throws an <see cref="ArgumentException"/> when a value cannot work.</summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxUnconfirmed);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxUnconfirmed, LargestWindow);
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091ConsumerOptions.cs
using System;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Settings of a consumer.</summary>
public sealed record Amqp091ConsumerOptions
{
    /// <summary>Gets the queue to read.</summary>
    public required string Queue { get; init; }

    /// <summary>
    /// Gets the number of messages that the broker sends ahead. Without acknowledgement it is the size of the local
    /// queue. When that is full, the connection stops reading, which holds up everything else on it.
    /// </summary>
    public ushort Prefetch { get; init; } = 100;

    /// <summary>Gets the number of handlers that run at the same time. Only 1 keeps the order of the queue.</summary>
    public int Concurrency { get; init; } = 1;

    public Amqp091AcknowledgeMode AcknowledgeMode { get; init; }

    /// <summary>Gets what happens to a message whose handler failed. Manual acknowledgement ignores it.</summary>
    public Amqp091HandlerErrorAction OnHandlerError { get; init; }

    /// <summary>Gets a value indicating whether no other consumer may read the queue.</summary>
    public bool Exclusive { get; init; }

    /// <summary>Gets additional arguments, for example <c>x-priority</c> or <c>x-stream-offset</c>.</summary>
    public AmqpMap? Arguments { get; init; }

    /// <summary>Gets the name of the consumer, or <see langword="null"/> for a random one.</summary>
    public string? ConsumerTag { get; init; }

    /// <summary>Throws an <see cref="ArgumentException"/> when a value cannot work.</summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrEmpty(Queue);
        ArgumentOutOfRangeException.ThrowIfZero(Prefetch);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(Concurrency);
        if (!Enum.IsDefined(AcknowledgeMode))
        {
            throw new ArgumentOutOfRangeException(nameof(AcknowledgeMode), AcknowledgeMode, "The mode is not known.");
        }

        if (!Enum.IsDefined(OnHandlerError))
        {
            throw new ArgumentOutOfRangeException(nameof(OnHandlerError), OnHandlerError, "The action is not known.");
        }

        if (ConsumerTag is not null)
        {
            ArgumentException.ThrowIfNullOrEmpty(ConsumerTag);
        }
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091AcknowledgeMode.cs
namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Who acknowledges the messages of a consumer.</summary>
public enum Amqp091AcknowledgeMode
{
    /// <summary>The client acknowledges a message after its handler returned, unless the handler settled it.</summary>
    OnSuccess = 0,

    /// <summary>The application settles every message. It can do so after the handler returned.</summary>
    Manual = 1,

    /// <summary>
    /// The broker counts a message as acknowledged when it sends it. Messages that are on their way when the connection
    /// breaks are lost.
    /// </summary>
    None = 2,
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091HandlerErrorAction.cs
namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>What to do with a message whose handler threw an exception.</summary>
public enum Amqp091HandlerErrorAction
{
    /// <summary>
    /// The message goes back to the queue and is delivered again, possibly at once. A quorum queue counts the attempts
    /// and drops the message or dead-letters it after its delivery limit.
    /// </summary>
    Requeue = 0,

    /// <summary>The queue drops the message, or sends it to its dead letter exchange.</summary>
    Discard = 1,
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091MessageHandler.cs
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Handles one message.</summary>
/// <param name="delivery">The message. It is valid only until the returned task finishes.</param>
/// <param name="cancellationToken">Canceled when a closing consumer has waited long enough for the handler.</param>
public delegate ValueTask Amqp091MessageHandler(Amqp091Delivery delivery, CancellationToken cancellationToken);
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091QueueInfo.cs
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>The answer to a queue declaration.</summary>
/// <param name="Name">The name of the queue, which the broker chose when none was given.</param>
/// <param name="MessageCount">The number of messages that are ready for delivery.</param>
/// <param name="ConsumerCount">The number of consumers.</param>
[StructLayout(LayoutKind.Auto)]
public readonly record struct Amqp091QueueInfo(string Name, long MessageCount, long ConsumerCount);
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091ExchangeType.cs
namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>The exchange types that every broker has. Plugins add more, so a type is a string.</summary>
public static class Amqp091ExchangeType
{
    public const string Direct = "direct";

    public const string Fanout = "fanout";

    public const string Topic = "topic";

    public const string Headers = "headers";
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/IAmqp091Publisher.cs
using System;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Publishes messages.</summary>
public interface IAmqp091Publisher
{
    /// <summary>
    /// Publishes a message. With publisher confirms, the returned task finishes when the broker has accepted it. The
    /// token stops only the waiting, so a canceled message can still arrive.
    /// </summary>
    /// <param name="exchange">The exchange, or an empty string for the default exchange.</param>
    /// <param name="routingKey">The routing key. For the default exchange it is the name of the queue.</param>
    /// <param name="body">The content. It must not change until the returned task finishes.</param>
    /// <param name="properties">The properties, if there are any.</param>
    /// <param name="mandatory">
    /// Whether the publish fails with <see cref="Amqp091MessageReturnedException"/> when no queue gets the message.
    /// </param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    ValueTask PublishAsync(
        string exchange,
        string routingKey,
        ReadOnlyMemory<byte> body,
        Amqp091Properties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Publishes several messages in order and waits for all of them. It fails with the first failure, while the other
    /// messages of the batch can still be accepted.
    /// </summary>
    ValueTask PublishAsync(
        ReadOnlyMemory<Amqp091OutgoingMessage> messages,
        CancellationToken cancellationToken = default);
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/IAmqp091Acknowledger.cs
namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Settles deliveries by their number. The calls only queue a frame, so they never wait.</summary>
public interface IAmqp091Acknowledger
{
    /// <summary>Tells the broker that a message was processed.</summary>
    /// <param name="deliveryTag">The number of the delivery. Zero together with <paramref name="multiple"/> means all.</param>
    /// <param name="multiple">Whether every earlier unsettled delivery of the channel is meant too.</param>
    void Ack(ulong deliveryTag, bool multiple = false);

    /// <summary>Tells the broker that a message was not processed.</summary>
    /// <param name="deliveryTag">The number of the delivery. Zero together with <paramref name="multiple"/> means all.</param>
    /// <param name="multiple">Whether every earlier unsettled delivery of the channel is meant too.</param>
    /// <param name="requeue">Whether the message goes back to the queue. Otherwise it is dropped or dead-lettered.</param>
    void Nack(ulong deliveryTag, bool multiple = false, bool requeue = true);

    /// <summary>
    /// Tells the broker that processing one message failed. Unlike <see cref="Nack"/>, a quorum queue counts it
    /// towards the delivery limit.
    /// </summary>
    /// <param name="deliveryTag">The number of the delivery.</param>
    /// <param name="requeue">Whether the message goes back to the queue. Otherwise it is dropped or dead-lettered.</param>
    void Reject(ulong deliveryTag, bool requeue = true);
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/IAmqp091Consumer.cs
using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// A running consumer. Disposing it stops new deliveries, waits for the running handlers and gives the messages that
/// were not handled back to the broker. Do not dispose it from its own handler, because the two would wait for each
/// other until the close timeout.
/// </summary>
public interface IAmqp091Consumer : IAsyncDisposable
{
    string ConsumerTag { get; }

    /// <summary>
    /// Gets a task that finishes, without an error, when the consumer has ended and its last handler has returned.
    /// </summary>
    Task Completion { get; }

    /// <summary>Gets why the consumer ended, or <see langword="null"/> while it runs or when it was disposed.</summary>
    HareException? CloseReason { get; }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/IAmqp091Topology.cs
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Declares and removes queues, exchanges and bindings.</summary>
/// <remarks>
/// A request that the broker refuses closes the channel. It ends with an <see cref="Amqp091BrokerException"/>, and the
/// next operation needs a new channel.
/// </remarks>
public interface IAmqp091Topology
{
    /// <summary>Creates a queue, or checks that an existing one has the same settings.</summary>
    /// <param name="queue">The name, or an empty string to let the broker choose one.</param>
    /// <param name="durable">Whether the queue survives a restart of the broker.</param>
    /// <param name="exclusive">Whether only this connection may use the queue. It is deleted with the connection.</param>
    /// <param name="autoDelete">Whether the queue is deleted after its last consumer left.</param>
    /// <param name="arguments">Additional settings, for example <c>x-queue-type</c>.</param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    Task<Amqp091QueueInfo> QueueDeclareAsync(
        string queue,
        bool durable = true,
        bool exclusive = false,
        bool autoDelete = false,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    /// <summary>Checks that a queue exists and returns its counters.</summary>
    Task<Amqp091QueueInfo> QueueDeclarePassiveAsync(string queue, CancellationToken cancellationToken = default);

    Task QueueBindAsync(
        string queue,
        string exchange,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    Task QueueUnbindAsync(
        string queue,
        string exchange,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    /// <summary>Removes the messages that are ready for delivery and returns their number.</summary>
    Task<long> QueuePurgeAsync(string queue, CancellationToken cancellationToken = default);

    /// <summary>Deletes a queue and returns the number of messages that were deleted with it.</summary>
    /// <param name="queue">The name. A queue that does not exist is not an error.</param>
    /// <param name="ifUnused">Whether to refuse when the queue has consumers.</param>
    /// <param name="ifEmpty">Whether to refuse when the queue has messages.</param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    Task<long> QueueDeleteAsync(
        string queue,
        bool ifUnused = false,
        bool ifEmpty = false,
        CancellationToken cancellationToken = default);

    /// <summary>Creates an exchange, or checks that an existing one has the same settings.</summary>
    /// <param name="exchange">The name.</param>
    /// <param name="type">The type, for example <see cref="Amqp091ExchangeType.Topic"/>.</param>
    /// <param name="durable">Whether the exchange survives a restart of the broker.</param>
    /// <param name="autoDelete">Whether the exchange is deleted after its last binding was removed.</param>
    /// <param name="isInternal">Whether only other exchanges, and not clients, may publish to it.</param>
    /// <param name="arguments">Additional settings, for example <c>alternate-exchange</c>.</param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    Task ExchangeDeclareAsync(
        string exchange,
        string type,
        bool durable = true,
        bool autoDelete = false,
        bool isInternal = false,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    /// <summary>Checks that an exchange exists.</summary>
    Task ExchangeDeclarePassiveAsync(string exchange, CancellationToken cancellationToken = default);

    Task ExchangeBindAsync(
        string destination,
        string source,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    Task ExchangeUnbindAsync(
        string destination,
        string source,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default);

    /// <summary>Deletes an exchange. One that does not exist is not an error.</summary>
    /// <param name="exchange">The name.</param>
    /// <param name="ifUnused">Whether to refuse when the exchange has bindings.</param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    Task ExchangeDeleteAsync(string exchange, bool ifUnused = false, CancellationToken cancellationToken = default);
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091DeliveryReceipt.cs
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// Settles a delivery after its handler returned. Unlike the delivery, it stays valid. Use it with
/// <see cref="Amqp091AcknowledgeMode.Manual"/>.
/// </summary>
/// <param name="Channel">The channel that received the message.</param>
/// <param name="DeliveryTag">The number of the delivery on that channel.</param>
[StructLayout(LayoutKind.Auto)]
public readonly record struct Amqp091DeliveryReceipt(IAmqp091Acknowledger Channel, ulong DeliveryTag)
{
    /// <summary>Tells the broker that the message was processed.</summary>
    public void Ack() => Channel.Ack(DeliveryTag);

    /// <summary>Tells the broker that the message was not processed.</summary>
    public void Nack(bool requeue = true) => Channel.Nack(DeliveryTag, multiple: false, requeue);

    /// <summary>Tells the broker that processing failed, which counts towards the delivery limit of a quorum queue.</summary>
    public void Reject(bool requeue = true) => Channel.Reject(DeliveryTag, requeue);
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091Delivery.cs
using System;
using AdaskoTheBeAsT.Hare.Amqp091.Channels;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// A received message. The object and its body are reused for the next message, so they are valid only until the
/// handler returns. Copy what is needed longer, and use <see cref="Receipt"/> to settle later.
/// </summary>
public sealed class Amqp091Delivery
{
    private readonly IAmqp091Acknowledger _acknowledger;
    private readonly Action<HareProtocolException>? _onMalformed;
    private InboundMessage _message;
    private ReadOnlyMemory<byte> _body;
    private Amqp091Properties? _properties;

    internal Amqp091Delivery(IAmqp091Acknowledger acknowledger, Action<HareProtocolException>? onMalformed)
    {
        _acknowledger = acknowledger;
        _onMalformed = onMalformed;
    }

    public string ConsumerTag => _message.Method.ConsumerTag;

    /// <summary>Gets the number of the delivery on its channel.</summary>
    public ulong DeliveryTag => _message.Method.DeliveryTag;

    /// <summary>Gets a value indicating whether the broker delivered the message before.</summary>
    public bool Redelivered => _message.Method.Redelivered;

    public string Exchange => _message.Method.Exchange;

    public string RoutingKey => _message.Method.RoutingKey;

    /// <summary>Gets the content. Its memory is reused after the handler returned.</summary>
    public ReadOnlyMemory<byte> Body => _body;

    /// <summary>Gets the properties. They are decoded when they are read for the first time.</summary>
    public Amqp091Properties Properties => _properties ??= DecodeProperties();

    /// <summary>Gets a value indicating whether the message was settled through this object.</summary>
    public bool IsSettled { get; private set; }

    /// <summary>Gets a value that can settle the message after the handler returned.</summary>
    public Amqp091DeliveryReceipt Receipt => new(_acknowledger, DeliveryTag);

    /// <summary>Creates a delivery for the test of a handler.</summary>
    /// <param name="exchange">The exchange.</param>
    /// <param name="routingKey">The routing key.</param>
    /// <param name="body">The content.</param>
    /// <param name="properties">The properties.</param>
    /// <param name="acknowledger">Receives the calls that settle the message.</param>
    /// <param name="deliveryTag">The number that <paramref name="acknowledger"/> gets.</param>
    /// <param name="redelivered">Whether the message was delivered before.</param>
    public static Amqp091Delivery Create(
        string exchange,
        string routingKey,
        ReadOnlyMemory<byte> body,
        Amqp091Properties properties,
        IAmqp091Acknowledger acknowledger,
        ulong deliveryTag = 1,
        bool redelivered = false)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        ArgumentNullException.ThrowIfNull(properties);
        ArgumentNullException.ThrowIfNull(acknowledger);
        var method = new ContentMethod(ContentKind.Delivery)
        {
            Exchange = exchange,
            RoutingKey = routingKey,
            DeliveryTag = deliveryTag,
            Redelivered = redelivered,
        };
        return new Amqp091Delivery(acknowledger, onMalformed: null)
        {
            _message = new InboundMessage(method, default, default),
            _body = body,
            _properties = properties,
        };
    }

    /// <summary>
    /// Tells the broker that the message was processed. A second attempt to settle the message throws an
    /// <see cref="InvalidOperationException"/>.
    /// </summary>
    public void Ack()
    {
        _acknowledger.Ack(DeliveryTag);
        IsSettled = true;
    }

    /// <summary>Tells the broker that the message was not processed.</summary>
    /// <param name="requeue">Whether the message goes back to the queue. Otherwise it is dropped or dead-lettered.</param>
    public void Nack(bool requeue = true)
    {
        _acknowledger.Nack(DeliveryTag, multiple: false, requeue);
        IsSettled = true;
    }

    /// <summary>
    /// Tells the broker that processing failed. Unlike <see cref="Nack"/>, a quorum queue counts it towards the
    /// delivery limit.
    /// </summary>
    /// <param name="requeue">Whether the message goes back to the queue. Otherwise it is dropped or dead-lettered.</param>
    public void Reject(bool requeue = true)
    {
        _acknowledger.Reject(DeliveryTag, requeue);
        IsSettled = true;
    }

    internal void Assign(in InboundMessage message)
    {
        _message = message;
        _body = message.Body.Memory;
        _properties = null;
        IsSettled = false;
    }

    internal void Clear()
    {
        _message = default;
        _body = default;
        _properties = null;
    }

    private Amqp091Properties DecodeProperties()
    {
        try
        {
            return PropertiesCodec.Read(_message.Properties.Memory.Span);
        }
        catch (HareProtocolException exception)
        {
            _onMalformed?.Invoke(exception);
            throw;
        }
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/ContentKind.cs
namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>Which method a message came with.</summary>
internal enum ContentKind
{
    None = 0,
    Delivery = 1,
    GetReply = 2,
    Return = 3,
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/ContentMethod.cs
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>The arguments of a method that is followed by a message.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct ContentMethod
{
    public ContentMethod(ContentKind kind)
    {
        Kind = kind;
    }

    public ContentKind Kind { get; }

    public string ConsumerTag { get; init; } = string.Empty;

    public string Exchange { get; init; } = string.Empty;

    public string RoutingKey { get; init; } = string.Empty;

    public ulong DeliveryTag { get; init; }

    public bool Redelivered { get; init; }

    /// <summary>Gets the messages left in the queue, for <see cref="ContentKind.GetReply"/>.</summary>
    public uint MessageCount { get; init; }

    /// <summary>Gets the reason, for <see cref="ContentKind.Return"/>.</summary>
    public ushort ReplyCode { get; init; }

    /// <summary>Gets the reason in words, for <see cref="ContentKind.Return"/>.</summary>
    public string ReplyText { get; init; } = string.Empty;
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/BlockSegment.cs
using System;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>A part of a <see cref="ReceiveBlock"/> that holds one reference to it.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct BlockSegment
{
    private readonly ReceiveBlock? _block;
    private readonly int _start;
    private readonly int _length;

    /// <summary>Creates a segment that takes over one reference of the caller.</summary>
    public BlockSegment(ReceiveBlock block, int start, int length)
    {
        _block = block;
        _start = start;
        _length = length;
    }

    public ReadOnlyMemory<byte> Memory => _block is null ? default : _block.GetMemory(_start, _length);

    /// <summary>Adds a reference for a part of a received frame.</summary>
    public static BlockSegment Retain(ReceivedFrame frame, int start, int length)
    {
        frame.Block.Retain();
        return new BlockSegment(frame.Block, frame.Start + start, length);
    }

    public void Release() => _block?.Release();
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/InboundMessage.cs
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>A complete message. Whoever holds it must call <see cref="Release"/> exactly once.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct InboundMessage
{
    public InboundMessage(in ContentMethod method, BlockSegment properties, BlockSegment body)
    {
        Method = method;
        Properties = properties;
        Body = body;
    }

    public ContentMethod Method { get; }

    /// <summary>Gets the encoded properties, starting with their flags.</summary>
    public BlockSegment Properties { get; }

    public BlockSegment Body { get; }

    public void Release()
    {
        Properties.Release();
        Body.Release();
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/ContentAssembler.cs
using System.Globalization;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>
/// Builds a message from its method, header and body frames. A body in one frame is not copied. The channel serializes
/// access.
/// </summary>
internal sealed class ContentAssembler
{
    private const int FixedHeaderLength = 12;

    private readonly int _maxMessageSize;
    private ContentMethod _method;
    private BlockSegment _properties;
    private ReceiveBlock? _body;
    private bool _hasHeader;
    private int _bodySize;
    private int _filled;

    public ContentAssembler(int maxMessageSize)
    {
        _maxMessageSize = maxMessageSize;
    }

    /// <summary>Gets a value indicating whether no message is on its way, so a method may come next.</summary>
    public bool IsIdle => _method.Kind == ContentKind.None;

    public void Begin(in ContentMethod method) => _method = method;

    /// <summary>Handles a header frame. Returns <see langword="true"/> when the message has no body.</summary>
    public bool TryAddHeader(ReceivedFrame frame, out InboundMessage message)
    {
        if (IsIdle || _hasHeader)
        {
            throw new HareProtocolException("The broker sent a content header that belongs to no message.");
        }

        var payloadLength = frame.Length - FrameTypes.Overhead;
        var reader = new WireReader(frame.Span.Slice(FrameTypes.HeaderSize, payloadLength));
        var classId = reader.ReadUInt16();
        _ = reader.ReadUInt16();
        var bodySize = reader.ReadUInt64();
        if (classId != MethodIds.BasicClass)
        {
            throw new HareProtocolException(string.Create(
                CultureInfo.InvariantCulture,
                $"The broker sent a content header for class {classId}."));
        }

        if (bodySize > (ulong)_maxMessageSize)
        {
            throw new HareProtocolException(string.Create(
                CultureInfo.InvariantCulture,
                $"The broker sent a message of {bodySize} bytes. The limit of this client is {_maxMessageSize}."));
        }

        _properties = BlockSegment.Retain(
            frame,
            FrameTypes.HeaderSize + FixedHeaderLength,
            payloadLength - FixedHeaderLength);
        _hasHeader = true;
        _bodySize = (int)bodySize;
        _filled = 0;
        return TryFinish(default, _bodySize == 0, out message);
    }

    /// <summary>Handles a body frame. Returns <see langword="true"/> when the message is complete.</summary>
    public bool TryAddBody(ReceivedFrame frame, out InboundMessage message)
    {
        if (!_hasHeader)
        {
            throw new HareProtocolException("The broker sent a content body that belongs to no message.");
        }

        var length = frame.Length - FrameTypes.Overhead;
        if (length > _bodySize - _filled)
        {
            throw new HareProtocolException("The broker sent more content than the header declares.");
        }

        if (length == _bodySize)
        {
            return TryFinish(BlockSegment.Retain(frame, FrameTypes.HeaderSize, length), isComplete: true, out message);
        }

        _body ??= ReceiveBlock.Rent(_bodySize);
        frame.Span.Slice(FrameTypes.HeaderSize, length).CopyTo(_body.GetSpan(_filled, length));
        _filled += length;
        return TryFinish(new BlockSegment(_body, 0, _bodySize), _filled == _bodySize, out message);
    }

    /// <summary>Drops an incomplete message.</summary>
    public void Reset()
    {
        _properties.Release();
        _body?.Release();
        Clear();
    }

    private bool TryFinish(BlockSegment body, bool isComplete, out InboundMessage message)
    {
        if (!isComplete)
        {
            message = default;
            return false;
        }

        message = new InboundMessage(_method, _properties, body);
        Clear();
        return true;
    }

    private void Clear()
    {
        _method = default;
        _properties = default;
        _body = null;
        _hasHeader = false;
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/SettlementTracker.cs
using System;
using System.Collections.Generic;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>
/// Knows which deliveries of a channel are not settled. The broker closes a channel that settles a delivery twice, so
/// a second attempt has to fail here. The channel serializes access.
/// </summary>
internal sealed class SettlementTracker
{
    private readonly HashSet<ulong> _outstanding = [];
    private List<ulong>? _settledInTransaction;
    private int _recoveries;

    /// <summary>
    /// Gets a value indicating whether the broker was asked to deliver everything again. What arrives before its
    /// answer is back in the queue already.
    /// </summary>
    public bool IsRecovering => _recoveries > 0;

    public int Count => _outstanding.Count;

    public void Track(ulong deliveryTag)
    {
        if (!_outstanding.Add(deliveryTag))
        {
            throw new HareProtocolException("The broker used the number of an unsettled delivery again.");
        }
    }

    public bool IsOutstanding(ulong deliveryTag) => _outstanding.Contains(deliveryTag);

    /// <summary>Settles one delivery. Returns <see langword="false"/> when it is not waiting.</summary>
    public bool TrySettle(ulong deliveryTag)
    {
        if (!_outstanding.Remove(deliveryTag))
        {
            return false;
        }

        _settledInTransaction?.Add(deliveryTag);
        return true;
    }

    /// <summary>Settles a delivery, or all up to it, and throws when it is not waiting.</summary>
    public void Settle(ulong deliveryTag, bool multiple)
    {
        if (multiple && deliveryTag == 0)
        {
            SettleThrough(ulong.MaxValue);
            return;
        }

        if (!TrySettle(deliveryTag))
        {
            throw new InvalidOperationException(string.Create(
                CultureInfo.InvariantCulture,
                $"Delivery {deliveryTag} was settled before, or this channel did not receive it for acknowledgement."));
        }

        if (multiple)
        {
            SettleThrough(deliveryTag);
        }
    }

    public void BeginTransaction() => _settledInTransaction ??= [];

    public void CommitTransaction() => _settledInTransaction?.Clear();

    /// <summary>The broker forgets the settlements of a transaction that is rolled back.</summary>
    public void RollbackTransaction()
    {
        if (_settledInTransaction is not null)
        {
            _outstanding.UnionWith(_settledInTransaction);
            _settledInTransaction.Clear();
        }
    }

    public void BeginRecovery()
    {
        _outstanding.Clear();
        _settledInTransaction?.Clear();
        _recoveries++;
    }

    public void EndRecovery() => _recoveries--;

    private void SettleThrough(ulong deliveryTag)
    {
        // Removing from a HashSet while enumerating it is allowed.
        foreach (var candidate in _outstanding)
        {
            if (candidate <= deliveryTag)
            {
                TrySettle(candidate);
            }
        }
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/ChannelState.cs
namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>The life of a channel. It only moves forward.</summary>
internal enum ChannelState
{
    Open = 0,

    /// <summary>The client sent <c>channel.close</c>. Nothing else may be sent, and everything received is ignored.</summary>
    Closing = 1,

    Closed = 2,
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/ChannelRegistry.cs
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>
/// The channels of a connection by their number. A number is free again only after both sides closed the channel.
/// </summary>
internal sealed class ChannelRegistry
{
    private const int InitialSize = 16;

    private readonly Lock _gate = new();
    private ChannelSession?[] _sessions = new ChannelSession?[InitialSize];
    private bool _isTerminated;

    public int Maximum { get; set; } = 1;

    public ChannelSession? Find(ushort number)
    {
        var sessions = Volatile.Read(ref _sessions);
        return number < sessions.Length ? Volatile.Read(ref sessions[number]) : null;
    }

    /// <summary>Creates a channel with a free number, or returns <see langword="null"/> after the connection ended.</summary>
    public ChannelSession? TryAdd(Func<ushort, ChannelSession> create)
    {
        lock (_gate)
        {
            if (_isTerminated)
            {
                return null;
            }

            var number = FindFreeNumber();
            if (number >= _sessions.Length)
            {
                var larger = new ChannelSession?[Math.Min(_sessions.Length * 2, ushort.MaxValue + 1)];
                Array.Copy(_sessions, larger, _sessions.Length);
                Volatile.Write(ref _sessions, larger);
            }

            var session = create((ushort)number);
            Volatile.Write(ref _sessions[number], session);
            return session;
        }
    }

    public void Release(ushort number)
    {
        lock (_gate)
        {
            Volatile.Write(ref _sessions[number], value: null);
        }
    }

    public void Terminate(HareException reason)
    {
        var sessions = new List<ChannelSession>();
        lock (_gate)
        {
            _isTerminated = true;
            foreach (var session in _sessions)
            {
                if (session is not null)
                {
                    sessions.Add(session);
                }
            }
        }

        foreach (var session in sessions)
        {
            session.OnConnectionLost(reason);
        }
    }

    private int FindFreeNumber()
    {
        for (var number = 1; number <= Maximum; number++)
        {
            if (number >= _sessions.Length || _sessions[number] is null)
            {
                return number;
            }
        }

        throw new InvalidOperationException(string.Create(
            CultureInfo.InvariantCulture,
            $"All {Maximum} channels of the connection are in use."));
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/ChannelSession.cs
using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Connections;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Requests;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>
/// The protocol side of one channel: its state, the order of requests and replies, and the close exchange. One lock
/// covers the state and every write, so nothing is sent after a close frame.
/// </summary>
internal sealed class ChannelSession
{
    private readonly RequestQueue _requests = new();
    private readonly TaskCompletionSource _ended = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private ChannelState _state;
    private HareException? _closeReason;

    public ChannelSession(ConnectionContext connection, ushort number, Amqp091ChannelOptions options)
    {
        Connection = connection;
        Number = number;
        var window = options.PublisherConfirms ? new PublishWindow(options.MaxUnconfirmed) : null;
        Gate = window?.Gate ?? new Lock();
        Publishes = new PublishPipeline(this, window);
        Deliveries = new DeliveryRouter(this);
    }

    public ConnectionContext Connection { get; }

    public ushort Number { get; }

    /// <summary>Gets the lock of the channel. The members that need it say so.</summary>
    public Lock Gate { get; }

    public PublishPipeline Publishes { get; }

    public DeliveryRouter Deliveries { get; }

    /// <summary>Gets a task that finishes when the channel can no longer be used.</summary>
    public Task Ended => _ended.Task;

    public HareException? CloseReason => Volatile.Read(ref _closeReason);

    public bool IsOpen => CloseReason is null;

    /// <summary>Throws when the channel is closed. The caller holds <see cref="Gate"/> and writes next.</summary>
    public void ThrowIfClosed()
    {
        if (_closeReason is { } reason)
        {
            throw CreateClosedException(reason);
        }
    }

    /// <summary>Sends a request and waits for its reply.</summary>
    public Task<TResult> CallAsync<TResult>(PendingRequest<TResult> request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (Gate)
        {
            Send(request);
        }

        return WaitAsync(request, cancellationToken);
    }

    public Task CallAsync(MethodCall call, CancellationToken cancellationToken) =>
        CallAsync(new PendingRequest<bool>(call, static (ref _) => true), cancellationToken);

    /// <summary>Sends a request without waiting. The caller holds <see cref="Gate"/>.</summary>
    public void Send(PendingRequest request)
    {
        ThrowIfClosed();
        Connection.Frames.Write(new MethodFrame(Number, request.Call, Connection.MaxFrameSize));
        _requests.Enqueue(request);
    }

    public Task<TResult> WaitAsync<TResult>(PendingRequest<TResult> request, CancellationToken cancellationToken) =>
        request.WaitAsync(Connection.Options.RequestTimeout, Connection.TimeProvider, cancellationToken);

    /// <summary>Returns the request that a reply belongs to. The caller holds <see cref="Gate"/>.</summary>
    public PendingRequest PeekRequest(uint reply) => _requests.Peek(reply);

    /// <summary>Takes the request that a reply belongs to. The caller holds <see cref="Gate"/>.</summary>
    public PendingRequest TakeRequest(uint reply) => _requests.Dequeue(reply);

    /// <summary>Settles a delivery, or all up to it, and throws when that is not possible.</summary>
    public void Settle(uint method, ulong deliveryTag, bool multiple, bool requeue)
    {
        lock (Gate)
        {
            ThrowIfClosed();
            Deliveries.Settlements.Settle(deliveryTag, multiple);
            Connection.Frames.Write(new SettleFrame(Number, method, deliveryTag, multiple, requeue));
        }
    }

    /// <summary>
    /// Settles one delivery on behalf of the client. It does nothing when the application did it already, or when the
    /// channel is closed and the broker has the message back.
    /// </summary>
    public void TrySettle(uint method, ulong deliveryTag, bool requeue)
    {
        lock (Gate)
        {
            if (_state == ChannelState.Open && Deliveries.Settlements.TrySettle(deliveryTag))
            {
                Connection.Frames.TryWrite(new SettleFrame(Number, method, deliveryTag, multiple: false, requeue));
            }
        }
    }

    public ValueTask OnFrameAsync(byte type, ReceivedFrame frame)
    {
        lock (Gate)
        {
            if (type == FrameTypes.Method)
            {
                OnMethod(frame.Span[FrameTypes.HeaderSize..^1]);
                return ValueTask.CompletedTask;
            }

            return _state == ChannelState.Open ? Deliveries.OnContentAsync(type, frame) : ValueTask.CompletedTask;
        }
    }

    public void OnConnectionLost(HareException reason)
    {
        lock (Gate)
        {
            if (_state == ChannelState.Open)
            {
                var closed = Connection.Frames.CreateClosedException();
                End(
                    ChannelState.Closed,
                    reason,
                    new PublishOutcomeUnknownException(
                        "The connection was lost before the broker confirmed the message.",
                        reason),
                    request => reason is Amqp091BrokerException error && error.IsCausedBy(request.Call.Method)
                        ? error
                        : closed);
            }

            _state = ChannelState.Closed;
        }

        _released.TrySetResult();
    }

    /// <summary>Closes the channel and waits for the answer of the broker for a limited time.</summary>
    public async Task CloseAsync(TimeSpan timeout)
    {
        lock (Gate)
        {
            if (_state == ChannelState.Open)
            {
                Connection.Frames.TryWrite(new MethodFrame(Number, ChannelMethods.Close(), Connection.MaxFrameSize));
                var reason = new ConnectionClosedException("The channel was closed by this client.")
                {
                    IsClientInitiated = true,
                };
                End(
                    ChannelState.Closing,
                    reason,
                    new PublishOutcomeUnknownException(
                        "The channel was closed before the broker confirmed the message.",
                        reason),
                    _ => reason);
            }
        }

        await _released.Task.WaitAsync(timeout, Connection.TimeProvider)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (!_released.Task.IsCompleted)
        {
            Amqp091Log.ChannelCloseUnconfirmed(Connection.Logger, Number);
        }
    }

    private static ConnectionClosedException CreateClosedException(HareException reason) =>
        new($"The channel is closed: {reason.Message}", reason)
        {
            IsClientInitiated = reason is ConnectionClosedException { IsClientInitiated: true },
        };

    private void OnMethod(ReadOnlySpan<byte> payload)
    {
        var reader = new WireReader(payload);
        var method = reader.ReadUInt32();
        switch (_state)
        {
            case ChannelState.Open:
                OnOpenMethod(method, ref reader);
                break;
            case ChannelState.Closing when method == MethodIds.ChannelClose:
                // Both sides closed at the same time. Each answers the other, and the number is free after both answers.
                Connection.Frames.TryWrite(new MethodFrame(Number, ChannelMethods.CloseOk(), Connection.MaxFrameSize));
                break;
            case ChannelState.Closing when method == MethodIds.ChannelCloseOk:
                Release();
                break;
        }
    }

    private void OnOpenMethod(uint method, ref WireReader reader)
    {
        if (Deliveries.ExpectsContent)
        {
            throw new HareProtocolException(
                $"The broker sent method {MethodIds.Describe(method)} in the middle of a message.");
        }

        switch (method)
        {
            case MethodIds.BasicDeliver or MethodIds.BasicGetOk or MethodIds.BasicReturn:
                Deliveries.OnContentMethod(method, ref reader);
                break;
            case MethodIds.BasicAck:
                Publishes.OnAnswer(reader.ReadUInt64(), multiple: reader.ReadBit(), isAccepted: true);
                break;
            case MethodIds.BasicNack:
                Publishes.OnAnswer(reader.ReadUInt64(), multiple: reader.ReadBit(), isAccepted: false);
                break;
            case MethodIds.BasicCancel:
                Deliveries.OnCanceledByBroker(reader.ReadShortString(), noWait: reader.ReadBit());
                break;
            case MethodIds.ChannelFlow:
                OnFlow(reader.ReadBit());
                break;
            case MethodIds.ChannelClose:
                OnClosedByBroker(BrokerErrors.ReadClose(ref reader, "channel"));
                break;
            default:
                _requests.Dequeue(method).Complete(ref reader);
                break;
        }
    }

    private void OnFlow(bool isActive)
    {
        if (isActive)
        {
            Publishes.Flow.Resume();
        }
        else
        {
            Publishes.Flow.Pause();
        }

        Connection.Frames.TryWrite(new MethodFrame(Number, ChannelMethods.FlowOk(isActive), Connection.MaxFrameSize));
    }

    private void OnClosedByBroker(Amqp091BrokerException error)
    {
        Amqp091Log.ChannelClosedByBroker(Connection.Logger, Number, error.Message);
        Connection.Frames.TryWrite(new MethodFrame(Number, ChannelMethods.CloseOk(), Connection.MaxFrameSize));
        End(ChannelState.Closed, error, error, _ => error);
        Release();
    }

    /// <summary>Fails everything that is pending. The caller holds <see cref="Gate"/>.</summary>
    private void End(
        ChannelState state,
        HareException reason,
        HareException publishFailure,
        Func<PendingRequest, Exception> createRequestError)
    {
        _state = state;
        Volatile.Write(ref _closeReason, reason);
        Publishes.OnChannelEnded(publishFailure, CreateClosedException(reason));
        Deliveries.OnChannelEnded(reason);
        _requests.FailAll(createRequestError);
        _ended.TrySetResult();
    }

    private void Release()
    {
        _state = ChannelState.Closed;
        Connection.Channels.Release(Number);
        _released.TrySetResult();
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/PublishPipeline.cs
using System;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Connections;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>Sends the messages of one channel and matches the confirms of the broker with them.</summary>
internal sealed class PublishPipeline
{
    private readonly ChannelSession _session;
    private readonly PublishWindow? _window;
    private ulong _sequence;
    private TaskCompletionSource? _drained;
    private bool _isStopped;

    /// <summary>Creates the pipeline of a channel.</summary>
    /// <param name="session">The channel.</param>
    /// <param name="window">The unconfirmed messages, or <see langword="null"/> without publisher confirms.</param>
    public PublishPipeline(ChannelSession session, PublishWindow? window)
    {
        _session = session;
        _window = window;
    }

    public bool HasConfirms => _window is not null;

    /// <summary>Gets the pause that <c>channel.flow</c> causes.</summary>
    public PauseGate Flow { get; } = new();

    private ConnectionContext Connection => _session.Connection;

    private bool IsPaused => Connection.Blocked.IsPaused || Flow.IsPaused;

    public ValueTask PublishAsync(in Amqp091OutgoingMessage message, CancellationToken cancellationToken) =>
        TryPublish(message, cancellationToken, out var completion)
            ? completion
            : PublishSlowAsync(message, cancellationToken);

    /// <summary>
    /// Sends a message if that is possible without waiting. If it throws, the message was not sent.
    /// </summary>
    /// <param name="message">The message.</param>
    /// <param name="cancellationToken">Stops the waiting for the confirm.</param>
    /// <param name="completion">Finishes with the answer of the broker.</param>
    /// <returns><see langword="false"/> when the message must wait and was not sent.</returns>
    public bool TryPublish(
        in Amqp091OutgoingMessage message,
        CancellationToken cancellationToken,
        out ValueTask completion)
    {
        completion = default;
        if (cancellationToken.IsCancellationRequested)
        {
            completion = ValueTask.FromCanceled(cancellationToken);
            return true;
        }

        if (IsPaused || !HasOutputCapacity() || (_window is not null && !_window.TryEnter()))
        {
            return false;
        }

        if (_window is null)
        {
            Write(message, pending: null);
            return true;
        }

        var pending = PendingPublish.Rent();
        try
        {
            Write(message, pending);
        }
        catch
        {
            pending.Discard();
            throw;
        }

        completion = pending.WaitAsync(cancellationToken);
        return true;
    }

    /// <summary>Sends the messages in order and waits for the answers to all of them.</summary>
    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask PublishAsync(
        ReadOnlyMemory<Amqp091OutgoingMessage> messages,
        CancellationToken cancellationToken)
    {
        if (messages.IsEmpty)
        {
            return;
        }

        cancellationToken.ThrowIfCancellationRequested();
        var pending = _window is null ? null : PendingPublish.Rent(messages.Length);
        var sent = 0;
        try
        {
            while (sent < messages.Length)
            {
                if (_window is not null)
                {
                    await _window.EnterAsync(cancellationToken).ConfigureAwait(false);
                }

                await WaitForOutputAsync(cancellationToken).ConfigureAwait(false);
                Write(messages.Span[sent], pending);
                sent++;
            }
        }
        catch (Exception exception)
        {
            pending?.Discard();
            if (sent > 0 && exception is ConnectionClosedException)
            {
                ThrowInterrupted(exception);
            }

            throw;
        }

        if (pending is not null)
        {
            await pending.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>Handles an ack or a nack. The caller holds the gate of the channel.</summary>
    public void OnAnswer(ulong sequence, bool multiple, bool isAccepted)
    {
        if (_window is null || sequence > _sequence || (sequence == 0 && !multiple))
        {
            throw new HareProtocolException("The broker confirmed a message that was not published.");
        }

        var failure = isAccepted
            ? null
            : new PublishRejectedException("The broker could not accept the message (basic.nack).");
        int count;
        if (multiple)
        {
            count = _window.CompleteThrough(sequence == 0 ? _sequence : sequence, failure);
        }
        else
        {
            count = _window.Complete(sequence, failure) ? 1 : 0;
        }

        // The answer to a returned message finds nothing, because the return has completed the publish.
        if (count > 0)
        {
            if (isAccepted)
            {
                Connection.Metrics.Confirmed(count);
            }
            else
            {
                Connection.Metrics.Rejected(count);
            }
        }

        SignalDrained();
    }

    /// <summary>Handles a returned message. The caller holds the gate of the channel.</summary>
    public void OnReturned(ulong sequence, Amqp091MessageReturnedException error)
    {
        if (_window is not null && sequence != 0 && _window.Complete(sequence, error))
        {
            Connection.Metrics.Rejected();
            SignalDrained();
            return;
        }

        Amqp091Log.MessageReturned(Connection.Logger, error.Exchange, error.RoutingKey, error.Message);
    }

    /// <summary>Refuses new messages and waits for the open confirms for a limited time.</summary>
    public async Task DrainAsync(TimeSpan timeout)
    {
        Task drained;
        lock (_session.Gate)
        {
            _isStopped = true;
            if (_window is null || _window.Count == 0 || !_session.IsOpen)
            {
                return;
            }

            _drained ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            drained = _drained.Task;
        }

        await drained.WaitAsync(timeout, Connection.TimeProvider)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
    }

    /// <summary>Fails everything that is pending. The caller holds the gate of the channel.</summary>
    public void OnChannelEnded(HareException pendingFailure, HareException entryFailure)
    {
        _window?.Fail(pendingFailure, entryFailure);
        _drained?.TrySetResult();
        Flow.Release();
    }

    /// <summary>Reports a batch that was sent only in part when the channel ended.</summary>
    [DoesNotReturn]
    private static void ThrowInterrupted(Exception exception)
    {
        if (exception.InnerException is Amqp091BrokerException error)
        {
            ExceptionDispatchInfo.Throw(error);
        }

        throw new PublishOutcomeUnknownException("The channel was closed after a part of the batch was sent.", exception);
    }

    private bool HasOutputCapacity()
    {
        var capacity = Connection.Frames.WaitForCapacityAsync(CancellationToken.None);
        return capacity.IsCompletedSuccessfully;
    }

    [RuntimeAsyncMethodGeneration(false)]
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private async ValueTask PublishSlowAsync(Amqp091OutgoingMessage message, CancellationToken cancellationToken)
    {
        if (_window is null)
        {
            await WaitForOutputAsync(cancellationToken).ConfigureAwait(false);
            Write(message, pending: null);
            return;
        }

        await _window.EnterAsync(cancellationToken).ConfigureAwait(false);
        await WaitForOutputAsync(cancellationToken).ConfigureAwait(false);
        var pending = PendingPublish.Rent();
        try
        {
            Write(message, pending);
        }
        catch
        {
            pending.Discard();
            throw;
        }

        await pending.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Waits until the broker and the output accept messages. A failure gives the place in the window back.</summary>
    private ValueTask WaitForOutputAsync(CancellationToken cancellationToken) =>
        !IsPaused && HasOutputCapacity() ? ValueTask.CompletedTask : WaitForOutputSlowAsync(cancellationToken);

    private async ValueTask WaitForOutputSlowAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (IsPaused)
            {
                await Connection.Blocked.WaitAsync(cancellationToken).ConfigureAwait(false);
                await Flow.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            await Connection.Frames.WaitForCapacityAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            _window?.Leave();
            throw;
        }
    }

    /// <summary>
    /// Writes a message whose place in the window was taken. If it throws, nothing was written and the place is free.
    /// </summary>
    private void Write(in Amqp091OutgoingMessage message, PendingPublish? pending)
    {
        lock (_session.Gate)
        {
            var sequence = 0UL;
            var isAdded = false;
            try
            {
                _session.ThrowIfClosed();
                if (_isStopped)
                {
                    throw new ConnectionClosedException("The channel is closing.") { IsClientInitiated = true };
                }

                if (_window is not null && pending is not null)
                {
                    sequence = _sequence + 1;
                    _window.Add(sequence, pending);
                    isAdded = true;
                }

                Connection.Frames.Write(new PublishFrame(
                    _session.Number,
                    message,
                    message.Mandatory ? sequence : 0,
                    Connection.MaxFrameSize));
                _sequence = sequence;
            }
            catch
            {
                if (isAdded)
                {
                    _window!.Rollback(1);
                }
                else
                {
                    _window?.Leave();
                }

                throw;
            }
        }

        Connection.Metrics.Published();
    }

    private void SignalDrained()
    {
        if (_drained is not null && _window is { Count: 0 })
        {
            _drained.TrySetResult();
        }
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/DeliveryRouter.cs
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Connections;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Requests;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>
/// Gives the messages that a channel receives to the consumer, the request or the publish that they belong to. The
/// caller of every member holds the gate of the channel.
/// </summary>
internal sealed class DeliveryRouter
{
    private readonly ChannelSession _session;
    private readonly ContentAssembler _content;
    private readonly Dictionary<string, Amqp091ChannelConsumer> _consumers = new(StringComparer.Ordinal);
    private bool _isStopped;

    public DeliveryRouter(ChannelSession session)
    {
        _session = session;
        _content = new ContentAssembler(session.Connection.Options.MaxMessageSize);
    }

    public SettlementTracker Settlements { get; } = new();

    /// <summary>Gets a value indicating whether the next frame must be a part of a message.</summary>
    public bool ExpectsContent => !_content.IsIdle;

    private ConnectionContext Connection => _session.Connection;

    public void Add(Amqp091ChannelConsumer consumer)
    {
        if (_isStopped)
        {
            throw new ConnectionClosedException("The channel is closing.") { IsClientInitiated = true };
        }

        if (!_consumers.TryAdd(consumer.ConsumerTag, consumer))
        {
            throw new ArgumentException(
                $"The channel already has a consumer with the tag '{consumer.ConsumerTag}'.",
                nameof(consumer));
        }
    }

    public void Remove(string consumerTag) => _consumers.Remove(consumerTag);

    public bool Contains(Amqp091ChannelConsumer consumer) =>
        _consumers.TryGetValue(consumer.ConsumerTag, out var known) && ReferenceEquals(known, consumer);

    /// <summary>Refuses new consumers and returns the existing ones.</summary>
    public Amqp091ChannelConsumer[] Stop()
    {
        _isStopped = true;
        return [.. _consumers.Values];
    }

    public void OnContentMethod(uint method, ref WireReader reader)
    {
        // The argument order is the order on the wire, which object initializers keep.
        var names = Connection.Names;
        var content = method switch
        {
            MethodIds.BasicDeliver => new ContentMethod(ContentKind.Delivery)
            {
                ConsumerTag = names.Get(reader.ReadShortBytes()),
                DeliveryTag = reader.ReadUInt64(),
                Redelivered = reader.ReadBit(),
                Exchange = names.Get(reader.ReadShortBytes()),
                RoutingKey = names.Get(reader.ReadShortBytes()),
            },
            MethodIds.BasicGetOk => new ContentMethod(ContentKind.GetReply)
            {
                DeliveryTag = reader.ReadUInt64(),
                Redelivered = reader.ReadBit(),
                Exchange = names.Get(reader.ReadShortBytes()),
                RoutingKey = names.Get(reader.ReadShortBytes()),
                MessageCount = reader.ReadUInt32(),
            },
            _ => new ContentMethod(ContentKind.Return)
            {
                ReplyCode = reader.ReadUInt16(),
                ReplyText = names.Get(reader.ReadShortBytes()),
                Exchange = names.Get(reader.ReadShortBytes()),
                RoutingKey = names.Get(reader.ReadShortBytes()),
            },
        };
        if (method == MethodIds.BasicGetOk)
        {
            _ = _session.PeekRequest(method);
        }

        _content.Begin(content);
    }

    /// <summary>Handles a header or body frame. The returned task finishes when the reader may go on.</summary>
    public ValueTask OnContentAsync(byte type, ReceivedFrame frame)
    {
        InboundMessage message;
        var isComplete = type switch
        {
            FrameTypes.Header => _content.TryAddHeader(frame, out message),
            FrameTypes.Body => _content.TryAddBody(frame, out message),
            _ => throw new HareProtocolException("The broker sent a frame of an unknown type."),
        };
        return isComplete ? DispatchAsync(message) : ValueTask.CompletedTask;
    }

    public void OnCanceledByBroker(string consumerTag, bool noWait)
    {
        if (_consumers.Remove(consumerTag, out var consumer))
        {
            Amqp091Log.ConsumerCanceledByBroker(Connection.Logger, consumerTag);
            consumer.OnCanceledByBroker();
        }

        if (!noWait)
        {
            Connection.Frames.TryWrite(new MethodFrame(
                _session.Number,
                ChannelMethods.CancelOk(consumerTag),
                Connection.MaxFrameSize));
        }
    }

    public void OnChannelEnded(HareException reason)
    {
        _content.Reset();
        var consumers = _consumers.Values.ToArray();
        _consumers.Clear();
        foreach (var consumer in consumers)
        {
            consumer.OnChannelEnded(reason);
        }
    }

    private ValueTask DispatchAsync(in InboundMessage message)
    {
        if (message.Method.Kind == ContentKind.Delivery)
        {
            if (_consumers.TryGetValue(message.Method.ConsumerTag, out var consumer))
            {
                return consumer.OnDeliveryAsync(message);
            }

            Amqp091Log.UnknownConsumer(Connection.Logger, message.Method.ConsumerTag);
            message.Release();
            return ValueTask.CompletedTask;
        }

        try
        {
            if (message.Method.Kind == ContentKind.GetReply)
            {
                OnGetReply(message);
            }
            else
            {
                OnReturn(message);
            }
        }
        finally
        {
            message.Release();
        }

        return ValueTask.CompletedTask;
    }

    private void OnGetReply(in InboundMessage message)
    {
        var method = message.Method;
        var result = new Amqp091GetResult
        {
            Exchange = method.Exchange,
            RoutingKey = method.RoutingKey,
            DeliveryTag = method.DeliveryTag,
            Redelivered = method.Redelivered,
            MessageCount = method.MessageCount,
            Properties = PropertiesCodec.Read(message.Properties.Memory.Span),
            Body = message.Body.Memory.ToArray(),
        };
        var request = (PendingGet)_session.TakeRequest(MethodIds.BasicGetOk);
        if (!request.NoAck && !Settlements.IsRecovering)
        {
            Settlements.Track(method.DeliveryTag);
        }

        request.SetResult(result);
    }

    private void OnReturn(in InboundMessage message)
    {
        var method = message.Method;
        _ = PropertiesCodec.Read(message.Properties.Memory.Span, out var sequence);
        _session.Publishes.OnReturned(
            sequence,
            new Amqp091MessageReturnedException(
                $"The broker returned a message for exchange '{method.Exchange}' and routing key '{method.RoutingKey}': {method.ReplyText}")
            {
                ReplyCode = method.ReplyCode,
                ReplyText = method.ReplyText,
                Exchange = method.Exchange,
                RoutingKey = method.RoutingKey,
            });
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/DeliveryQueue.cs
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>
/// The messages of one consumer between the read loop and its workers. With acknowledgement the broker limits their
/// number. Without it, the reader waits when the capacity is reached.
/// </summary>
internal sealed class DeliveryQueue
{
    private readonly Lock _gate = new();
    private readonly Queue<InboundMessage> _messages = new();
    private readonly CreditGate _available = new(0);
    private readonly CreditGate _space;
    private readonly int _workerCount;
    private bool _isCompleted;

    public DeliveryQueue(int capacity, int workerCount)
    {
        // The reader takes a place after it added a message, so the last place is what it waits for.
        _space = new CreditGate(capacity - 1);
        _workerCount = workerCount;
    }

    /// <summary>Adds a message. Returns <see langword="false"/> when the queue takes no more.</summary>
    public bool TryEnqueue(in InboundMessage message)
    {
        lock (_gate)
        {
            if (_isCompleted)
            {
                return false;
            }

            _messages.Enqueue(message);
        }

        _available.Release();
        return true;
    }

    /// <summary>Waits until another message fits.</summary>
    public ValueTask WaitForSpaceAsync() => _space.TakeAsync(CancellationToken.None);

    /// <summary>Waits for a message or for the end. Follow it with one <see cref="TryDequeue"/>.</summary>
    public ValueTask WaitAsync() => _available.TakeAsync(CancellationToken.None);

    /// <summary>Takes a message. Returns <see langword="false"/> when the queue has ended.</summary>
    public bool TryDequeue(out InboundMessage message)
    {
        lock (_gate)
        {
            if (!_messages.TryDequeue(out message))
            {
                return false;
            }
        }

        _space.Release();
        return true;
    }

    /// <summary>Accepts nothing more. The workers end after the last message.</summary>
    /// <param name="takeRest">Whether to return the waiting messages instead of leaving them to the workers.</param>
    /// <returns>The messages that the caller has to release.</returns>
    public InboundMessage[] Complete(bool takeRest)
    {
        InboundMessage[] rest = [];
        bool isFirst;
        lock (_gate)
        {
            isFirst = !_isCompleted;
            _isCompleted = true;
            if (takeRest)
            {
                rest = [.. _messages];
                _messages.Clear();
            }
        }

        if (isFirst)
        {
            // One extra credit wakes each worker when nothing is left, and the space lets a waiting reader go on.
            _available.Release(_workerCount);
            _space.Release(int.MaxValue);
        }

        return rest;
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Channels/DeliveryWorker.cs
using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>Runs the handler for one message after the other and settles them.</summary>
internal sealed class DeliveryWorker
{
    private readonly ChannelSession _session;
    private readonly DeliveryQueue _queue;
    private readonly Amqp091ConsumerOptions _options;
    private readonly Amqp091MessageHandler _handler;
    private readonly Amqp091Delivery _delivery;

    public DeliveryWorker(
        ChannelSession session,
        DeliveryQueue queue,
        Amqp091ConsumerOptions options,
        Amqp091MessageHandler handler,
        IAmqp091Acknowledger acknowledger)
    {
        _session = session;
        _queue = queue;
        _options = options;
        _handler = handler;
        _delivery = new Amqp091Delivery(acknowledger, session.Connection.Frames.Abort);
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "The handler is user code. Its exceptions are logged, counted and settled by the options.")]
    public async Task RunAsync(CancellationToken handlerToken)
    {
        while (true)
        {
            await _queue.WaitAsync().ConfigureAwait(false);
            if (!_queue.TryDequeue(out var message))
            {
                return;
            }

            try
            {
                if (!IsWaiting(message.Method.DeliveryTag))
                {
                    continue;
                }

                _session.Connection.Metrics.Consumed();
                _delivery.Assign(message);
                await _handler(_delivery, handlerToken).ConfigureAwait(false);
                OnHandled();
            }
            catch (Exception exception)
            {
                OnFailed(exception, handlerToken);
            }
            finally
            {
                _delivery.Clear();
                message.Release();
            }
        }
    }

    /// <summary>Tells whether the message still belongs to this channel. A recover takes waiting messages back.</summary>
    private bool IsWaiting(ulong deliveryTag)
    {
        if (_options.AcknowledgeMode == Amqp091AcknowledgeMode.None)
        {
            return true;
        }

        lock (_session.Gate)
        {
            return _session.Deliveries.Settlements.IsOutstanding(deliveryTag);
        }
    }

    private void OnHandled()
    {
        if (_options.AcknowledgeMode == Amqp091AcknowledgeMode.OnSuccess && !_delivery.IsSettled)
        {
            _session.TrySettle(MethodIds.BasicAck, _delivery.DeliveryTag, requeue: false);
        }
    }

    private void OnFailed(Exception exception, CancellationToken handlerToken)
    {
        // A handler that obeys the token of a closing consumer has not failed. The message goes back.
        var isStopped = exception is OperationCanceledException && handlerToken.IsCancellationRequested;
        if (!isStopped)
        {
            _session.Connection.Metrics.HandlerFailed();
            Amqp091Log.HandlerFailed(
                _session.Connection.Logger,
                _delivery.ConsumerTag,
                _delivery.RoutingKey,
                exception);
        }

        if (_options.AcknowledgeMode != Amqp091AcknowledgeMode.OnSuccess || _delivery.IsSettled)
        {
            return;
        }

        if (isStopped)
        {
            _session.TrySettle(MethodIds.BasicNack, _delivery.DeliveryTag, requeue: true);
        }
        else
        {
            _session.TrySettle(
                MethodIds.BasicReject,
                _delivery.DeliveryTag,
                _options.OnHandlerError == Amqp091HandlerErrorAction.Requeue);
        }
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091ChannelConsumer.cs
using System;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Channels;
using AdaskoTheBeAsT.Hare.Amqp091.Connections;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Requests;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// A consumer on one <see cref="Amqp091Channel"/>. It ends with the channel. Use
/// <see cref="Amqp091Client.ConsumeAsync"/> for a consumer that survives a lost connection.
/// </summary>
public sealed class Amqp091ChannelConsumer : IAmqp091Consumer
{
    private readonly ChannelSession _session;
    private readonly Amqp091ConsumerOptions _options;
    private readonly DeliveryQueue _queue;
    private readonly DeliveryWorker[] _workers;
    private readonly bool _isTracked;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseAsync disposes it after the last handler returned.")]
    private readonly CancellationTokenSource _handlerStop = new();

    private HareException? _closeReason;
    private Task _running = Task.CompletedTask;
    private Task? _disposal;

    internal Amqp091ChannelConsumer(
        ChannelSession session,
        Amqp091ConsumerOptions options,
        string consumerTag,
        Amqp091MessageHandler handler,
        IAmqp091Acknowledger acknowledger)
    {
        _session = session;
        _options = options;
        ConsumerTag = consumerTag;
        _isTracked = options.AcknowledgeMode != Amqp091AcknowledgeMode.None;
        _queue = new DeliveryQueue(options.Prefetch, options.Concurrency);
        _workers = new DeliveryWorker[options.Concurrency];
        for (var i = 0; i < _workers.Length; i++)
        {
            _workers[i] = new DeliveryWorker(session, _queue, options, handler, acknowledger);
        }
    }

    public string ConsumerTag { get; }

    public string Queue => _options.Queue;

    public Task Completion => Volatile.Read(ref _running);

    public HareException? CloseReason => Volatile.Read(ref _closeReason);

    private ConnectionContext Connection => _session.Connection;

    /// <summary>
    /// Stops new deliveries, waits for the running handlers and gives the other messages back. After
    /// <see cref="Amqp091ClientOptions.CloseTimeout"/> it cancels the token of the handlers and waits once more.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        lock (_session.Gate)
        {
            _disposal ??= CloseAsync();
            return new ValueTask(_disposal);
        }
    }

    /// <summary>Starts the handlers after the broker accepted the consumer.</summary>
    internal void Start()
    {
        // A task per worker, so a handler that blocks its thread does not hold up the caller or the other workers.
        var token = _handlerStop.Token;
        Volatile.Write(
            ref _running,
            Task.WhenAll(_workers.Select(worker => Task.Run(() => worker.RunAsync(token), CancellationToken.None))));
    }

    /// <summary>Takes a message from the read loop, which holds the gate of the channel.</summary>
    internal ValueTask OnDeliveryAsync(in InboundMessage message)
    {
        if (!_isTracked)
        {
            if (_queue.TryEnqueue(message))
            {
                return _queue.WaitForSpaceAsync();
            }

            message.Release();
            return ValueTask.CompletedTask;
        }

        var settlements = _session.Deliveries.Settlements;
        if (settlements.IsRecovering)
        {
            message.Release();
            return ValueTask.CompletedTask;
        }

        settlements.Track(message.Method.DeliveryTag);
        if (!_queue.TryEnqueue(message))
        {
            GiveBack(message);
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Gives waiting and later messages back because nobody will handle them. The caller holds the gate of the channel.
    /// </summary>
    internal void StopDeliveries()
    {
        foreach (var message in _queue.Complete(takeRest: true))
        {
            GiveBack(message);
        }
    }

    /// <summary>
    /// Asks the broker to stop. The consumer stays known until the answer, because messages can be on their way. The
    /// caller holds the gate of the channel.
    /// </summary>
    internal PendingRequest<bool>? SendCancel()
    {
        if (!_session.IsOpen || !_session.Deliveries.Contains(this))
        {
            return null;
        }

        var request = new PendingRequest<bool>(ChannelMethods.Cancel(ConsumerTag), (ref _) =>
        {
            _session.Deliveries.Remove(ConsumerTag);
            return true;
        });
        try
        {
            _session.Send(request);
            return request;
        }
        catch (ConnectionClosedException)
        {
            // The connection has just ended, and with it the consumer.
            return null;
        }
    }

    internal void OnCanceledByBroker()
    {
        _closeReason ??= new Amqp091BrokerException(
            $"The broker canceled the consumer of queue '{Queue}', for example because the queue was deleted.")
        {
            IsTransient = true,
        };
        EndDeliveries();
    }

    internal void OnChannelEnded(HareException reason)
    {
        if (reason is not ConnectionClosedException { IsClientInitiated: true })
        {
            _closeReason ??= reason;
        }

        EndDeliveries();
    }

    /// <summary>
    /// Ends the queue without the broker's help. Messages without acknowledgement go to the handlers, because the broker
    /// has forgotten them.
    /// </summary>
    private void EndDeliveries()
    {
        if (_isTracked)
        {
            StopDeliveries();
        }
        else
        {
            _queue.Complete(takeRest: false);
        }
    }

    private void GiveBack(in InboundMessage message)
    {
        if (_isTracked)
        {
            _session.TrySettle(MethodIds.BasicNack, message.Method.DeliveryTag, requeue: true);
        }

        message.Release();
    }

    private async Task CloseAsync()
    {
        PendingRequest<bool>? cancel;
        lock (_session.Gate)
        {
            cancel = SendCancel();
            if (_isTracked)
            {
                // After the cancel, so the broker does not send the same messages to this consumer again.
                StopDeliveries();
            }
        }

        if (cancel is not null)
        {
            await _session.WaitAsync(cancel, CancellationToken.None)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        // Without acknowledgement the broker has forgotten the messages, so the handlers get all that arrived.
        _queue.Complete(takeRest: false);
        if (!await EndsInTimeAsync(Completion).ConfigureAwait(false))
        {
            lock (_session.Gate)
            {
                StopDeliveries();
            }

            var canceling = _handlerStop.CancelAsync();
            if (!await EndsInTimeAsync(Task.WhenAll(canceling, Completion)).ConfigureAwait(false))
            {
                Amqp091Log.HandlerAbandoned(Connection.Logger, ConsumerTag);
                return;
            }
        }

        _handlerStop.Dispose();
    }

    private async Task<bool> EndsInTimeAsync(Task task)
    {
        await task.WaitAsync(Connection.Options.CloseTimeout, Connection.TimeProvider)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        return task.IsCompleted;
    }
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091Channel.cs
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Channels;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Requests;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// A channel of an <see cref="Amqp091Connection"/>. All members can be used from several threads. An error of the
/// broker closes only this channel, and a closed channel cannot be opened again.
/// </summary>
public sealed class Amqp091Channel : IAsyncDisposable, IAmqp091Topology, IAmqp091Publisher, IAmqp091Acknowledger
{
    private readonly ChannelSession _session;
    private readonly Action<Amqp091Channel> _onDisposed;
    private readonly Lock _gate = new();
    private Task? _disposal;

    internal Amqp091Channel(ChannelSession session, Action<Amqp091Channel> onDisposed)
    {
        _session = session;
        _onDisposed = onDisposed;
    }

    public int Number => _session.Number;

    public bool IsOpen => _session.IsOpen;

    /// <summary>Gets why the channel is closed, or <see langword="null"/> while it is open.</summary>
    public HareException? CloseReason => _session.CloseReason;

    /// <summary>Gets a task that finishes, without an error, when the channel can no longer be used.</summary>
    public Task Completion => _session.Ended;

    internal PublishPipeline Publishes => _session.Publishes;

    public ValueTask PublishAsync(
        string exchange,
        string routingKey,
        ReadOnlyMemory<byte> body,
        Amqp091Properties? properties = null,
        bool mandatory = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        return _session.Publishes.PublishAsync(
            new Amqp091OutgoingMessage(exchange, routingKey, body, properties, mandatory),
            cancellationToken);
    }

    public ValueTask PublishAsync(
        ReadOnlyMemory<Amqp091OutgoingMessage> messages,
        CancellationToken cancellationToken = default) =>
        _session.Publishes.PublishAsync(messages, cancellationToken);

    /// <summary>Limits the messages that the broker sends before earlier ones are settled.</summary>
    /// <param name="prefetchCount">The limit, or zero for none.</param>
    /// <param name="global">
    /// Whether the limit is shared by all consumers of the channel. Otherwise it counts for each later consumer. Quorum
    /// queues do not support the shared limit.
    /// </param>
    /// <param name="cancellationToken">Stops the waiting.</param>
    public Task QosAsync(ushort prefetchCount, bool global = false, CancellationToken cancellationToken = default) =>
        _session.CallAsync(ChannelMethods.Qos(prefetchCount, global), cancellationToken);

    /// <summary>Starts a consumer that lives as long as this channel.</summary>
    public async Task<Amqp091ChannelConsumer> ConsumeAsync(
        Amqp091ConsumerOptions options,
        Amqp091MessageHandler handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(handler);
        options.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        var consumer = new Amqp091ChannelConsumer(
            _session,
            options,
            options.ConsumerTag ?? $"hare-{Guid.NewGuid():N}",
            handler,
            this);
        try
        {
            await SubscribeAsync(consumer, options, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            lock (_session.Gate)
            {
                consumer.StopDeliveries();
            }

            throw;
        }

        consumer.Start();
        return consumer;
    }

    /// <summary>
    /// Fetches one message, or returns <see langword="null"/> when the queue is empty. A consumer is much faster for
    /// more than a few messages.
    /// </summary>
    /// <param name="queue">The queue.</param>
    /// <param name="noAck">Whether the broker counts the message as acknowledged when it sends it.</param>
    /// <param name="cancellationToken">Stops the waiting. A message that arrives later goes back to the queue.</param>
    public Task<Amqp091GetResult?> GetAsync(
        string queue,
        bool noAck = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        return _session.CallAsync(
            new PendingGet(ChannelMethods.Get(queue, noAck), noAck, late => OnLateMessage(late, noAck)),
            cancellationToken);
    }

    public void Ack(ulong deliveryTag, bool multiple = false) =>
        _session.Settle(MethodIds.BasicAck, deliveryTag, multiple, requeue: false);

    public void Nack(ulong deliveryTag, bool multiple = false, bool requeue = true) =>
        _session.Settle(MethodIds.BasicNack, deliveryTag, multiple, requeue);

    public void Reject(ulong deliveryTag, bool requeue = true) =>
        _session.Settle(MethodIds.BasicReject, deliveryTag, multiple: false, requeue);

    /// <summary>
    /// Asks the broker to deliver every unsettled message again. The earlier deliveries can no longer be settled.
    /// </summary>
    public Task RecoverAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var settlements = _session.Deliveries.Settlements;
        var request = new PendingRequest<bool>(ChannelMethods.Recover(), (ref _) =>
        {
            settlements.EndRecovery();
            return true;
        });
        lock (_session.Gate)
        {
            _session.Send(request);
            settlements.BeginRecovery();
        }

        return _session.WaitAsync(request, cancellationToken);
    }

    /// <summary>
    /// Switches the channel to transactions. Messages and settlements take effect with <see cref="TxCommitAsync"/>. The
    /// channel must be opened without publisher confirms.
    /// </summary>
    public Task TxSelectAsync(CancellationToken cancellationToken = default)
    {
        if (_session.Publishes.HasConfirms)
        {
            throw new InvalidOperationException(
                $"Transactions need a channel with {nameof(Amqp091ChannelOptions.PublisherConfirms)} set to false.");
        }

        var settlements = _session.Deliveries.Settlements;
        return SendTransactionAsync(ChannelMethods.TxSelect(), settlements.BeginTransaction, cancellationToken);
    }

    public Task TxCommitAsync(CancellationToken cancellationToken = default) =>
        SendTransactionAsync(
            ChannelMethods.TxCommit(),
            _session.Deliveries.Settlements.CommitTransaction,
            cancellationToken);

    /// <summary>
    /// Drops the messages of the transaction. Its settlements are undone too, so the deliveries must be settled again.
    /// </summary>
    public Task TxRollbackAsync(CancellationToken cancellationToken = default) =>
        SendTransactionAsync(
            ChannelMethods.TxRollback(),
            _session.Deliveries.Settlements.RollbackTransaction,
            cancellationToken);

    public Task<Amqp091QueueInfo> QueueDeclareAsync(
        string queue,
        bool durable = true,
        bool exclusive = false,
        bool autoDelete = false,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        return DeclareQueueAsync(
            TopologyMethods.QueueDeclare(queue, passive: false, durable, exclusive, autoDelete, arguments),
            cancellationToken);
    }

    public Task<Amqp091QueueInfo> QueueDeclarePassiveAsync(string queue, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        return DeclareQueueAsync(
            TopologyMethods.QueueDeclare(
                queue,
                passive: true,
                durable: false,
                exclusive: false,
                autoDelete: false,
                arguments: null),
            cancellationToken);
    }

    public Task QueueBindAsync(
        string queue,
        string exchange,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        return _session.CallAsync(
            TopologyMethods.QueueBind(queue, exchange, routingKey, arguments),
            cancellationToken);
    }

    public Task QueueUnbindAsync(
        string queue,
        string exchange,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(routingKey);
        return _session.CallAsync(
            TopologyMethods.QueueUnbind(queue, exchange, routingKey, arguments),
            cancellationToken);
    }

    public Task<long> QueuePurgeAsync(string queue, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        return CountAsync(TopologyMethods.QueuePurge(queue), cancellationToken);
    }

    public Task<long> QueueDeleteAsync(
        string queue,
        bool ifUnused = false,
        bool ifEmpty = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(queue);
        return CountAsync(TopologyMethods.QueueDelete(queue, ifUnused, ifEmpty), cancellationToken);
    }

    public Task ExchangeDeclareAsync(
        string exchange,
        string type,
        bool durable = true,
        bool autoDelete = false,
        bool isInternal = false,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        ArgumentNullException.ThrowIfNull(type);
        return _session.CallAsync(
            TopologyMethods.ExchangeDeclare(exchange, type, passive: false, durable, autoDelete, isInternal, arguments),
            cancellationToken);
    }

    public Task ExchangeDeclarePassiveAsync(string exchange, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        return _session.CallAsync(
            TopologyMethods.ExchangeDeclare(
                exchange,
                Amqp091ExchangeType.Direct,
                passive: true,
                durable: false,
                autoDelete: false,
                isInternal: false,
                arguments: null),
            cancellationToken);
    }

    public Task ExchangeBindAsync(
        string destination,
        string source,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(routingKey);
        return _session.CallAsync(
            TopologyMethods.ExchangeBind(destination, source, routingKey, arguments),
            cancellationToken);
    }

    public Task ExchangeUnbindAsync(
        string destination,
        string source,
        string routingKey,
        AmqpMap? arguments = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(routingKey);
        return _session.CallAsync(
            TopologyMethods.ExchangeUnbind(destination, source, routingKey, arguments),
            cancellationToken);
    }

    public Task ExchangeDeleteAsync(
        string exchange,
        bool ifUnused = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(exchange);
        return _session.CallAsync(TopologyMethods.ExchangeDelete(exchange, ifUnused), cancellationToken);
    }

    /// <summary>
    /// Closes the consumers, waits for open confirms and closes the channel. Each step is limited by
    /// <see cref="Amqp091ClientOptions.CloseTimeout"/>.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= Task.Run(CloseAsync, CancellationToken.None);
            return new ValueTask(_disposal);
        }
    }

    private async Task CloseAsync()
    {
        Amqp091ChannelConsumer[] consumers;
        lock (_session.Gate)
        {
            consumers = _session.Deliveries.Stop();
        }

        await Task.WhenAll(consumers.Select(consumer => consumer.DisposeAsync().AsTask())).ConfigureAwait(false);
        var timeout = _session.Connection.Options.CloseTimeout;
        await _session.Publishes.DrainAsync(timeout).ConfigureAwait(false);
        await _session.CloseAsync(timeout).ConfigureAwait(false);
        _onDisposed(this);
    }

    private async Task SubscribeAsync(
        Amqp091ChannelConsumer consumer,
        Amqp091ConsumerOptions options,
        CancellationToken cancellationToken)
    {
        var noAck = options.AcknowledgeMode == Amqp091AcknowledgeMode.None;
        var qos = new PendingRequest<bool>(
            ChannelMethods.Qos(options.Prefetch, global: false),
            static (ref _) => true);
        var consume = new PendingRequest<bool>(
            ChannelMethods.Consume(options.Queue, consumer.ConsumerTag, noAck, options.Exclusive, options.Arguments),
            static (ref _) => true,
            _ => consumer.SendCancel());
        lock (_session.Gate)
        {
            _session.ThrowIfClosed();
            _session.Deliveries.Add(consumer);
            try
            {
                // One lock for both, because the limit counts for the next consumer, whoever that is.
                if (!noAck)
                {
                    _session.Send(qos);
                }

                _session.Send(consume);
            }
            catch
            {
                _session.Deliveries.Remove(consumer.ConsumerTag);
                throw;
            }
        }

        var waiting = _session.WaitAsync(consume, cancellationToken);
        if (!noAck)
        {
            await Task.WhenAll(_session.WaitAsync(qos, cancellationToken), waiting).ConfigureAwait(false);
        }

        await waiting.ConfigureAwait(false);
    }

    private void OnLateMessage(Amqp091GetResult? late, bool noAck)
    {
        if (late is null)
        {
            return;
        }

        if (noAck)
        {
            Amqp091Log.LateMessageLost(_session.Connection.Logger);
        }
        else
        {
            _session.TrySettle(MethodIds.BasicNack, late.DeliveryTag, requeue: true);
        }
    }

    /// <summary>Sends a transaction method and changes the settlements in the same step.</summary>
    private Task SendTransactionAsync(MethodCall call, Action apply, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var request = new PendingRequest<bool>(call, static (ref _) => true);
        lock (_session.Gate)
        {
            _session.Send(request);
            apply();
        }

        return _session.WaitAsync(request, cancellationToken);
    }

    private Task<Amqp091QueueInfo> DeclareQueueAsync(MethodCall call, CancellationToken cancellationToken) =>
        _session.CallAsync(
            new PendingRequest<Amqp091QueueInfo>(
                call,
                static (ref reader) =>
                    new Amqp091QueueInfo(reader.ReadShortString(), reader.ReadUInt32(), reader.ReadUInt32())),
            cancellationToken);

    private Task<long> CountAsync(MethodCall call, CancellationToken cancellationToken) =>
        _session.CallAsync(
            new PendingRequest<long>(call, static (ref reader) => reader.ReadUInt32()),
            cancellationToken);
}
//// src/AdaskoTheBeAsT.Hare.Amqp091/Amqp091Connection.cs
using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Channels;
using AdaskoTheBeAsT.Hare.Amqp091.Connections;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Requests;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// One connection to a broker. It does not reconnect. <see cref="Amqp091Client"/> creates connections and replaces
/// lost ones.
/// </summary>
public sealed class Amqp091Connection : ISupervisedConnection
{
    private readonly ConnectionContext _context;
    private readonly Lock _gate = new();
    private readonly HashSet<Amqp091Channel> _channels = [];
    private readonly Task _credentialRefresh;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "WatchAsync disposes it after its last user ended.")]
    private readonly CancellationTokenSource _stop = new();

    private Task? _disposal;

    internal Amqp091Connection(ConnectionContext context, HareCredentials credentials)
    {
        _context = context;
        context.Metrics.ConnectionOpened();
        Amqp091Log.Connected(context.Logger, Endpoint);
        var refresher = new CredentialRefresher(context, UpdateSecretAsync);
        _credentialRefresh = refresher.RunAsync(credentials, _stop.Token);
        Completion = Task.Run(WatchAsync, CancellationToken.None);
    }

    public HareEndpoint Endpoint => _context.Frames.RemoteEndpoint;

    /// <summary>Gets what the broker told about itself, for example <c>product</c> and <c>version</c>.</summary>
    public AmqpMap ServerProperties => _context.ServerProperties;

    /// <summary>Gets the negotiated size of the largest frame.</summary>
    public int MaxFrameSize => _context.MaxFrameSize;

    /// <summary>Gets a value indicating whether channels can be opened. It is false as soon as the connection closes.</summary>
    public bool IsOpen => _context.Frames.IsOpen && Volatile.Read(ref _disposal) is null;

    /// <summary>Gets why the connection is closed, or <see langword="null"/> while it is open.</summary>
    public HareException? CloseReason => _context.Frames.CloseReason;

    /// <summary>Gets a task that finishes, without an error, when no socket, task or timer is left.</summary>
    public Task Completion { get; }

    /// <summary>
    /// Gets a value indicating whether the broker accepts no messages, for example because it has too little memory or
    /// disk space. Publishers wait during that time.
    /// </summary>
    public bool IsBlocked => _context.Blocked.IsPaused;

    /// <summary>Gets why the broker accepts no messages, or <see langword="null"/> while it does.</summary>
    public string? BlockedReason => _context.Control.BlockedReason;

    /// <summary>Opens a channel. Publisher confirms are on by default.</summary>
    public async Task<Amqp091Channel> OpenChannelAsync(
        Amqp091ChannelOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        options ??= new Amqp091ChannelOptions();
        options.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        ChannelSession session;
        Amqp091Channel channel;
        lock (_gate)
        {
            if (_disposal is not null)
            {
                throw new ConnectionClosedException("The connection is closing.") { IsClientInitiated = true };
            }

            session = _context.Channels.TryAdd(number => new ChannelSession(_context, number, options))
                      ?? throw _context.Frames.CreateClosedException();
            channel = new Amqp091Channel(session, Forget);
            _channels.Add(channel);
        }

        try
        {
            await session.CallAsync(ChannelMethods.Open(), cancellationToken).ConfigureAwait(false);
            if (options.PublisherConfirms)
            {
                await session.CallAsync(ChannelMethods.ConfirmSelect(), cancellationToken).ConfigureAwait(false);
            }

            return channel;
        }
        catch
        {
            // Not awaited, because a broker that did not answer the first request may not answer the close either. The
            // connection keeps the channel until it is closed.
            _ = channel.DisposeAsync().AsTask();
            throw;
        }
    }

    /// <summary>
    /// Replaces the password or the access token of this connection. The client does it on its own when the credentials
    /// have an expiry.
    /// </summary>
    public Task UpdateSecretAsync(string newSecret, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(newSecret);
        var call = ConnectionMethods.UpdateSecret(newSecret, "Renewed by the client.");
        return _context.Control.CallAsync(
            new MethodFrame(0, call, _context.MaxFrameSize),
            new PendingRequest<bool>(call, static (ref _) => true),
            _context.Options.RequestTimeout,
            cancellationToken);
    }

    /// <summary>
    /// Closes all channels, says goodbye to the broker and closes the socket. A broker that does not answer cannot hold
    /// it up for longer than the close timeout per step.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            if (_disposal is null)
            {
                Volatile.Write(ref _disposal, Task.Run(CloseAsync, CancellationToken.None));
            }

            return new ValueTask(_disposal);
        }
    }

    private void Forget(Amqp091Channel channel)
    {
        lock (_gate)
        {
            _channels.Remove(channel);
        }
    }

    private async Task CloseAsync()
    {
        Amqp091Channel[] channels;
        lock (_gate)
        {
            channels = [.. _channels];
        }

        await Task.WhenAll(channels.Select(channel => channel.DisposeAsync().AsTask())).ConfigureAwait(false);
        await _context.Control.CloseAsync(_context.Options.CloseTimeout).ConfigureAwait(false);
        await _context.Frames.DisposeAsync().ConfigureAwait(false);
        await Completion.ConfigureAwait(false);
    }

    private async Task WatchAsync()
    {
        await _context.Frames.Completion.ConfigureAwait(false);
        await _stop.CancelAsync().ConfigureAwait(false);
        await _credentialRefresh.ConfigureAwait(false);
        _stop.Dispose();
        var isClientInitiated = CloseReason is ConnectionClosedException { IsClientInitiated: true };
        _context.Metrics.ConnectionClosed(isClientInitiated);
        if (isClientInitiated)
        {
            Amqp091Log.ConnectionClosed(_context.Logger, Endpoint);
        }
        else
        {
            Amqp091Log.ConnectionLost(_context.Logger, Endpoint, CloseReason?.Message ?? string.Empty);
        }
    }
}
