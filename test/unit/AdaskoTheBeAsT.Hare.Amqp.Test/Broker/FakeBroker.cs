using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.TestKit;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Amqp.Test.Broker;

/// <summary>
/// An AMQP 1.0 broker in memory. It answers like RabbitMQ, and a test can take over any frame with
/// <see cref="Interceptor"/>.
/// </summary>
internal sealed class FakeBroker
{
    private readonly ConcurrentQueue<BrokerConnection> _connections = new();
    private volatile Func<BrokerConnection, BrokerFrame, bool>? _interceptor;
    private int _nextReplyQueueId;

    public FakeBroker(CancellationToken cancellationToken)
    {
        Transports = new InMemoryTransportFactory((
            transport,
            _) =>
        {
            var connection = new BrokerConnection(this, transport);
            _connections.Enqueue(connection);
            return connection.RunAsync(cancellationToken);
        });
    }

    public InMemoryTransportFactory Transports { get; }

    public IReadOnlyCollection<BrokerConnection> Connections => _connections;

    /// <summary>Gets the newest connection.</summary>
    public BrokerConnection Connection => _connections.Last();

    public uint MaxFrameSize { get; init; } = 128 * 1024;

    public ulong MaxMessageSize { get; init; } = 16 * 1024 * 1024;

    public AmqpValue IdleTimeoutMilliseconds { get; init; }

    public string Version { get; init; } = "4.4.2";

    public uint InitialSequenceNumber { get; init; }

    public uint SessionWindow { get; init; } = 2048;

    public uint LinkCredit { get; init; } = 1000;

    /// <summary>Gets a value indicating whether the broker gives new credit after half of it is used.</summary>
    public bool RefillsCredit { get; init; } = true;

    /// <summary>Gets a value indicating whether every published message is accepted at once.</summary>
    public bool AcceptsMessages { get; init; } = true;

    /// <summary>Gets or sets a function that returns true when it handled the frame.</summary>
    public Func<BrokerConnection, BrokerFrame, bool>? Interceptor
    {
        get => _interceptor;
        set => _interceptor = value;
    }

    /// <summary>Gets a function that answers management requests, or returns null to stay silent.</summary>
    public Func<string, string, AmqpValue, BrokerResponse?> Answer { get; init; } = AnswerDefault;

    public int NextReplyQueueId() => Interlocked.Increment(ref _nextReplyQueueId);

    public bool OnFrame(
        BrokerConnection connection,
        BrokerFrame frame) =>
        _interceptor?.Invoke(connection, frame) ?? false;

    public AmqpClient CreateClient(
        Func<AmqpClientOptions, AmqpClientOptions>? configure = null,
        TimeProvider? timeProvider = null,
        ILoggerFactory? loggerFactory = null)
    {
        var options = new AmqpClientOptions
        {
            TransportFactory = Transports,
            Heartbeat = TimeSpan.Zero,
            ReconnectPolicy = new ExponentialBackoffReconnectPolicy(
                TimeSpan.FromMilliseconds(1),
                TimeSpan.FromMilliseconds(20),
                maxAttempts: int.MaxValue),
        };
        return new AmqpClient(configure?.Invoke(options) ?? options, loggerFactory, timeProvider: timeProvider);
    }

    private static BrokerResponse AnswerDefault(
        string method,
        string path,
        AmqpValue body)
    {
        if (path.StartsWith("/queues/", StringComparison.Ordinal))
        {
            return method switch
            {
                "PUT" => BrokerResponse.CreateQueueInfo(path["/queues/".Length..], status: 201),
                "DELETE" => new BrokerResponse(
                    200,
                    new AmqpMap
                    {
                        ["message_count"] = 3UL,
                    }),
                _ => new BrokerResponse(404, "no such queue"),
            };
        }

        return new BrokerResponse(204);
    }
}
