using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using AdaskoTheBeAsT.Hare.TestKit;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>A broker in memory. Connection 0 is normally the one that the client uses to locate streams.</summary>
internal sealed class TestBroker
{
    private readonly ConcurrentQueue<BrokerConnection> _connections = new();
    private readonly ConcurrentQueue<PublishedMessage> _received = new();
    private readonly ConcurrentQueue<PublishedMessage> _stored = new();

    public TestBroker()
    {
        Transports = new InMemoryTransportFactory(RunAsync);
    }

    public BrokerScript Script { get; init; } = new();

    public InMemoryTransportFactory Transports { get; }

    /// <summary>Gets or sets the code that sees every frame first. It returns true to suppress the normal answer.</summary>
    public Func<BrokerConnection, ClientFrame, bool>? Intercept { get; set; }

    public bool IsConfirming { get; set; } = true;

    public IReadOnlyCollection<BrokerConnection> Connections => _connections;

    /// <summary>Gets every published message, with the ones that are sent again.</summary>
    public IReadOnlyCollection<PublishedMessage> Received => _received;

    /// <summary>Gets the messages without the duplicates that a real broker would drop.</summary>
    public IReadOnlyCollection<PublishedMessage> Stored => _stored;

    /// <summary>Gets all subscribe requests, those of older connections first.</summary>
    public IReadOnlyList<SubscribeRequest> Subscriptions =>
    [
        .. _connections.SelectMany(connection => connection.Get(StreamCommandKey.Subscribe))
            .Select(SubscribeRequest.Read),
    ];

    public StreamClientOptions CreateOptions() =>
        new()
        {
            TransportFactory = Transports,
            ReconnectPolicy = new ExponentialBackoffReconnectPolicy(
                TimeSpan.FromMilliseconds(1),
                TimeSpan.FromMilliseconds(5),
                maxAttempts: int.MaxValue),
            CloseTimeout = TimeSpan.FromSeconds(5),
        };

    public StreamClient CreateClient(
        Func<StreamClientOptions, StreamClientOptions>? change = null,
        TimeProvider? time = null,
        ILoggerFactory? loggers = null,
        IMeterFactory? meters = null)
    {
        var options = CreateOptions();
        return new StreamClient(change?.Invoke(options) ?? options, loggers, meters, time);
    }

    public async Task<BrokerConnection> WaitForConnectionAsync(int index)
    {
        await Eventually.TrueAsync(
            () => _connections.Count > index,
            string.Create(CultureInfo.InvariantCulture, $"the client opens connection {index}"));
        return _connections.ElementAt(index);
    }

    /// <summary>Waits until any connection received the command so often, and returns the connection of the last one.</summary>
    public async Task<BrokerConnection> WaitForAsync(
        ushort key,
        int count = 1)
    {
        await Eventually.TrueAsync(
            () => _connections.Sum(connection => connection.Get(key).Length) >= count,
            string.Create(CultureInfo.InvariantCulture, $"the client sends 0x{key:x4} {count} times"));
        return _connections.Last(connection => connection.Get(key).Length > 0);
    }

    /// <summary>Waits until so many consumers were declared, and returns all of them.</summary>
    public async Task<IReadOnlyList<SubscribeRequest>> WaitForSubscriptionsAsync(int count)
    {
        await WaitForAsync(StreamCommandKey.Subscribe, count);
        return Subscriptions;
    }

    public void Store(
        PublishedMessage[] messages,
        string publisherKey)
    {
        var isNamed = !publisherKey.StartsWith('@');
        foreach (var message in messages)
        {
            _received.Enqueue(message);
            var last = Script.Sequences.GetValueOrDefault(publisherKey);
            if (isNamed && message.Id <= last)
            {
                continue;
            }

            if (isNamed)
            {
                Script.Sequences[publisherKey] = message.Id;
            }

            _stored.Enqueue(message);
        }
    }

    private Task RunAsync(
        InMemoryTransport transport,
        int index)
    {
        var connection = new BrokerConnection(this, transport);
        _connections.Enqueue(connection);
        return connection.RunAsync();
    }
}
