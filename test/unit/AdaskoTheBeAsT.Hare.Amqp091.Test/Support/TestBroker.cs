using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.TestKit;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>
/// A broker in memory. It accepts everything, and a test replaces the answers it cares about.
/// </summary>
internal sealed class TestBroker
{
    private readonly ConcurrentDictionary<uint, Action<BrokerConnection, BrokerFrame>> _handlers = new();
    private readonly ConcurrentQueue<BrokerConnection> _connections = new();
    private readonly ConcurrentQueue<Subscription> _subscriptions = new();

    public TestBroker()
    {
        Transports = new InMemoryTransportFactory((
            transport,
            index) =>
        {
            var connection = new BrokerConnection(this, transport, index);
            _connections.Enqueue(connection);
            return connection.RunAsync();
        });
        AnswerConnection();
        AnswerChannel();
        AnswerTopology();
    }

    public InMemoryTransportFactory Transports { get; }

    public IReadOnlyCollection<BrokerConnection> Connections => _connections;

    public BrokerConnection Connection => _connections.First();

    public IReadOnlyCollection<Subscription> Subscriptions => _subscriptions;

    /// <summary>Gets or sets what happens after the protocol header. The default sends <c>connection.start</c>.</summary>
    public Action<BrokerConnection> OnGreeting { get; set; } = static connection => connection.Send(Start());

    /// <summary>
    /// Gets or sets what happens with a published message. The default confirms it if the channel is in confirm mode.
    /// </summary>
    public Action<BrokerConnection, BrokerMessage> OnMessage { get; set; } =
        static (
            connection,
            message) =>
        {
            if (connection.Sent(MethodIds.ConfirmSelect).Any(frame => frame.Channel == message.Channel))
            {
                connection.Send(Wire.Answer(message.Channel, isAccepted: true, message.Sequence));
            }
        };

    public static byte[] Start(
        string mechanisms = "PLAIN AMQPLAIN",
        byte minorVersion = 9,
        bool reportsFailedLogin = true) =>
        Wire.Method(
            0,
            MethodIds.ConnectionStart,
            writer =>
            {
                writer.WriteByte(0);
                writer.WriteByte(minorVersion);
                FieldTableWriter.WriteTable(
                    writer,
                    new AmqpMap
                    {
                        {
                            "product", nameof(TestBroker)
                        },
                        {
                            "capabilities", new AmqpMap
                            {
                                {
                                    "authentication_failure_close", reportsFailedLogin
                                },
                            }
                        },
                    });
                writer.WriteLongString(mechanisms);
                writer.WriteLongString("en_US");
            });

    public static byte[] Tune(
        ushort maxChannels = 2047,
        uint maxFrameSize = 131072,
        ushort heartbeat = 60) =>
        Wire.Method(
            0,
            MethodIds.ConnectionTune,
            writer =>
            {
                writer.WriteUInt16(maxChannels);
                writer.WriteUInt32(maxFrameSize);
                writer.WriteUInt16(heartbeat);
            });

    /// <summary>Replaces the answer to a method.</summary>
    public void On(
        uint method,
        Action<BrokerConnection, BrokerFrame> handler) =>
        _handlers[method] = handler;

    /// <summary>Makes the broker keep silent about a method.</summary>
    public void Ignore(uint method) => _handlers.TryRemove(method, out _);

    /// <summary>Answers a method with another method on the same channel.</summary>
    public void Answer(
        uint method,
        uint reply,
        Action<PooledBufferWriter>? arguments = null) =>
        On(
            method,
            (
                connection,
                frame) => connection.Send(Wire.Method(frame.Channel, reply, arguments)));

    public void OnMethod(
        BrokerConnection connection,
        BrokerFrame frame)
    {
        if (_handlers.TryGetValue(frame.Method, out var handler))
        {
            handler(connection, frame);
        }
    }

    public Amqp091ClientOptions CreateOptions() =>
        new()
        {
            TransportFactory = Transports,
            Heartbeat = TimeSpan.Zero,
            ReconnectPolicy = new ExponentialBackoffReconnectPolicy(
                TimeSpan.FromMilliseconds(1),
                TimeSpan.FromMilliseconds(20),
                maxAttempts: 200),
        };

    public Amqp091Client CreateClient(
        Func<Amqp091ClientOptions, Amqp091ClientOptions>? configure = null,
        ILoggerFactory? loggerFactory = null,
        TimeProvider? timeProvider = null)
    {
        var options = CreateOptions();
        return new Amqp091Client(configure?.Invoke(options) ?? options, loggerFactory, timeProvider: timeProvider);
    }

    public async Task<BrokerConnection> WaitForConnectionAsync(int number)
    {
        await Eventually.TrueAsync(() => _connections.Count >= number, "the client connected often enough");
        return _connections.ElementAt(number - 1);
    }

    /// <summary>Waits until the client has registered this many consumers and returns the last one.</summary>
    public async Task<Subscription> WaitForSubscriptionAsync(int number = 1)
    {
        await Eventually.TrueAsync(() => _subscriptions.Count >= number, "the client subscribed often enough");
        return _subscriptions.ElementAt(number - 1);
    }

    /// <summary>Registers a consumer and answers. A test that replaces the answer can call this later.</summary>
    public void AcceptConsumer(
        BrokerConnection connection,
        BrokerFrame frame)
    {
        var arguments = frame.Arguments;
        _ = arguments.ReadUInt16();
        var queue = arguments.ReadShortString();
        var tag = arguments.ReadShortString();
        var noAck = (arguments.ReadByte() & 0b10) != 0;
        connection.Send(
            Wire.Method(
                frame.Channel,
                MethodIds.BasicConsumeOk,
                writer => writer.WriteShortString(tag)));
        _subscriptions.Enqueue(new Subscription(connection, frame.Channel, queue, tag, noAck));
    }

    private void AnswerConnection()
    {
        On(
            MethodIds.ConnectionStartOk,
            static (
                connection,
                _) => connection.Send(Tune()));
        Answer(
            MethodIds.ConnectionOpen,
            MethodIds.ConnectionOpenOk,
            static writer => writer.WriteShortString(string.Empty));
        Answer(MethodIds.ConnectionUpdateSecret, MethodIds.ConnectionUpdateSecretOk);
        On(
            MethodIds.ConnectionClose,
            static (
                connection,
                _) =>
            {
                connection.Send(Wire.Method(0, MethodIds.ConnectionCloseOk));
                connection.Drop();
            });
        On(
            MethodIds.ConnectionCloseOk,
            static (
                connection,
                _) => connection.Drop());
    }

    private void AnswerChannel()
    {
        Answer(MethodIds.ChannelOpen, MethodIds.ChannelOpenOk, static writer => writer.WriteLongString(string.Empty));
        Answer(MethodIds.ChannelClose, MethodIds.ChannelCloseOk);
        Answer(MethodIds.ConfirmSelect, MethodIds.ConfirmSelectOk);
        Answer(MethodIds.TxSelect, MethodIds.TxSelectOk);
        Answer(MethodIds.TxCommit, MethodIds.TxCommitOk);
        Answer(MethodIds.TxRollback, MethodIds.TxRollbackOk);
        Answer(MethodIds.BasicQos, MethodIds.BasicQosOk);
        Answer(MethodIds.BasicRecover, MethodIds.BasicRecoverOk);
        Answer(MethodIds.BasicGet, MethodIds.BasicGetEmpty, static writer => writer.WriteShortString(string.Empty));
        On(MethodIds.BasicConsume, AcceptConsumer);
        On(
            MethodIds.BasicCancel,
            static (
                connection,
                frame) =>
            {
                var arguments = frame.Arguments;
                var tag = arguments.ReadShortString();
                connection.Send(
                    Wire.Method(
                        frame.Channel,
                        MethodIds.BasicCancelOk,
                        writer => writer.WriteShortString(tag)));
            });
    }

    private void AnswerTopology()
    {
        Answer(MethodIds.ExchangeDeclare, MethodIds.ExchangeDeclareOk);
        Answer(MethodIds.ExchangeDelete, MethodIds.ExchangeDeleteOk);
        Answer(MethodIds.ExchangeBind, MethodIds.ExchangeBindOk);
        Answer(MethodIds.ExchangeUnbind, MethodIds.ExchangeUnbindOk);
        Answer(MethodIds.QueueBind, MethodIds.QueueBindOk);
        Answer(MethodIds.QueueUnbind, MethodIds.QueueUnbindOk);
        Answer(MethodIds.QueuePurge, MethodIds.QueuePurgeOk, static writer => writer.WriteUInt32(3));
        Answer(MethodIds.QueueDelete, MethodIds.QueueDeleteOk, static writer => writer.WriteUInt32(4));
        On(
            MethodIds.QueueDeclare,
            static (
                connection,
                frame) =>
            {
                var arguments = frame.Arguments;
                _ = arguments.ReadUInt16();
                var queue = arguments.ReadShortString();
                connection.Send(
                    Wire.Method(
                        frame.Channel,
                        MethodIds.QueueDeclareOk,
                        writer =>
                        {
                            writer.WriteShortString(queue);
                            writer.WriteUInt32(5);
                            writer.WriteUInt32(2);
                        }));
            });
    }
}
