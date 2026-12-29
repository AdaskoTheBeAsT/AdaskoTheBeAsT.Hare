using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.TestKit;

namespace AdaskoTheBeAsT.Hare.Amqp.Test.Broker;

/// <summary>One connection of the <see cref="FakeBroker"/>.</summary>
internal sealed class BrokerConnection
{
    private readonly FakeBroker _broker;
    private readonly Lock _gate = new();
    private readonly Dictionary<ushort, BrokerSession> _sessions = [];
    private readonly ConcurrentDictionary<(ushort Channel, uint Handle), BrokerLink> _links = new();
    private int _nextTxnId;

    public BrokerConnection(
        FakeBroker broker,
        InMemoryTransport transport)
    {
        _broker = broker;
        Transport = transport;
    }

    public InMemoryTransport Transport { get; }

    /// <summary>Gets everything that the client sent.</summary>
    public ConcurrentQueue<BrokerFrame> Frames { get; } = new();

    public ConcurrentQueue<BrokerMessage> Messages { get; } = new();

    public IReadOnlyCollection<BrokerLink> Links => [.. _links.Values];

    public BrokerLink GetLink(string address) =>
        _links.Values.Single(link => string.Equals(link.Address, address, StringComparison.Ordinal));

    public IReadOnlyList<BrokerFrame> GetFrames(ulong code) => [.. Frames.Where(frame => frame.Code == code)];

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        while (await ReadAsync(cancellationToken) is { } frame)
        {
            Frames.Enqueue(frame);
            if (!_broker.OnFrame(this, frame))
            {
                Handle(frame);
            }
        }
    }

    public void Send(
        ushort channel,
        ulong code,
        params AmqpValue[] fields) =>
        SendRaw(BrokerFrame.Encode(channel, code, fields));

    public void SendRaw(byte[] bytes)
    {
        lock (_gate)
        {
            Transport.Broker.Send(bytes);
        }
    }

    /// <summary>Gives the client credit for a link and frames for its session.</summary>
    public void SendCredit(
        BrokerLink link,
        uint credit,
        uint window,
        bool drain = false,
        bool echo = false)
    {
        lock (_gate)
        {
            var session = _sessions[link.Channel];
            session.TransfersSinceFlow = 0;
            session.MessagesSinceFlow = 0;
            Send(
                link.Channel,
                PerformativeCode.Flow,
                session.NextIncomingId,
                window,
                session.NextOutgoingId,
                (uint)int.MaxValue,
                link.Handle,
                link.IsClientSender ? link.DeliveryCount : AmqpValue.Null,
                credit,
                AmqpValue.Null,
                drain,
                echo);
        }
    }

    /// <summary>Sends a message to the client and returns its delivery-id.</summary>
    public uint Deliver(
        BrokerLink link,
        AmqpMessage message,
        bool isSettled = false,
        int parts = 1,
        byte[]? deliveryTag = null,
        bool isResumed = false)
    {
        using var writer = new PooledBufferWriter();
        message.Write(writer);
        return DeliverEncoded(link, writer.WrittenSpan.ToArray(), isSettled, parts, deliveryTag, isResumed);
    }

    public uint DeliverEncoded(
        BrokerLink link,
        byte[] encoded,
        bool isSettled = false,
        int parts = 1,
        byte[]? deliveryTag = null,
        bool isResumed = false)
    {
        lock (_gate)
        {
            var session = _sessions[link.Channel];
            var deliveryId = session.NextDeliveryId;
            session.NextDeliveryId = unchecked(deliveryId + 1);
            link.DeliveryCount = unchecked(link.DeliveryCount + 1);
            var size = encoded.Length == 0 ? 0 : (encoded.Length + parts - 1) / parts;
            var tag = deliveryTag ?? [1];
            for (var part = 0; part < parts; part++)
            {
                session.NextOutgoingId = unchecked(session.NextOutgoingId + 1);
                var fields = CreateTransferFields(link.Handle, isSettled, part < parts - 1, isResumed);
                if (part == 0)
                {
                    fields[1] = deliveryId;
                    fields[2] = tag;
                    fields[3] = 0u;
                }

                var payload = size == 0 ? [] : encoded.Skip(part * size).Take(size).ToArray();
                SendRaw(BrokerFrame.Encode(link.Channel, PerformativeCode.Transfer, fields, payload));
            }

            return deliveryId;
        }
    }

    /// <summary>Answers messages of a publisher.</summary>
    public void Settle(
        BrokerLink link,
        uint first,
        uint? last,
        ulong outcome,
        AmqpValue error = default) =>
        Send(
            link.Channel,
            PerformativeCode.Disposition,
            true,
            first,
            last is { } end ? end : AmqpValue.Null,
            true,
            error.IsNull ? BrokerFrame.Describe(outcome) : BrokerFrame.Describe(outcome, error));

    /// <summary>Answers a transactional transfer with <c>transactional-state</c>.</summary>
    public void SettleTransactional(
        BrokerLink link,
        uint first,
        uint? last,
        byte[] transactionId,
        ulong outcome,
        AmqpValue error = default)
    {
        var inner = error.IsNull ? BrokerFrame.Describe(outcome) : BrokerFrame.Describe(outcome, error);
        Send(
            link.Channel,
            PerformativeCode.Disposition,
            true,
            first,
            last is { } end ? end : AmqpValue.Null,
            true,
            BrokerFrame.Describe(PerformativeCode.TransactionalState, transactionId, inner));
    }

    public void Respond(
        ushort channel,
        AmqpValue correlationId,
        BrokerResponse response)
    {
        var link = _links.Values.Single(link => link.Channel == channel && !link.IsClientSender);
        Deliver(
            link,
            new AmqpMessage
            {
                Properties = new AmqpProperties
                {
                    CorrelationId = correlationId,
                    Subject = response.Status.ToString(CultureInfo.InvariantCulture),
                    To = "$me",
                },
                ValueBody = response.Body,
            },
            isSettled: true);
    }

    public void Handle(BrokerFrame frame)
    {
        switch (frame.Code)
        {
            case 0:
                OnHeader(frame);
                break;
            case PerformativeCode.SaslInit:
                Send(0, PerformativeCode.SaslOutcome, (byte)0);
                break;
            case PerformativeCode.Open:
                OnOpen();
                break;
            case PerformativeCode.Begin:
                OnBegin(frame);
                break;
            case PerformativeCode.Attach:
                OnAttach(frame);
                break;
            case PerformativeCode.Flow:
                OnFlow(frame);
                break;
            case PerformativeCode.Transfer:
                OnTransfer(frame);
                break;
            case PerformativeCode.Detach:
                _links.TryRemove((frame.Channel, (uint)frame[0].AsInt64()), out _);
                Send(
                    frame.Channel,
                    PerformativeCode.Detach,
                    frame[0],
                    frame[1].IsNull ? AmqpValue.FromBoolean(value: true) : frame[1]);
                break;
            case PerformativeCode.End:
                RemoveSession(frame.Channel);
                Send(frame.Channel, PerformativeCode.End);
                break;
            case PerformativeCode.Close:
                Send(0, PerformativeCode.Close);
                break;
            default:
                break;
        }
    }

    /// <summary>Refuses a link: it attaches without a source or target and is detached with an error.</summary>
    public void Refuse(
        BrokerFrame attach,
        string condition)
    {
        Send(
            attach.Channel,
            PerformativeCode.Attach,
            attach[0],
            attach[1],
            !attach[2].AsBoolean(),
            attach[3],
            attach[4],
            AmqpValue.Null,
            AmqpValue.Null,
            AmqpValue.Null,
            AmqpValue.Null,
            0u);
        Detach(attach.Channel, (uint)attach[1].AsInt64(), condition);
    }

    public void Detach(
        ushort channel,
        uint handle,
        string condition,
        bool closed = true) =>
        Send(channel, PerformativeCode.Detach, handle, closed, BrokerFrame.Error(condition));

    /// <summary>Suspends a link without closing its terminus (<c>closed=false</c>).</summary>
    public void SuspendLink(
        ushort channel,
        uint handle) =>
        Send(channel, PerformativeCode.Detach, handle, false);

    /// <summary>Ends a session with an error, as RabbitMQ does for a missing queue.</summary>
    public void EndSession(
        ushort channel,
        string condition)
    {
        RemoveSession(channel);
        Send(channel, PerformativeCode.End, BrokerFrame.Error(condition));
    }

    /// <summary>Forgets a session that the broker ended itself.</summary>
    public void RemoveSession(ushort channel)
    {
        lock (_gate)
        {
            _sessions.Remove(channel);
            foreach (var key in _links.Keys.Where(key => key.Channel == channel))
            {
                _links.TryRemove(key, out _);
            }
        }
    }

    /// <summary>Registers the link and replies with an Attach performative, optionally including an unsettled map.</summary>
    public BrokerLink AcceptAttach(
        BrokerFrame frame,
        AmqpMap? unsettled = null,
        bool incompleteUnsettled = false)
    {
        var isClientSender = !frame[2].AsBoolean();
        var source = frame[5].AsDescribed().Value.AsList();
        var targetDescribed = frame[6].AsDescribed();
        var isCoordinator = targetDescribed.Descriptor.AsUInt64() == PerformativeCode.Coordinator;
        var isDynamicSource = !isClientSender && source.Count > 4 && !source[4].IsNull && source[4].AsBoolean();
        var (address, responseSource) = ResolveAttachTarget(
            frame,
            source,
            targetDescribed.Value.AsList(),
            isClientSender,
            isCoordinator,
            isDynamicSource);

        var link = new BrokerLink
        {
            Channel = frame.Channel,
            Handle = (uint)frame[1].AsInt64(),
            Name = frame[0].AsString(),
            IsClientSender = isClientSender,
            Address = address,
            IsCoordinator = isCoordinator,
            IsDynamicSource = isDynamicSource,
            Filter = source.Count > 7 && !source[7].IsNull ? source[7].AsMap() : null,
            Properties = frame[13].IsNull ? null : frame[13].AsMap(),
            DeliveryCount = isClientSender ? (uint)frame[9].AsInt64() : _broker.InitialSequenceNumber,
        };
        lock (_gate)
        {
            _links[(link.Channel, link.Handle)] = link;
            Send(
                frame.Channel,
                PerformativeCode.Attach,
                frame[0],
                frame[1],
                isClientSender,
                frame[3],
                frame[4],
                responseSource,
                frame[6],
                unsettled is null ? AmqpValue.Null : unsettled,
                incompleteUnsettled ? AmqpValue.FromBoolean(value: true) : AmqpValue.Null,
                isClientSender ? AmqpValue.Null : link.DeliveryCount,
                _broker.MaxMessageSize);
            if (isClientSender)
            {
                SendCredit(link, _broker.LinkCredit, _broker.SessionWindow);
            }
        }

        return link;
    }

    private static AmqpValue[] CreateTransferFields(
        uint handle,
        bool isSettled,
        bool hasMore,
        bool isResumed)
    {
        if (isResumed)
        {
            return
            [
                handle,
                AmqpValue.Null,
                AmqpValue.Null,
                AmqpValue.Null,
                isSettled,
                hasMore,
                AmqpValue.Null,
                AmqpValue.Null,
                true,
            ];
        }

        return [handle, AmqpValue.Null, AmqpValue.Null, AmqpValue.Null, isSettled, hasMore];
    }

    private static uint? ToUInt32(AmqpValue value) => value.IsNull ? null : (uint)value.AsInt64();

    private static byte[]? ExtractTransactionId(AmqpValue stateField)
    {
        if (stateField.IsNull
            || stateField.Kind != AmqpValueKind.Described)
        {
            return null;
        }

        var described = stateField.AsDescribed();
        if (described.Descriptor.AsUInt64() != PerformativeCode.TransactionalState)
        {
            return null;
        }

        var fields = described.Value.AsList();
        return fields.Count > 0 && fields[0].Kind == AmqpValueKind.Binary
            ? fields[0].AsBinary().ToArray()
            : null;
    }

    private async Task<BrokerFrame?> ReadAsync(CancellationToken cancellationToken)
    {
        var header = await Transport.Broker.ReadExactlyAsync(InboundFrame.HeaderSize, cancellationToken);
        if (header is null
            || InboundFrame.IsProtocolHeader(header))
        {
            return header is null ? null : BrokerFrame.Parse(header);
        }

        var length = BinaryPrimitives.ReadInt32BigEndian(header) - header.Length;
        var body = await Transport.Broker.ReadExactlyAsync(length, cancellationToken);
        return body is null ? null : BrokerFrame.Parse([.. header, .. body]);
    }

    private void OnHeader(BrokerFrame frame)
    {
        if (!InboundFrame.IsProtocolHeader(frame.Bytes))
        {
            return;
        }

        SendRaw(frame.Bytes);
        if (frame.Bytes[4] == (byte)ProtocolId.Sasl)
        {
            Send(
                0,
                PerformativeCode.SaslMechanisms,
                AmqpValue.FromArray(AmqpValue.FromSymbol("ANONYMOUS"), AmqpValue.FromSymbol("PLAIN")));
        }
    }

    private void OnOpen() =>
        Send(
            0,
            PerformativeCode.Open,
            "fake-broker",
            AmqpValue.Null,
            _broker.MaxFrameSize,
            (ushort)255,
            _broker.IdleTimeoutMilliseconds,
            AmqpValue.Null,
            AmqpValue.Null,
            AmqpValue.Null,
            AmqpValue.Null,
            new AmqpMap
            {
                ["product"] = "Fake",
                ["version"] = _broker.Version,
            });

    private void OnBegin(BrokerFrame frame)
    {
        lock (_gate)
        {
            _sessions[frame.Channel] = new BrokerSession
            {
                NextIncomingId = (uint)frame[1].AsInt64(),
                NextOutgoingId = _broker.InitialSequenceNumber,
                NextDeliveryId = _broker.InitialSequenceNumber,
            };
            Send(
                frame.Channel,
                PerformativeCode.Begin,
                frame.Channel,
                _broker.InitialSequenceNumber,
                _broker.SessionWindow,
                (uint)int.MaxValue,
                255u);
        }
    }

    private void OnAttach(BrokerFrame frame) => _ = AcceptAttach(frame);

    private (string? Address, AmqpValue ResponseSource) ResolveAttachTarget(
        BrokerFrame frame,
        IReadOnlyList<AmqpValue> source,
        IReadOnlyList<AmqpValue> target,
        bool isClientSender,
        bool isCoordinator,
        bool isDynamicSource)
    {
        if (isCoordinator)
        {
            return (null, frame[5]);
        }

        if (isDynamicSource)
        {
            var generated = string.Create(
                CultureInfo.InvariantCulture,
                $"/queues/amq.rabbitmq.reply-to.{_broker.NextReplyQueueId()}");
            var updatedSource = source.ToArray();
            updatedSource[0] = generated;
            return (generated, BrokerFrame.Describe(PerformativeCode.Source, updatedSource));
        }

        var rawAddress = isClientSender ? target[0] : source[0];
        return (rawAddress.IsNull ? null : rawAddress.AsString(), frame[5]);
    }

    private void OnFlow(BrokerFrame frame)
    {
        if (ToUInt32(frame[4]) is { } handle
            && _links.TryGetValue((frame.Channel, handle), out var link))
        {
            link.Credit = ToUInt32(frame[6]) ?? 0;
        }
    }

    private void OnTransfer(BrokerFrame frame)
    {
        var link = _links[(frame.Channel, (uint)frame[0].AsInt64())];
        BrokerMessage? message = null;
        lock (_gate)
        {
            var session = _sessions[frame.Channel];
            session.NextIncomingId = unchecked(session.NextIncomingId + 1);
            session.TransfersSinceFlow++;
            if (session.PartialFrames == 0)
            {
                session.PartialDeliveryId = ToUInt32(frame[1]) ?? session.PartialDeliveryId;
                session.PartialDeliveryTag = frame[2].Kind == AmqpValueKind.Binary
                    ? frame[2].AsBinary().ToArray()
                    : null;
                session.PartialTransactionId = ExtractTransactionId(frame[7]);
                session.PartialIsResumed = !frame[8].IsNull && frame[8].AsBoolean();
                session.PartialIsSettled = !frame[4].IsNull && frame[4].AsBoolean();
            }

            session.PartialMessage.AddRange(frame.Payload);
            session.PartialFrames++;
            if (!frame[5].AsBoolean())
            {
                message = new BrokerMessage(
                    link,
                    session.PartialDeliveryId,
                    session.PartialFrames,
                    session.PartialMessage.ToArray(),
                    session.PartialDeliveryTag,
                    session.PartialTransactionId,
                    session.PartialIsResumed,
                    session.PartialIsSettled);
                session.PartialMessage.Clear();
                session.PartialFrames = 0;
                session.PartialDeliveryTag = null;
                session.PartialTransactionId = null;
                session.PartialIsResumed = false;
                session.PartialIsSettled = false;
                session.MessagesSinceFlow++;
                link.DeliveryCount = unchecked(link.DeliveryCount + 1);
            }

            if (_broker.RefillsCredit
                && (session.TransfersSinceFlow >= Math.Max(1, _broker.SessionWindow / 2)
                    || session.MessagesSinceFlow >= Math.Max(1, _broker.LinkCredit / 2)))
            {
                SendCredit(link, _broker.LinkCredit, _broker.SessionWindow);
            }
        }

        if (message is not null)
        {
            OnMessage(message);
        }
    }

    private void OnMessage(BrokerMessage message)
    {
        Messages.Enqueue(message);
        if (message.Link.IsCoordinator)
        {
            OnCoordinatorCommand(message);
        }
        else if (string.Equals(message.Link.Address, "/management", StringComparison.Ordinal))
        {
            OnRequest(message);
        }
        else if (_broker.AcceptsMessages
                 && !message.IsSettled)
        {
            if (message.TransactionId is { } txnId)
            {
                SettleTransactional(message.Link, message.DeliveryId, last: null, txnId, PerformativeCode.Accepted);
            }
            else
            {
                Settle(message.Link, message.DeliveryId, last: null, PerformativeCode.Accepted);
            }
        }
    }

    private void OnCoordinatorCommand(BrokerMessage message)
    {
        var view = AmqpMessageView.Parse(message.Encoded);
        var described = view.ValueBody.AsDescribed();
        var code = described.Descriptor.AsUInt64();
        if (code == PerformativeCode.Declare)
        {
            var id = new byte[4];
            BinaryPrimitives.WriteInt32BigEndian(id, Interlocked.Increment(ref _nextTxnId));
            Send(
                message.Link.Channel,
                PerformativeCode.Disposition,
                true,
                message.DeliveryId,
                AmqpValue.Null,
                true,
                BrokerFrame.Describe(PerformativeCode.Declared, id));
        }
        else if (code == PerformativeCode.Discharge)
        {
            Settle(message.Link, message.DeliveryId, last: null, PerformativeCode.Accepted);
        }
    }

    private void OnRequest(BrokerMessage message)
    {
        var view = AmqpMessageView.Parse(message.Encoded);
        var properties = view.GetProperties()!;
        if (_broker.Answer(properties.Subject!, properties.To!, view.ValueBody) is { } response)
        {
            Respond(message.Link.Channel, properties.MessageId, response);
        }
    }
}
