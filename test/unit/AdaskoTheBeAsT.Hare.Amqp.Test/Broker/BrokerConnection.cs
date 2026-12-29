using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Generic;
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
        int parts = 1)
    {
        using var writer = new PooledBufferWriter();
        message.Write(writer);
        return DeliverEncoded(link, writer.WrittenSpan.ToArray(), isSettled, parts);
    }

    public uint DeliverEncoded(
        BrokerLink link,
        byte[] encoded,
        bool isSettled = false,
        int parts = 1)
    {
        lock (_gate)
        {
            var session = _sessions[link.Channel];
            var deliveryId = session.NextDeliveryId;
            session.NextDeliveryId = unchecked(deliveryId + 1);
            link.DeliveryCount = unchecked(link.DeliveryCount + 1);
            var size = (encoded.Length + parts - 1) / parts;
            for (var part = 0; part < parts; part++)
            {
                session.NextOutgoingId = unchecked(session.NextOutgoingId + 1);
                AmqpValue[] fields =
                    [link.Handle, AmqpValue.Null, AmqpValue.Null, AmqpValue.Null, isSettled, part < parts - 1];
                if (part == 0)
                {
                    byte[] tag = [1];
                    fields[1] = deliveryId;
                    fields[2] = tag;
                    fields[3] = 0u;
                }

                var payload = encoded.Skip(part * size).Take(size).ToArray();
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
                    Subject = response.Status.ToString(System.Globalization.CultureInfo.InvariantCulture),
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
                Send(frame.Channel, PerformativeCode.Detach, frame[0], true);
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
        string condition) =>
        Send(channel, PerformativeCode.Detach, handle, true, BrokerFrame.Error(condition));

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

    private static uint? ToUInt32(AmqpValue value) => value.IsNull ? null : (uint)value.AsInt64();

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

    private void OnAttach(BrokerFrame frame)
    {
        var isClientSender = !frame[2].AsBoolean();
        var source = frame[5].AsDescribed().Value.AsList();
        var target = frame[6].AsDescribed().Value.AsList();
        var address = isClientSender ? target[0] : source[0];
        var link = new BrokerLink
        {
            Channel = frame.Channel,
            Handle = (uint)frame[1].AsInt64(),
            IsClientSender = isClientSender,
            Address = address.IsNull ? null : address.AsString(),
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
                frame[5],
                frame[6],
                AmqpValue.Null,
                AmqpValue.Null,
                isClientSender ? AmqpValue.Null : link.DeliveryCount,
                _broker.MaxMessageSize);
            if (isClientSender)
            {
                SendCredit(link, _broker.LinkCredit, _broker.SessionWindow);
            }
        }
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
            session.PartialDeliveryId = ToUInt32(frame[1]) ?? session.PartialDeliveryId;
            session.PartialMessage.AddRange(frame.Payload);
            session.PartialFrames++;
            if (!frame[5].AsBoolean())
            {
                message = new BrokerMessage(
                    link,
                    session.PartialDeliveryId,
                    session.PartialFrames,
                    session.PartialMessage.ToArray());
                session.PartialMessage.Clear();
                session.PartialFrames = 0;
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
        if (string.Equals(message.Link.Address, "/management", StringComparison.Ordinal))
        {
            OnRequest(message);
        }
        else if (_broker.AcceptsMessages)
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
