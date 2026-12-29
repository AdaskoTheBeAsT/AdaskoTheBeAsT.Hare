using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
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
    private readonly Dictionary<string, Amqp091ChannelConsumer> _consumers = [with(StringComparer.Ordinal)];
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
            throw new ConnectionClosedException("The channel is closing.")
            {
                IsClientInitiated = true,
            };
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

    public void OnContentMethod(
        uint method,
        ref WireReader reader)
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
    public ValueTask OnContentAsync(
        byte type,
        ReceivedFrame frame)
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

    [SuppressMessage(
        "Reliability",
        "CA2000:Dispose objects before losing scope",
        Justification = "The application or the channel disposes the consumer.")]
    public void OnCanceledByBroker(
        string consumerTag,
        bool noWait)
    {
        if (_consumers.Remove(consumerTag, out var consumer))
        {
            Amqp091Log.ConsumerCanceledByBroker(Connection.Logger, consumerTag);
            consumer.OnCanceledByBroker();
        }

        if (!noWait)
        {
            Connection.Frames.TryWrite(
                new MethodFrame(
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
        if (!request.NoAck
            && !Settlements.IsRecovering)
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
