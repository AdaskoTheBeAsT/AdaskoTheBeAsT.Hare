using System;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Rpc;

/// <summary>Link definitions and message helpers for RabbitMQ AMQP 1.0 direct reply-to RPC.</summary>
internal static class DirectReplyNode
{
    public const string VolatileQueueCapability = "rabbitmq:volatile-queue";
    public const string LinkDetachExpiryPolicy = "link-detach";

    public static LinkDefinition CreateSenderLink(AmqpAddress? address) =>
        new()
        {
            Name = $"requester-tx-{Guid.NewGuid():N}",
            IsReceiver = false,
            IsPreSettled = false,
            TargetAddress = address?.ToString(),
        };

    public static LinkDefinition CreateReceiverLink(AmqpAddress? replyToAddress)
    {
        if (replyToAddress is not null)
        {
            return new LinkDefinition
            {
                Name = $"requester-rx-{Guid.NewGuid():N}",
                IsReceiver = true,
                IsPreSettled = true,
                SourceAddress = replyToAddress.ToString(),
            };
        }

        return new LinkDefinition
        {
            Name = $"requester-rx-{Guid.NewGuid():N}",
            IsReceiver = true,
            IsPreSettled = true,
            SourceAddress = null,
            SourceDurability = 0,
            SourceExpiryPolicy = LinkDetachExpiryPolicy,
            SourceTimeout = 0,
            SourceDynamic = true,
            SourceCapabilities = [VolatileQueueCapability],
        };
    }

    public static AmqpMessage CopyMessage(in AmqpMessageView view)
    {
        var message = new AmqpMessage
        {
            Header = view.GetHeader(),
            DeliveryAnnotations = view.GetDeliveryAnnotations(),
            MessageAnnotations = view.GetMessageAnnotations(),
            Properties = view.GetProperties(),
            ApplicationProperties = view.GetApplicationProperties(),
        };

        if (view.BodyKind == AmqpBodyKind.Value)
        {
            message.ValueBody = view.ValueBody;
        }
        else if (view.BodyKind == AmqpBodyKind.Data)
        {
            message.Body = view.Body.ToArray();
        }

        return message;
    }

    public static OutboundMessage EncodeRequest(
        AmqpMessage source,
        AmqpValue correlationId,
        string replyTo)
    {
        var prepared = PrepareMessage(
            source,
            to: null,
            replyTo: replyTo,
            messageId: correlationId,
            correlationId: default);
        using var writer = new PooledBufferWriter(1024, pool: null);
        prepared.Write(writer);
        return OutboundMessage.FromEncoded(writer.WrittenSpan.ToArray());
    }

    public static AmqpMessage PrepareReply(
        AmqpMessage reply,
        string replyTo,
        AmqpValue correlationId) =>
        PrepareMessage(
            reply,
            to: replyTo,
            replyTo: null,
            messageId: default,
            correlationId: correlationId);

    public static AmqpProperties CloneProperties(AmqpProperties? source) =>
        source is null
            ? new AmqpProperties()
            : new AmqpProperties
            {
                MessageId = source.MessageId,
                UserId = source.UserId,
                To = source.To,
                Subject = source.Subject,
                ReplyTo = source.ReplyTo,
                CorrelationId = source.CorrelationId,
                ContentType = source.ContentType,
                ContentEncoding = source.ContentEncoding,
                AbsoluteExpiryTime = source.AbsoluteExpiryTime,
                CreationTime = source.CreationTime,
                GroupId = source.GroupId,
                GroupSequence = source.GroupSequence,
                ReplyToGroupId = source.ReplyToGroupId,
            };

    private static AmqpMessage PrepareMessage(
        AmqpMessage source,
        string? to,
        string? replyTo,
        AmqpValue messageId,
        AmqpValue correlationId)
    {
        var properties = CloneProperties(source.Properties);
        if (to is not null
            && string.IsNullOrEmpty(properties.To))
        {
            properties.To = to;
        }

        if (replyTo is not null)
        {
            properties.ReplyTo = replyTo;
        }

        if (!messageId.IsNull
            && properties.MessageId.IsNull)
        {
            properties.MessageId = messageId;
        }

        if (!correlationId.IsNull
            && properties.CorrelationId.IsNull)
        {
            properties.CorrelationId = correlationId;
        }

        var copy = new AmqpMessage
        {
            Header = source.Header,
            DeliveryAnnotations = source.DeliveryAnnotations,
            MessageAnnotations = source.MessageAnnotations,
            Properties = properties,
            ApplicationProperties = source.ApplicationProperties,
        };
        if (source.BodyKind == AmqpBodyKind.Value)
        {
            copy.ValueBody = source.ValueBody;
        }
        else
        {
            copy.Body = source.Body;
        }

        return copy;
    }
}
