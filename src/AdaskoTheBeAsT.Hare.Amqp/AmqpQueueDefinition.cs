using System;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>The settings of a queue to declare. Settings that are not set keep the default of the broker.</summary>
public sealed record AmqpQueueDefinition
{
    /// <summary>Gets the name, or <see langword="null"/> to let the client choose a unique one.</summary>
    public string? Name { get; init; }

    public AmqpQueueType Type { get; init; } = AmqpQueueType.Classic;

    public bool IsDurable { get; init; } = true;

    /// <summary>Gets a value indicating whether only this connection can use the queue.</summary>
    public bool IsExclusive { get; init; }

    /// <summary>Gets a value indicating whether the queue is deleted when its last consumer leaves.</summary>
    public bool IsAutoDelete { get; init; }

    /// <summary>Gets the time after which a message expires.</summary>
    public TimeSpan? MessageTimeToLive { get; init; }

    /// <summary>Gets the time without use after which the queue is deleted.</summary>
    public TimeSpan? Expires { get; init; }

    public long? MaxLength { get; init; }

    public long? MaxLengthBytes { get; init; }

    public AmqpQueueOverflow? Overflow { get; init; }

    /// <summary>Gets the exchange that gets rejected and expired messages. An empty name is the default exchange.</summary>
    public string? DeadLetterExchange { get; init; }

    public string? DeadLetterRoutingKey { get; init; }

    /// <summary>Gets how often a quorum queue delivers a message again before it is dead-lettered.</summary>
    public long? DeliveryLimit { get; init; }

    /// <summary>Gets a value indicating whether only one consumer at a time gets messages.</summary>
    public bool IsSingleActiveConsumer { get; init; }

    /// <summary>Gets the age after which a stream drops messages.</summary>
    public TimeSpan? MaxAge { get; init; }

    /// <summary>Gets the size of the files of a stream.</summary>
    public long? MaxSegmentSizeBytes { get; init; }

    /// <summary>Gets more arguments. They win over the settings above.</summary>
    public AmqpMap? Arguments { get; init; }

    internal AmqpMap CreateArguments()
    {
        var arguments = new AmqpMap
        {
            ["x-queue-type"] = Type switch
            {
                AmqpQueueType.Classic => "classic",
                AmqpQueueType.Quorum => "quorum",
                AmqpQueueType.Stream => "stream",
                _ => throw new InvalidOperationException("The queue type is not known."),
            },
        };
        SetNumber(arguments, "x-message-ttl", (long?)MessageTimeToLive?.TotalMilliseconds);
        SetNumber(arguments, "x-expires", (long?)Expires?.TotalMilliseconds);
        SetNumber(arguments, "x-max-length", MaxLength);
        SetNumber(arguments, "x-max-length-bytes", MaxLengthBytes);
        SetText(arguments, "x-overflow", GetOverflow());
        SetText(arguments, "x-dead-letter-exchange", DeadLetterExchange);
        SetText(arguments, "x-dead-letter-routing-key", DeadLetterRoutingKey);
        SetNumber(arguments, "x-delivery-limit", DeliveryLimit);
        SetText(arguments, "x-max-age", GetMaxAge());
        SetNumber(arguments, "x-stream-max-segment-size-bytes", MaxSegmentSizeBytes);
        if (IsSingleActiveConsumer)
        {
            arguments["x-single-active-consumer"] = true;
        }

        foreach (var (key, value) in Arguments ?? [])
        {
            arguments[key.AsString()] = value;
        }

        return arguments;
    }

    private static void SetNumber(
        AmqpMap arguments,
        string key,
        long? value)
    {
        if (value is { } number)
        {
            arguments[key] = number;
        }
    }

    private static void SetText(
        AmqpMap arguments,
        string key,
        string? value)
    {
        if (value is not null)
        {
            arguments[key] = value;
        }
    }

    private string? GetMaxAge() =>
        MaxAge is { } age ? string.Create(CultureInfo.InvariantCulture, $"{(long)age.TotalSeconds}s") : null;

    private string? GetOverflow() =>
        Overflow switch
        {
            null => null,
            AmqpQueueOverflow.DropHead => "drop-head",
            AmqpQueueOverflow.RejectPublish => "reject-publish",
            AmqpQueueOverflow.RejectPublishAndDeadLetter => "reject-publish-dlx",
            _ => throw new InvalidOperationException("The overflow behavior is not known."),
        };
}
