using System;
using System.Collections.Generic;
using System.Linq;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Consuming;

/// <summary>Turns consumer options into the settings of a link.</summary>
internal static class ConsumerLinkFactory
{
    private const uint UnsettledStateDurability = 2;
    private const string NeverExpiryPolicy = "never";

    /// <summary>Creates the settings.</summary>
    /// <param name="options">The consumer options.</param>
    /// <param name="resumeOffset">Where a stream consumer goes on, or <see langword="null"/> for the first link.</param>
    /// <param name="linkName">The link name to use.</param>
    /// <param name="unsettled">Optional unsettled deliveries for AMQP 1.0 link recovery.</param>
    /// <param name="incompleteUnsettled">Whether <paramref name="unsettled"/> was truncated to fit a frame.</param>
    public static LinkDefinition Create(
        AmqpConsumerOptions options,
        long? resumeOffset,
        string? linkName = null,
        IReadOnlyDictionary<DeliveryTag, DeliveryState?>? unsettled = null,
        bool incompleteUnsettled = false) =>
        new()
        {
            Name = linkName ?? $"consumer-{Guid.NewGuid():N}",
            IsReceiver = true,
            IsPreSettled = options.SettleMode == AmqpSettleMode.PreSettled,
            SourceAddress = AmqpAddress.Queue(options.Queue).ToString(),
            SourceDurability = options.LinkRecovery ? UnsettledStateDurability : null,
            SourceExpiryPolicy = options.LinkRecovery ? NeverExpiryPolicy : null,
            Filter = CreateFilter(options, resumeOffset),
            Unsettled = unsettled,
            IncompleteUnsettled = incompleteUnsettled,
            Properties = CreateProperties(options),
        };

    private static AmqpMap? CreateProperties(AmqpConsumerOptions options)
    {
        var properties = new AmqpMap();
        if (options.Priority is { } priority)
        {
            properties["rabbitmq:priority"] = priority;
        }

        if (options.ConsumerTimeout is { } timeout)
        {
            properties["rabbitmq:consumer-timeout"] = (uint)timeout.TotalMilliseconds;
        }

        return properties.Count > 0 ? properties : null;
    }

    private static AmqpMap? CreateFilter(
        AmqpConsumerOptions options,
        long? resumeOffset)
    {
        var filter = new AmqpMap();
        if (resumeOffset is { } offset)
        {
            Add(filter, "rabbitmq:stream-offset-spec", offset);
        }
        else if (options.StreamOffset is not null)
        {
            Add(filter, "rabbitmq:stream-offset-spec", options.StreamOffset.Value);
        }

        if (options.StreamFilter.Count > 0)
        {
            Add(
                filter,
                "rabbitmq:stream-filter",
                AmqpValue.FromList([.. options.StreamFilter.Select(value => AmqpValue.FromString(value))]));
        }

        if (options.MatchUnfiltered)
        {
            Add(filter, "rabbitmq:stream-match-unfiltered", value: true);
        }

        if (options.PropertiesFilter is not null)
        {
            Add(filter, "amqp:properties-filter", WithSymbolKeys(options.PropertiesFilter));
        }

        if (options.ApplicationPropertiesFilter is not null)
        {
            Add(filter, "amqp:application-properties-filter", options.ApplicationPropertiesFilter);
        }

        if (options.SqlFilter is not null)
        {
            Add(filter, "amqp:sql-filter", options.SqlFilter, name: "sql-filter");
        }

        return filter.Count > 0 ? filter : null;
    }

    private static void Add(
        AmqpMap filter,
        string descriptor,
        AmqpValue value,
        string? name = null) =>
        filter[name ?? descriptor] =
            AmqpValue.FromDescribed(new AmqpDescribed(AmqpValue.FromSymbol(descriptor), value));

    private static AmqpMap WithSymbolKeys(AmqpMap map)
    {
        var result = new AmqpMap(map.Count);
        foreach (var (key, value) in map)
        {
            result.Add(AmqpValue.FromSymbol(key.AsString()), value);
        }

        return result;
    }
}
