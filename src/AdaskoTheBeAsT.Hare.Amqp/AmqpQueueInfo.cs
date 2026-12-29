using System.Collections.Generic;
using System.Linq;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>The settings and the state of a queue.</summary>
public sealed class AmqpQueueInfo
{
    private AmqpQueueInfo(AmqpMap fields)
    {
        Name = GetText(fields, "name")
               ?? throw new HareProtocolException("The broker described a queue without a name.");
        Type = GetText(fields, "type") switch
        {
            "quorum" => AmqpQueueType.Quorum,
            "stream" => AmqpQueueType.Stream,
            _ => AmqpQueueType.Classic,
        };
        IsDurable = GetFlag(fields, "durable");
        IsExclusive = GetFlag(fields, "exclusive");
        IsAutoDelete = GetFlag(fields, "auto_delete");
        Arguments = fields.TryGetValue("arguments", out var arguments) && arguments.Kind == AmqpValueKind.Map
            ? arguments.AsMap()
            : [];
        Leader = GetText(fields, "leader");
        Replicas = GetNames(fields, "replicas");
        MessageCount = GetNumber(fields, "message_count");
        ConsumerCount = GetNumber(fields, "consumer_count");
    }

    public string Name { get; }

    public AmqpQueueType Type { get; }

    public bool IsDurable { get; }

    public bool IsExclusive { get; }

    public bool IsAutoDelete { get; }

    public AmqpMap Arguments { get; }

    /// <summary>Gets the node that leads the queue.</summary>
    public string? Leader { get; }

    /// <summary>Gets the nodes that hold a copy.</summary>
    public IReadOnlyList<string> Replicas { get; }

    /// <summary>Gets the number of messages that are ready. The broker updates it with a delay.</summary>
    public long MessageCount { get; }

    public long ConsumerCount { get; }

    internal static AmqpQueueInfo Read(AmqpMap fields) => new(fields);

    private static string? GetText(
        AmqpMap fields,
        string key) =>
        fields.TryGetValue(key, out var value) && value.TryGetString(out var text) ? text : null;

    private static bool GetFlag(
        AmqpMap fields,
        string key) =>
        fields.TryGetValue(key, out var value) && value.Kind == AmqpValueKind.Boolean && value.AsBoolean();

    private static long GetNumber(
        AmqpMap fields,
        string key) =>
        fields.TryGetValue(key, out var value) && value.TryGetInt64(out var number) ? number : 0;

    private static string[] GetNames(
        AmqpMap fields,
        string key) =>
        fields.TryGetValue(key, out var value) && value.Kind is AmqpValueKind.Array or AmqpValueKind.List
            ? value.AsList().Select(item => item.AsString()).ToArray()
            : [];
}
