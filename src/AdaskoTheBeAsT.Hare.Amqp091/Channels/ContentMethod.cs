using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>The arguments of a method that is followed by a message.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct ContentMethod
{
    public ContentMethod(ContentKind kind)
    {
        Kind = kind;
    }

    public ContentKind Kind { get; }

    public string ConsumerTag { get; init; } = string.Empty;

    public string Exchange { get; init; } = string.Empty;

    public string RoutingKey { get; init; } = string.Empty;

    public ulong DeliveryTag { get; init; }

    public bool Redelivered { get; init; }

    /// <summary>Gets the messages left in the queue, for <see cref="ContentKind.GetReply"/>.</summary>
    public uint MessageCount { get; init; }

    /// <summary>Gets the reason, for <see cref="ContentKind.Return"/>.</summary>
    public ushort ReplyCode { get; init; }

    /// <summary>Gets the reason in words, for <see cref="ContentKind.Return"/>.</summary>
    public string ReplyText { get; init; } = string.Empty;
}
