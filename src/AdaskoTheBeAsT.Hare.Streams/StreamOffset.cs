using System;
using System.Globalization;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>A place in a stream.</summary>
[StructLayout(LayoutKind.Auto)]
public readonly record struct StreamOffset
{
    private readonly ulong _value;

    private StreamOffset(
        StreamOffsetKind kind,
        ulong value)
    {
        Kind = kind;
        _value = value;
    }

    /// <summary>Gets the oldest message that the stream still has.</summary>
    public static StreamOffset First => new(StreamOffsetKind.First, 0);

    /// <summary>Gets the start of the newest chunk, which can hold several messages.</summary>
    public static StreamOffset Last => new(StreamOffsetKind.Last, 0);

    /// <summary>Gets the place after the newest message.</summary>
    public static StreamOffset Next => new(StreamOffsetKind.Next, 0);

    public StreamOffsetKind Kind { get; }

    /// <summary>Gets the offset. It is zero unless <see cref="Kind"/> is <see cref="StreamOffsetKind.Offset"/>.</summary>
    public ulong Value => Kind == StreamOffsetKind.Offset ? _value : 0;

    /// <summary>Starts at one message.</summary>
    public static StreamOffset At(ulong offset) => new(StreamOffsetKind.Offset, offset);

    /// <summary>
    /// Starts at the chunk that was stored at this time. A chunk has one timestamp, so somewhat older messages can be
    /// delivered too.
    /// </summary>
    public static StreamOffset At(DateTimeOffset timestamp) =>
        new(StreamOffsetKind.Timestamp, unchecked((ulong)timestamp.ToUnixTimeMilliseconds()));

    public override string ToString() =>
        Kind switch
        {
            StreamOffsetKind.Offset => _value.ToString(CultureInfo.InvariantCulture),
            StreamOffsetKind.Timestamp => DateTimeOffset.FromUnixTimeMilliseconds(unchecked((long)_value))
                .ToString("O", CultureInfo.InvariantCulture),
            _ => Kind.ToString(),
        };

    internal void Write(PooledBufferWriter writer)
    {
        writer.WriteUInt16((ushort)Kind);
        if (Kind is StreamOffsetKind.Offset or StreamOffsetKind.Timestamp)
        {
            writer.WriteUInt64(_value);
        }
    }
}
