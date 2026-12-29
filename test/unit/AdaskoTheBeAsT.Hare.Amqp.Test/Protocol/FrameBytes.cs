using System;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Test.Protocol;

/// <summary>Converts between frames and hexadecimal text.</summary>
internal static class FrameBytes
{
    public static string Encode<TFrame>(TFrame frame)
        where TFrame : struct, IOutboundFrame
    {
        using var writer = new PooledBufferWriter();
        frame.Write(writer);
        return Convert.ToHexStringLower(writer.WrittenSpan);
    }

    public static byte[] Parse(string hex) =>
        Convert.FromHexString(hex.Replace(" ", string.Empty, StringComparison.Ordinal));

    public static string Join(string hex) => hex.Replace(" ", string.Empty, StringComparison.Ordinal);

    /// <summary>Opens the field list of a performative that starts with its descriptor.</summary>
    public static FieldReader OpenFields(ReadOnlySpan<byte> performative)
    {
        var reader = new AmqpReader(performative);
        reader.ReadDescriptor();
        return FieldReader.Open(ref reader);
    }
}
