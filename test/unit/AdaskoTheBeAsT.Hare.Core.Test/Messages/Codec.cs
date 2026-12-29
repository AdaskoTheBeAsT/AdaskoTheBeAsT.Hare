using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Core.Test.Messages;

/// <summary>Short forms for encoding and decoding in tests.</summary>
internal static class Codec
{
    public static byte[] Encode(AmqpValue value) => Encode(writer => AmqpWriter.WriteValue(writer, value));

    public static byte[] Encode(AmqpMessage message) => Encode(message.Write);

    public static byte[] Encode(Action<PooledBufferWriter> write)
    {
        using var writer = new PooledBufferWriter();
        write(writer);
        return writer.WrittenSpan.ToArray();
    }

    public static AmqpValue Decode(ReadOnlySpan<byte> encoded)
    {
        var reader = new AmqpReader(encoded);
        var value = reader.ReadValue();
        return reader.IsAtEnd ? value : throw new InvalidOperationException("Bytes are left over.");
    }

    /// <summary>Decodes every part of a message.</summary>
    public static void DecodeAll(byte[] encoded)
    {
        var view = AmqpMessageView.Parse(encoded);
        view.GetHeader();
        view.GetProperties();
        view.GetApplicationProperties();
        view.GetMessageAnnotations();
        view.GetDeliveryAnnotations();
        view.TryGetApplicationProperty("missing"u8, out _);
        view.TryGetMessageAnnotation("missing"u8, out _);
        view.GetSequences();
        _ = view.Body;
        _ = view.ValueBody.ToString();
    }
}
