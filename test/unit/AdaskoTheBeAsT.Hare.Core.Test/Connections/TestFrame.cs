using System;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Core.Test.Connections;

/// <summary>A frame with a 4-byte length in front, which counts itself.</summary>
internal readonly ref struct TestFrame : ICoalescingFrame
{
    private readonly ReadOnlySpan<byte> _payload;
    private readonly bool _throws;

    public TestFrame(
        ReadOnlySpan<byte> payload,
        object? source = null,
        bool throws = false)
    {
        _payload = payload;
        _throws = throws;
        Source = source ?? string.Empty;
    }

    public object Source { get; }

    public static byte[] Encode(ReadOnlySpan<byte> payload)
    {
        using var writer = new PooledBufferWriter();
        new TestFrame(payload).Write(writer);
        return writer.WrittenSpan.ToArray();
    }

    public void Write(PooledBufferWriter writer)
    {
        writer.WriteInt32(_payload.Length + 4);
        writer.WriteBytes(_payload);
        if (_throws)
        {
            throw new InvalidOperationException("Encoding failed.");
        }
    }

    public bool TryAppend(
        PooledBufferWriter writer,
        int frameStart)
    {
        if (writer.WrittenCount - frameStart + _payload.Length > 64)
        {
            return false;
        }

        writer.WriteBytes(_payload);
        if (_throws)
        {
            throw new InvalidOperationException("Encoding failed.");
        }

        writer.PatchUInt32(frameStart, (uint)(writer.WrittenCount - frameStart));
        return true;
    }
}
