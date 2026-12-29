using System;
using System.Globalization;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>A command that the broker answers.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct RequestFrame<TState> : IOutboundFrame
{
    private readonly ushort _key;
    private readonly uint _correlationId;
    private readonly TState _state;
    private readonly Action<PooledBufferWriter, TState> _writeContent;
    private readonly int _maxFrameSize;

    public RequestFrame(
        ushort key,
        uint correlationId,
        TState state,
        Action<PooledBufferWriter, TState> writeContent,
        int maxFrameSize)
    {
        _key = key;
        _correlationId = correlationId;
        _state = state;
        _writeContent = writeContent;
        _maxFrameSize = maxFrameSize;
    }

    public void Write(PooledBufferWriter writer)
    {
        var start = StreamFrameWriter.Begin(writer, _key);
        writer.WriteUInt32(_correlationId);
        _writeContent(writer, _state);
        var size = writer.WrittenCount - start - StreamFrameWriter.SizeFieldLength;
        if (size > _maxFrameSize)
        {
            throw new ArgumentException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"{StreamCommandKey.GetName(_key)} needs a frame of {size} bytes, but the limit is {_maxFrameSize}."));
        }

        StreamFrameWriter.End(writer, start);
    }
}
