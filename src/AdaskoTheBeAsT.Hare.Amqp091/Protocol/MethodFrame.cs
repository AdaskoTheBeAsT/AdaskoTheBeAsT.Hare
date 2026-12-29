using System;
using System.Globalization;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>A frame with one method that is not sent per message.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly struct MethodFrame : IOutboundFrame
{
    private readonly ushort _channel;
    private readonly MethodCall _call;
    private readonly int _maxFrameSize;

    public MethodFrame(
        ushort channel,
        MethodCall call,
        int maxFrameSize)
    {
        _channel = channel;
        _call = call;
        _maxFrameSize = maxFrameSize;
    }

    public void Write(PooledBufferWriter writer)
    {
        var start = writer.BeginMethod(_channel, _call.Method);
        _call.WriteArguments?.Invoke(writer);
        writer.EndFrame(start);
        if (writer.WrittenCount - start > _maxFrameSize)
        {
            throw new ArgumentException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The arguments of {_call.Name} do not fit into one frame of {_maxFrameSize} bytes."));
        }
    }
}
