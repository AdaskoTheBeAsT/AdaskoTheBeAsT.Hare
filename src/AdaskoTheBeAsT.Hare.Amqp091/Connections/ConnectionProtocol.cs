using System;
using System.Buffers.Binary;
using System.Globalization;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp091.Connections;

/// <summary>Checks the envelope of every frame and hands the frame to its channel.</summary>
internal sealed class ConnectionProtocol : IFrameProtocol
{
    private const int ChannelPosition = 1;
    private const int SizePosition = 3;

    private readonly ConnectionContext _context;

    public ConnectionProtocol(ConnectionContext context)
    {
        _context = context;
    }

    public int HeaderSize => FrameTypes.HeaderSize;

    public long GetFrameLength(ReadOnlySpan<byte> header) =>
        header.StartsWith("AMQP"u8)
            ? throw new HareProtocolException(
                "The broker refused the protocol version. AMQP 0-9-1 may be disabled, or the port belongs to another protocol.")
            : FrameTypes.Overhead + (long)BinaryPrimitives.ReadUInt32BigEndian(header[SizePosition..]);

    public ValueTask OnFrameAsync(ReceivedFrame frame)
    {
        var span = frame.Span;
        if (span[^1] != FrameTypes.End)
        {
            throw new HareProtocolException("The broker sent a frame without the end mark.");
        }

        var type = span[0];
        var number = BinaryPrimitives.ReadUInt16BigEndian(span[ChannelPosition..]);
        if (type == FrameTypes.Heartbeat)
        {
            return number == 0
                ? ValueTask.CompletedTask
                : throw new HareProtocolException("The broker sent a heartbeat that belongs to a channel.");
        }

        if (number != 0)
        {
            var channel = _context.Channels.Find(number)
                          ?? throw new HareProtocolException(
                              string.Create(
                                  CultureInfo.InvariantCulture,
                                  $"The broker sent a frame for channel {number}, which is not open."));
            return channel.OnFrameAsync(type, frame);
        }

        if (type != FrameTypes.Method)
        {
            throw new HareProtocolException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The broker sent a frame of type {type} on channel 0."));
        }

        _context.Control.OnMethod(span[FrameTypes.HeaderSize..^1]);
        return ValueTask.CompletedTask;
    }

    public void WriteHeartbeat() => _context.Frames.TryWrite(default(HeartbeatFrame));

    public void OnTerminated(HareException reason)
    {
        _context.Blocked.Release();
        _context.Control.OnTerminated(reason);
        _context.Channels.Terminate(reason);
    }
}
