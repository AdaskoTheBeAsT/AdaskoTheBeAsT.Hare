using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Protocol;

/// <summary>The connection settings of the broker.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct OpenPerformative(
    uint MaxFrameSize,
    ushort ChannelMax,
    uint? IdleTimeoutMilliseconds,
    AmqpMap? Properties)
{
    private const uint SmallestMaxFrameSize = 512;

    public static OpenPerformative Read(ref FieldReader fields)
    {
        _ = fields.RequireText("container-id");
        fields.Skip();
        var maxFrameSize = fields.ReadUInt32() ?? uint.MaxValue;
        if (maxFrameSize < SmallestMaxFrameSize)
        {
            throw new HareProtocolException("The broker announced a frame size below the minimum of 512 bytes.");
        }

        var channelMax = fields.ReadUInt16() ?? ushort.MaxValue;
        var idleTimeout = fields.ReadUInt32();
        fields.Skip(4);
        return new OpenPerformative(maxFrameSize, channelMax, idleTimeout, fields.ReadMap());
    }
}
