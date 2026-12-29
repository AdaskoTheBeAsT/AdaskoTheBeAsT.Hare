using System;
using System.Globalization;
using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091.Protocol;

/// <summary>The limits of a connection. A received value of zero means that the broker sets no limit.</summary>
/// <param name="MaxChannels">The highest channel number.</param>
/// <param name="MaxFrameSize">The largest frame, with its envelope.</param>
/// <param name="HeartbeatSeconds">The heartbeat timeout, or zero for no heartbeats.</param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct TuneSettings(
    ushort MaxChannels,
    int MaxFrameSize,
    ushort HeartbeatSeconds)
{
    public static TuneSettings Read(ref WireReader reader)
    {
        var maxChannels = reader.ReadUInt16();
        var maxFrameSize = reader.ReadUInt32();
        if (maxFrameSize is > 0 and < FrameTypes.MinimumMaxSize)
        {
            throw new HareProtocolException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The broker wants frames of at most {maxFrameSize} bytes, which the protocol does not allow."));
        }

        return new TuneSettings(maxChannels, (int)Math.Min(maxFrameSize, int.MaxValue), reader.ReadUInt16());
    }

    /// <summary>Combines the values of the broker with those of the client.</summary>
    public TuneSettings Negotiate(TuneSettings own) =>
        new(
            (ushort)Smaller(MaxChannels, own.MaxChannels),
            Smaller(MaxFrameSize, own.MaxFrameSize),
            own.HeartbeatSeconds == 0 ? (ushort)0 : (ushort)Smaller(HeartbeatSeconds, own.HeartbeatSeconds));

    private static int Smaller(
        int broker,
        int own) =>
        broker == 0 ? own : Math.Min(broker, own);
}
