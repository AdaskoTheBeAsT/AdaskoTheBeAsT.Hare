using System;
using System.Runtime.InteropServices;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>Frame size and heartbeat. Zero means no limit and no heartbeat.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct TuneSettings(
    uint MaxFrameSize,
    uint HeartbeatSeconds)
{
    /// <summary>Combines the suggestion of the broker with the configuration of the client.</summary>
    public TuneSettings Negotiate(
        int maxFrameSize,
        TimeSpan heartbeat)
    {
        var frame = MaxFrameSize == 0 ? (uint)maxFrameSize : Math.Min(MaxFrameSize, (uint)maxFrameSize);
        var wanted = (uint)Math.Ceiling(heartbeat.TotalSeconds);
        var seconds = HeartbeatSeconds == 0 ? wanted : Math.Min(HeartbeatSeconds, wanted);
        return new TuneSettings(frame, seconds);
    }
}
