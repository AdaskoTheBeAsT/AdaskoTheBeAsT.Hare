using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Streams.Protocol;

/// <summary>The settings that the client accepted.</summary>
internal readonly struct TuneFrame : IOutboundFrame
{
    private readonly TuneSettings _settings;

    public TuneFrame(TuneSettings settings)
    {
        _settings = settings;
    }

    public void Write(PooledBufferWriter writer)
    {
        var start = StreamFrameWriter.Begin(writer, StreamCommandKey.Tune | StreamCommandKey.ResponseFlag);
        writer.WriteUInt32(_settings.MaxFrameSize);
        writer.WriteUInt32(_settings.HeartbeatSeconds);
        StreamFrameWriter.End(writer, start);
    }
}
