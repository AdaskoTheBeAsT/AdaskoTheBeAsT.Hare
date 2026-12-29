using System;
using System.Buffers.Binary;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Core.Test.Connections;

/// <summary>Counts frames without allocating.</summary>
internal sealed class CountingProtocol : IFrameProtocol
{
    private int _count;

    public int Count => Volatile.Read(ref _count);

    public int HeaderSize => 4;

    public long GetFrameLength(ReadOnlySpan<byte> header) => BinaryPrimitives.ReadUInt32BigEndian(header);

    public ValueTask OnFrameAsync(ReceivedFrame frame)
    {
        Volatile.Write(ref _count, _count + 1);
        return ValueTask.CompletedTask;
    }

    public void WriteHeartbeat()
    {
    }

    public void OnTerminated(HareException reason)
    {
    }
}
