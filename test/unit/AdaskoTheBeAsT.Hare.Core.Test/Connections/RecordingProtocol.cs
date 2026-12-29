using System;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Core.Test.Connections;

/// <summary>Records the payload of every frame.</summary>
internal sealed class RecordingProtocol : IFrameProtocol
{
    private readonly FrameConnection _connection;
    private int _terminations;
    private int _heartbeats;

    public RecordingProtocol(FrameConnection connection)
    {
        _connection = connection;
    }

    public ConcurrentQueue<byte[]> Payloads { get; } = new();

    public int Terminations => Volatile.Read(ref _terminations);

    public int Heartbeats => Volatile.Read(ref _heartbeats);

    public HareException? TerminationReason { get; private set; }

    public Func<ReceivedFrame, ValueTask>? OnFrame { get; set; }

    public int HeaderSize => 4;

    public long GetFrameLength(ReadOnlySpan<byte> header) => BinaryPrimitives.ReadUInt32BigEndian(header);

    public ValueTask OnFrameAsync(ReceivedFrame frame)
    {
        Payloads.Enqueue(frame.Span[4..].ToArray());
        return OnFrame?.Invoke(frame) ?? ValueTask.CompletedTask;
    }

    public void WriteHeartbeat()
    {
        Interlocked.Increment(ref _heartbeats);
        _connection.TryWrite(new TestFrame([]));
    }

    public void OnTerminated(HareException reason)
    {
        TerminationReason = reason;
        Interlocked.Increment(ref _terminations);
    }
}
