using System;
using System.Buffers.Binary;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.PerformanceTests.Stability;

/// <summary>Checks each message while the handler owns its buffer. Delivery order is irrelevant.</summary>
internal sealed class DeliveryCheck
{
    private const int BodySize = 1024;
    private readonly byte[][] _bodies;
    private readonly int[] _seen;
    private readonly TaskCompletionSource _allReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _unique;
    private int _duplicates;
    private int _invalid;

    public DeliveryCheck(
        int cycle,
        int count)
    {
        _bodies = new byte[count][];
        _seen = new int[count];
        for (var id = 0; id < count; id++)
        {
            var body = new byte[BodySize];
            BinaryPrimitives.WriteInt32LittleEndian(body, id);
            BinaryPrimitives.WriteInt32LittleEndian(body.AsSpan(sizeof(int)), cycle);
            for (var i = 2 * sizeof(int); i < body.Length; i++)
            {
                body[i] = unchecked((byte)(id + cycle + i));
            }

            _bodies[id] = body;
        }
    }

    /// <summary>Gets a task that finishes when every message arrived at least once.</summary>
    public Task AllReceived => _allReceived.Task;

    public int Expected => _bodies.Length;

    public int Missing => Expected - Volatile.Read(ref _unique);

    public int Duplicates => Volatile.Read(ref _duplicates);

    public int Invalid => Volatile.Read(ref _invalid);

    public byte[] this[int id] => _bodies[id];

    public void Inspect(ReadOnlyMemory<byte> body)
    {
        var id = body.Length == BodySize ? BinaryPrimitives.ReadInt32LittleEndian(body.Span) : -1;
        if (id < 0
            || id >= Expected
            || !body.Span.SequenceEqual(_bodies[id]))
        {
            Interlocked.Increment(ref _invalid);
        }
        else if (Interlocked.Exchange(ref _seen[id], 1) != 0)
        {
            Interlocked.Increment(ref _duplicates);
        }
        else if (Interlocked.Increment(ref _unique) == Expected)
        {
            _allReceived.TrySetResult();
        }
    }
}
