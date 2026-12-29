using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Threading;

namespace AdaskoTheBeAsT.Hare.Core.Buffers;

/// <summary>
/// A reference-counted receive buffer. The read loop holds one reference and every delivery that points into
/// the buffer holds another, so the memory goes back to the pool when the last of them lets go.
/// </summary>
public sealed class ReceiveBlock
{
    private const int MaximumPooledBlocks = 256;
    private static readonly ConcurrentQueue<ReceiveBlock> Pool = new();
    private static int _pooledBlocks;

    private ReceiveBlockPool? _owner;
    private byte[] _array = [];
    private int _references;

    private ReceiveBlock()
    {
    }

    public int Capacity => _array.Length;

    /// <summary>
    /// Gets a value indicating whether the caller holds the only reference. Only the reader adds references,
    /// so for the reader a value of <see langword="true"/> cannot turn into <see langword="false"/> on its own.
    /// </summary>
    public bool IsExclusive => Volatile.Read(ref _references) == 1;

    /// <summary>Rents a block with one reference, owned by the caller.</summary>
    public static ReceiveBlock Rent(int minimumSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(minimumSize);
        var block = RentWrapper();
        block._owner = null;
        block._array = ArrayPool<byte>.Shared.Rent(minimumSize);
        Volatile.Write(ref block._references, 1);
        return block;
    }

    public Span<byte> GetSpan(
        int start,
        int length) =>
        _array.AsSpan(start, length);

    public Memory<byte> GetMemory(
        int start,
        int length) =>
        _array.AsMemory(start, length);

    public void Retain()
    {
        var previous = Interlocked.Increment(ref _references) - 1;
        if (previous <= 0)
        {
            Interlocked.Decrement(ref _references);
            throw new InvalidOperationException("The receive block was already released.");
        }
    }

    public void Release()
    {
        var remaining = Interlocked.Decrement(ref _references);
        if (remaining > 0)
        {
            return;
        }

        if (remaining < 0)
        {
            Interlocked.Increment(ref _references);
            throw new InvalidOperationException("The receive block was released too often.");
        }

        var array = _array;
        var owner = _owner;
        _array = [];
        _owner = null;
        if (owner is not null)
        {
            owner.Return(array);
        }
        else
        {
            ArrayPool<byte>.Shared.Return(array);
        }

        if (Interlocked.Increment(ref _pooledBlocks) <= MaximumPooledBlocks)
        {
            Pool.Enqueue(this);
        }
        else
        {
            Interlocked.Decrement(ref _pooledBlocks);
        }
    }

    internal static ReceiveBlock RentOwned(
        ReceiveBlockPool owner,
        byte[] array)
    {
        var block = RentWrapper();
        block._owner = owner;
        block._array = array;
        Volatile.Write(ref block._references, 1);
        return block;
    }

    private static ReceiveBlock RentWrapper()
    {
        if (Pool.TryDequeue(out var block))
        {
            Interlocked.Decrement(ref _pooledBlocks);
            return block;
        }

        return new ReceiveBlock();
    }
}
