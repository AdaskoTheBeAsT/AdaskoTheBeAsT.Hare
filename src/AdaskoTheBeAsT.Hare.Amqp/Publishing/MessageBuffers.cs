using System;
using System.Collections.Concurrent;
using System.Threading;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Amqp.Publishing;

/// <summary>A bounded, publisher-scoped pool of buffers in which messages are encoded.</summary>
internal sealed class MessageBuffers : IDisposable
{
    private const int InitialCapacity = 4096;
    private const int MaximumPooled = 64;
    private const int RetainLimit = 256 * 1024;

    private readonly ConcurrentQueue<PooledBufferWriter> _pool = new();
    private int _pooled;
    private int _disposed;

    public PooledBufferWriter Rent()
    {
        if (Volatile.Read(ref _disposed) == 0
            && _pool.TryDequeue(out var buffer))
        {
            Interlocked.Decrement(ref _pooled);
            return buffer;
        }

        return new PooledBufferWriter(InitialCapacity, pool: null);
    }

    public void Return(PooledBufferWriter buffer)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            buffer.Dispose();
            return;
        }

        if (Interlocked.Increment(ref _pooled) > MaximumPooled)
        {
            Interlocked.Decrement(ref _pooled);
            buffer.Dispose();
            return;
        }

        buffer.Reset(RetainLimit);
        _pool.Enqueue(buffer);
        if (Volatile.Read(ref _disposed) != 0)
        {
            Drain();
        }
    }

    public void Dispose()
    {
        Volatile.Write(ref _disposed, 1);
        Drain();
    }

    private void Drain()
    {
        while (_pool.TryDequeue(out var buffer))
        {
            Interlocked.Decrement(ref _pooled);
            buffer.Dispose();
        }
    }
}
