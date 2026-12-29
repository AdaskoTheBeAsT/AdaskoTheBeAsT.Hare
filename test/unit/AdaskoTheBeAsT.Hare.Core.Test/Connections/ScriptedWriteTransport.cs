using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Core.Test.Connections;

/// <summary>
/// A transport whose writes are driven by a test delegate while enforcing single-writer exclusion and disposal safety.
/// </summary>
internal sealed class ScriptedWriteTransport : ITransport
{
    private readonly Func<ReadOnlyMemory<byte>, int, ValueTask<int>> _onWrite;
    private readonly TaskCompletionSource _aborted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Lock _dataGate = new();
    private readonly List<byte> _written = [];
    private int _writeCalls;
    private int _activeWrites;
    private int _disposeCount;

    public ScriptedWriteTransport(Func<ReadOnlyMemory<byte>, int, ValueTask<int>> onWrite)
    {
        _onWrite = onWrite;
    }

    public HareEndpoint RemoteEndpoint { get; } = new("scripted", 1);

    public ConcurrentQueue<int> WriteThreadIds { get; } = new();

    public bool IsDisposed => Volatile.Read(ref _disposeCount) > 0;

    public bool DisposedDuringActiveWrite { get; private set; }

    public int WriteCallCount => Volatile.Read(ref _writeCalls);

    public byte[] GetWrittenBytes()
    {
        lock (_dataGate)
        {
            return [.. _written];
        }
    }

    public void RecordWritten(ReadOnlySpan<byte> bytes)
    {
        lock (_dataGate)
        {
            _written.AddRange(bytes);
        }
    }

    public async ValueTask<int> ReadAsync(Memory<byte> buffer)
    {
        await _aborted.Task.ConfigureAwait(false);
        throw new IOException("The transport was aborted.");
    }

#pragma warning disable RCS1229 // Intentional synchronous fast path without async state-machine overhead.
    public ValueTask<int> WriteAsync(ReadOnlyMemory<byte> buffer)
#pragma warning restore RCS1229
    {
        if (Interlocked.Exchange(ref _activeWrites, 1) != 0)
        {
            throw new InvalidOperationException("Concurrent writes are not allowed on ITransport.");
        }

        var call = Interlocked.Increment(ref _writeCalls);
        WriteThreadIds.Enqueue(Environment.CurrentManagedThreadId);
        try
        {
            var task = _onWrite(buffer, call);
            if (!task.IsCompleted)
            {
                return AwaitAndReleaseAsync(task);
            }

            Interlocked.Exchange(ref _activeWrites, 0);
            return task;
        }
        catch
        {
            Interlocked.Exchange(ref _activeWrites, 0);
            throw;
        }
    }

    public void Abort() => _aborted.TrySetResult();

    public ValueTask DisposeAsync()
    {
        if (Volatile.Read(ref _activeWrites) != 0)
        {
            DisposedDuringActiveWrite = true;
        }

        Interlocked.Increment(ref _disposeCount);
        Abort();
        return ValueTask.CompletedTask;
    }

    private async ValueTask<int> AwaitAndReleaseAsync(ValueTask<int> task)
    {
        try
        {
            return await task.ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Exchange(ref _activeWrites, 0);
        }
    }
}
