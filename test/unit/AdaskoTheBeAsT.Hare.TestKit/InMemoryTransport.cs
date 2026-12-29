using System;
using System.IO;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.TestKit;

/// <summary>A transport without a network. The other end is <see cref="Broker"/>.</summary>
public sealed class InMemoryTransport : ITransport
{
    private readonly Channel<byte[]> _toClient = Channel.CreateUnbounded<byte[]>();
    private readonly Channel<byte[]> _toBroker = Channel.CreateUnbounded<byte[]>();
    private readonly TaskCompletionSource _aborted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private ReadOnlyMemory<byte> _unread;
    private Task _writeBlock = Task.CompletedTask;
    private int _disposeCount;

    public InMemoryTransport(HareEndpoint? endpoint = null)
    {
        RemoteEndpoint = endpoint ?? new HareEndpoint("memory", 1);
        Broker = new InMemoryBrokerEnd(_toBroker.Reader, _toClient.Writer);
    }

    public HareEndpoint RemoteEndpoint { get; }

    public InMemoryBrokerEnd Broker { get; }

    public bool IsAborted => _aborted.Task.IsCompleted;

    public bool IsDisposed => Volatile.Read(ref _disposeCount) > 0;

    /// <summary>Makes writes wait for the task, like a peer that stopped reading.</summary>
    public void BlockWritesUntil(Task task) => Volatile.Write(ref _writeBlock, task);

    public async ValueTask<int> ReadAsync(Memory<byte> buffer)
    {
        if (_unread.IsEmpty)
        {
            var next = _toClient.Reader.WaitToReadAsync(CancellationToken.None).AsTask();
            await Task.WhenAny(next, _aborted.Task);
            if (IsAborted)
            {
                throw new IOException("The transport was aborted.");
            }

            if (!await next
                || !_toClient.Reader.TryRead(out var data))
            {
                return 0;
            }

            _unread = data;
        }

        var count = Math.Min(buffer.Length, _unread.Length);
        _unread[..count].CopyTo(buffer);
        _unread = _unread[count..];
        return count;
    }

    public async ValueTask<int> WriteAsync(ReadOnlyMemory<byte> buffer)
    {
        await Task.WhenAny(Volatile.Read(ref _writeBlock), _aborted.Task);
        if (IsAborted || !_toBroker.Writer.TryWrite(buffer.ToArray()))
        {
            throw new IOException("The transport was aborted.");
        }

        return buffer.Length;
    }

    public void Abort()
    {
        _aborted.TrySetResult();
        _toBroker.Writer.TryComplete();
    }

    public ValueTask DisposeAsync()
    {
        Interlocked.Increment(ref _disposeCount);
        Abort();
        return ValueTask.CompletedTask;
    }
}
