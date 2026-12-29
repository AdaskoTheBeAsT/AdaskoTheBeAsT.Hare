using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.TestKit;

/// <summary>
/// Turns written bytes into bytes to read, through an optional translation. It does not allocate per call, so it
/// can be used in allocation tests.
/// </summary>
/// <remarks>
/// Reads complete through one reused source. A pooling async method builder caches only a few state machines, so it can
/// still allocate, and those bytes would be counted as if the client had allocated them.
/// </remarks>
public sealed class LoopbackTransport
    : ITransport,
        IValueTaskSource<int>
{
    private readonly Lock _gate = new();
    private readonly PooledBufferWriter _pending = new(1024 * 1024);
    private readonly Action<ReadOnlyMemory<byte>, PooledBufferWriter> _translate;

    private ManualResetValueTaskSourceCore<int> _read = new()
    {
        RunContinuationsAsynchronously = true,
    };

    private Memory<byte> _readBuffer;
    private bool _isReading;
    private int _position;
    private bool _isAborted;

    public LoopbackTransport()
        : this(static (
            written,
            answer) => answer.WriteBytes(written.Span))
    {
    }

    /// <param name="translate">Gets the bytes of one write and appends what the broker answers.</param>
    public LoopbackTransport(Action<ReadOnlyMemory<byte>, PooledBufferWriter> translate)
    {
        _translate = translate;
    }

    public HareEndpoint RemoteEndpoint { get; } = new("loopback", 1);

    /// <summary>Appends bytes for the client to read.</summary>
    public void Inject(ReadOnlySpan<byte> data)
    {
        int count;
        lock (_gate)
        {
            _pending.WriteBytes(data);
            if (!TryCompleteRead(out count))
            {
                return;
            }
        }

        _read.SetResult(count);
    }

    public ValueTask<int> ReadAsync(Memory<byte> buffer)
    {
        lock (_gate)
        {
            if (_isAborted)
            {
                return ValueTask.FromException<int>(CreateAbortedException());
            }

            if (_pending.WrittenCount > _position)
            {
                return ValueTask.FromResult(CopyTo(buffer));
            }

            _read.Reset();
            _readBuffer = buffer;
            _isReading = true;
            return new ValueTask<int>(this, _read.Version);
        }
    }

    public ValueTask<int> WriteAsync(ReadOnlyMemory<byte> buffer)
    {
        int count;
        lock (_gate)
        {
            if (_isAborted)
            {
                return ValueTask.FromException<int>(CreateAbortedException());
            }

            _translate(buffer, _pending);
            if (!TryCompleteRead(out count))
            {
                return ValueTask.FromResult(buffer.Length);
            }
        }

        _read.SetResult(count);
        return ValueTask.FromResult(buffer.Length);
    }

    public void Abort()
    {
        lock (_gate)
        {
            _isAborted = true;
            if (!_isReading)
            {
                return;
            }

            _isReading = false;
        }

        _read.SetException(CreateAbortedException());
    }

    public ValueTask DisposeAsync()
    {
        Abort();
        return ValueTask.CompletedTask;
    }

    int IValueTaskSource<int>.GetResult(short token) => _read.GetResult(token);

    ValueTaskSourceStatus IValueTaskSource<int>.GetStatus(short token) => _read.GetStatus(token);

    void IValueTaskSource<int>.OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags) =>
        _read.OnCompleted(continuation, state, token, flags);

    private static IOException CreateAbortedException() => new("The transport was aborted.");

    /// <summary>Fills the buffer of a waiting read. The caller holds the lock and reports the result after it.</summary>
    private bool TryCompleteRead(out int count)
    {
        if (!_isReading
            || _pending.WrittenCount == _position)
        {
            count = 0;
            return false;
        }

        _isReading = false;
        count = CopyTo(_readBuffer);
        return true;
    }

    private int CopyTo(Memory<byte> buffer)
    {
        var count = Math.Min(_pending.WrittenCount - _position, buffer.Length);
        _pending.WrittenSpan.Slice(_position, count).CopyTo(buffer.Span);
        _position += count;
        if (_position == _pending.WrittenCount)
        {
            _pending.Reset();
            _position = 0;
        }

        return count;
    }
}
