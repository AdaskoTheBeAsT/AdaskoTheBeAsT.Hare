using System;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.IO;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Core.Connections;

/// <summary>
/// Moves frames between a transport and a protocol. It owns the transport, the read loop, the write loop and the
/// heartbeat loop. When one of them ends, all of them end, and <see cref="Completion"/> finishes after the last one.
/// </summary>
public sealed class FrameConnection : IAsyncDisposable
{
    internal const int DefaultDirectWriteThreshold = 4 * 1024;
    internal const int DefaultMaxDirectWritePasses = 1;

    private readonly ITransport _transport;
    private readonly FrameConnectionOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly OutboundQueue _outbound;
    private readonly int _directWriteThreshold;
    private readonly int _maxDirectWritePasses;
    private readonly Lock _lifecycleGate = new();
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private IFrameProtocol? _protocol;
    private HareException? _closeReason;
    private PeriodicTimer? _heartbeatTimer;
    private Task _heartbeatLoop = Task.CompletedTask;
    private ITimer? _drainTimer;
    private long _lastReadTimestamp;
    private long _lastWriteTimestamp;
    private int _maxFrameLength;
    private volatile bool _readerPaused;
    private bool _isDrained;

    public FrameConnection(
        ITransport transport,
        FrameConnectionOptions options,
        TimeProvider timeProvider)
        : this(transport, options, timeProvider, DefaultDirectWriteThreshold, DefaultMaxDirectWritePasses)
    {
    }

    internal FrameConnection(
        ITransport transport,
        FrameConnectionOptions options,
        TimeProvider timeProvider,
        int directWriteThreshold,
        int maxDirectWritePasses = DefaultMaxDirectWritePasses)
    {
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(directWriteThreshold);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxDirectWritePasses);
        options.Validate();
        _transport = transport;
        _options = options;
        _timeProvider = timeProvider;
        _outbound = new OutboundQueue(options.OutputHighWaterMark);
        _directWriteThreshold = directWriteThreshold;
        _maxDirectWritePasses = maxDirectWritePasses;
        _maxFrameLength = options.MaxFrameLength;
        _lastReadTimestamp = timeProvider.GetTimestamp();
        _lastWriteTimestamp = _lastReadTimestamp;
    }

    public HareEndpoint RemoteEndpoint => _transport.RemoteEndpoint;

    /// <summary>Gets a task that finishes, without an error, when no loop, timer or socket is left.</summary>
    public Task Completion => _completion.Task;

    /// <summary>Gets why the connection is closed, or <see langword="null"/> while it is open.</summary>
    public HareException? CloseReason => Volatile.Read(ref _closeReason);

    public bool IsOpen => CloseReason is null;

    /// <summary>Gets a value indicating whether <see cref="WaitForCapacityAsync"/> would not wait now.</summary>
    public bool HasCapacity => _outbound.HasCapacity;

    /// <summary>Gets or sets the largest accepted frame, header included.</summary>
    public int MaxFrameLength
    {
        get
        {
            return Volatile.Read(ref _maxFrameLength);
        }

        set
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value);
            Volatile.Write(ref _maxFrameLength, value);
        }
    }

    /// <summary>Starts the loops. Call it once.</summary>
    public void Start(IFrameProtocol protocol)
    {
        ArgumentNullException.ThrowIfNull(protocol);
        lock (_lifecycleGate)
        {
            if (_protocol is not null)
            {
                throw new InvalidOperationException("The connection was already started.");
            }

            ObjectDisposedException.ThrowIf(_closeReason is not null, this);
            _protocol = protocol;
        }

        _ = Task.Run(() => RunAsync(protocol));
    }

    /// <summary>
    /// Starts sending heartbeats and watching for a silent peer. <see cref="TimeSpan.Zero"/> switches a direction off.
    /// </summary>
    /// <param name="sendInterval">The longest time in which nothing is sent.</param>
    /// <param name="receiveTimeout">The time without any data after which the peer counts as dead.</param>
    public void StartHeartbeat(
        TimeSpan sendInterval,
        TimeSpan receiveTimeout)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(sendInterval, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(receiveTimeout, TimeSpan.Zero);
        if (sendInterval == TimeSpan.Zero
            && receiveTimeout == TimeSpan.Zero)
        {
            return;
        }

        var period = sendInterval == TimeSpan.Zero ? receiveTimeout / 4 : sendInterval;
        if (receiveTimeout > TimeSpan.Zero
            && receiveTimeout / 4 < period)
        {
            period = receiveTimeout / 4;
        }

        lock (_lifecycleGate)
        {
            if (_closeReason is not null
                || _protocol is not { } protocol)
            {
                return;
            }

            if (_heartbeatTimer is not null)
            {
                throw new InvalidOperationException("Heartbeats were already started.");
            }

            var timer = new PeriodicTimer(period, _timeProvider);
            _heartbeatTimer = timer;
            _heartbeatLoop = Task.Run(() => HeartbeatLoopAsync(protocol, timer, sendInterval, receiveTimeout, period));
        }
    }

    /// <summary>Queues a frame. Returns <see langword="false"/> when the connection is closed.</summary>
    public bool TryWrite<TFrame>(scoped TFrame frame)
        where TFrame : IOutboundFrame, allows ref struct =>
        _outbound.TryWrite(frame);

    /// <summary>Queues a frame or fails with the reason why the connection is closed.</summary>
    public void Write<TFrame>(scoped TFrame frame)
        where TFrame : IOutboundFrame, allows ref struct
    {
        if (!_outbound.TryWrite(frame))
        {
            throw CreateClosedException();
        }
    }

    /// <summary>Queues a frame, merged into the last unsent one when both have the same source.</summary>
    public void WriteCoalesced<TFrame>(scoped TFrame frame)
        where TFrame : ICoalescingFrame, allows ref struct
    {
        if (!_outbound.TryWriteCoalesced(frame))
        {
            throw CreateClosedException();
        }
    }

    /// <summary>
    /// Queues a frame without waking or sending yet, for callers that hold another lock. Pass the returned value to
    /// <see cref="FlushOutput"/> once that lock is released.
    /// </summary>
    public bool TryEnqueue<TFrame>(
        scoped TFrame frame,
        out OutboundFlush flush)
        where TFrame : IOutboundFrame, allows ref struct =>
        _outbound.TryEnqueue(frame, out flush);

    /// <summary>
    /// Queues a frame without waking or sending yet, for callers that hold another lock. Pass the returned value to
    /// <see cref="FlushOutput"/> once that lock is released.
    /// </summary>
    public OutboundFlush Enqueue<TFrame>(scoped TFrame frame)
        where TFrame : IOutboundFrame, allows ref struct =>
        _outbound.TryEnqueue(frame, out var flush) ? flush : throw CreateClosedException();

    /// <summary>
    /// Queues a frame merged into the last unsent one without waking or sending yet, for callers that hold another
    /// lock. Pass the returned value to <see cref="FlushOutput"/> once that lock is released.
    /// </summary>
    public OutboundFlush EnqueueCoalesced<TFrame>(scoped TFrame frame)
        where TFrame : ICoalescingFrame, allows ref struct =>
        _outbound.TryEnqueueCoalesced(frame, out var flush) ? flush : throw CreateClosedException();

    /// <summary>
    /// Sends queued output directly when the write loop is idle and enough bytes are queued, or wakes the write loop.
    /// Do not call while holding a lock that guards publishing or session state.
    /// </summary>
    public void FlushOutput(OutboundFlush flush)
    {
        if (flush.ShouldSignal
            && flush.QueuedBytes >= _directWriteThreshold
            && _outbound.IsWriterIdle
            && _outbound.TryStartDirectWrite(_directWriteThreshold, out var pending))
        {
            FlushDirect(pending);
            return;
        }

        if (flush.ShouldSignal)
        {
            _outbound.Signal();
        }
    }

    /// <summary>Queues a frame and accepts nothing after it. Reading goes on, so the answer can still arrive.</summary>
    public bool TryWriteLast<TFrame>(scoped TFrame frame)
        where TFrame : IOutboundFrame, allows ref struct =>
        _outbound.TryWriteLast(frame);

    /// <summary>Waits while too much output is queued. Publishers call it before they write.</summary>
    public ValueTask WaitForCapacityAsync(CancellationToken cancellationToken) =>
        _outbound.WaitForCapacityAsync(cancellationToken);

    /// <summary>Closes the connection at once. The first reason wins. Do not call it while holding a lock.</summary>
    public void Abort(HareException reason)
    {
        ArgumentNullException.ThrowIfNull(reason);
        var isFirst = TrySetCloseReason(reason);
        _outbound.Fail();
        _transport.Abort();
        if (isFirst)
        {
            NotifyTerminated(reason);
        }
    }

    /// <summary>
    /// Ends the connection for its users now, and closes the socket when the queued output was sent or
    /// <paramref name="drainTimeout"/> is over.
    /// </summary>
    public void CloseAfterFlush(
        HareException reason,
        TimeSpan drainTimeout)
    {
        ArgumentNullException.ThrowIfNull(reason);
        if (!TrySetCloseReason(reason))
        {
            return;
        }

        _outbound.Complete();
        bool isDrained;
        lock (_lifecycleGate)
        {
            isDrained = _isDrained || _protocol is null;
            if (!isDrained
                && !_completion.Task.IsCompleted)
            {
                _drainTimer = _timeProvider.CreateTimer(
                    static state => ((ITransport)state!).Abort(),
                    _transport,
                    drainTimeout,
                    Timeout.InfiniteTimeSpan);
            }
        }

        if (isDrained)
        {
            _transport.Abort();
        }

        NotifyTerminated(reason);
    }

    /// <summary>Creates the exception for a call that is made after the connection was closed.</summary>
    public ConnectionClosedException CreateClosedException()
    {
        var reason = CloseReason;
        return reason is null
            ? new ConnectionClosedException("The connection is closing.")
            : new ConnectionClosedException($"The connection to {RemoteEndpoint} is closed: {reason.Message}", reason)
            {
                IsClientInitiated = reason is ConnectionClosedException { IsClientInitiated: true },
            };
    }

    /// <summary>Closes the connection at once and waits until everything is released.</summary>
    public async ValueTask DisposeAsync()
    {
        Abort(
            new ConnectionClosedException("The connection was closed by this client.")
            {
                IsClientInitiated = true,
            });
        bool started;
        lock (_lifecycleGate)
        {
            started = _protocol is not null;
        }

        if (!started)
        {
            await ReleaseAsync().ConfigureAwait(false);
        }

        await _completion.Task.ConfigureAwait(false);
    }

    private static HareException ToCloseReason(
        Exception exception,
        HareEndpoint endpoint) =>
        exception switch
        {
            HareException known => known,
            IOException or SocketException or ObjectDisposedException or OperationCanceledException =>
                new ConnectionClosedException($"The connection to {endpoint} was lost.", exception),
            _ => new HareException("The protocol handler failed.", exception),
        };

    private bool TrySetCloseReason(HareException reason)
    {
        lock (_lifecycleGate)
        {
            if (_closeReason is not null)
            {
                return false;
            }

            Volatile.Write(ref _closeReason, reason);
            _heartbeatTimer?.Dispose();
            return true;
        }
    }

    private void NotifyTerminated(HareException reason)
    {
        IFrameProtocol? protocol;
        lock (_lifecycleGate)
        {
            protocol = _protocol;
        }

        protocol?.OnTerminated(reason);
    }

    private async Task RunAsync(IFrameProtocol protocol)
    {
        var readLoop = Task.Run(() => ReadLoopAsync(protocol));
        var writeLoop = Task.Run(WriteLoopAsync);
        await Task.WhenAll(readLoop, writeLoop).ConfigureAwait(false);
        Task heartbeatLoop;
        lock (_lifecycleGate)
        {
            heartbeatLoop = _heartbeatLoop;
        }

        await heartbeatLoop.ConfigureAwait(false);
        await ReleaseAsync().ConfigureAwait(false);
    }

    private async Task DisposeTransportAsync() => await _transport.DisposeAsync().ConfigureAwait(false);

    private async Task ReleaseAsync()
    {
        // An error while closing the socket must not keep Completion from finishing. The socket is gone either way.
        await DisposeTransportAsync().ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        _outbound.Dispose();
        ITimer? drainTimer;
        lock (_lifecycleGate)
        {
            _completion.TrySetResult();
            drainTimer = _drainTimer;
            _drainTimer = null;
        }

        if (drainTimer is not null)
        {
            await drainTimer.DisposeAsync().ConfigureAwait(false);
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "Every failure becomes the close reason of the connection.")]
    private void FlushDirect(ReadOnlyMemory<byte> pending)
    {
        var passes = 1;
        try
        {
            while (true)
            {
                while (!pending.IsEmpty)
                {
                    var write = _transport.WriteAsync(pending);
                    if (write is not { IsCompletedSuccessfully: true, Result: var written })
                    {
                        _outbound.HandoffDirectWrite(write, pending);
                        return;
                    }

                    pending = pending[written..];
                }

                Volatile.Write(ref _lastWriteTimestamp, _timeProvider.GetTimestamp());
                if (!_outbound.TryContinueOrCompleteDirectWrite(passes < _maxDirectWritePasses, out pending))
                {
                    return;
                }

                passes++;
            }
        }
        catch (Exception exception)
        {
            _outbound.FailDirectWrite();
            Abort(ToCloseReason(exception, RemoteEndpoint));
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "Every failure becomes the close reason of the connection.")]
    private async Task WriteLoopAsync()
    {
        try
        {
            while (_outbound.TryTakeForLoop(out var pending, out var handoffWrite, out var hasHandoff))
            {
                if (hasHandoff)
                {
                    var written = await handoffWrite.ConfigureAwait(false);
                    pending = pending[written..];
                }
                else if (pending.IsEmpty)
                {
                    await _outbound.WaitForDataAsync().ConfigureAwait(false);
                    continue;
                }

                while (!pending.IsEmpty)
                {
                    var written = await _transport.WriteAsync(pending).ConfigureAwait(false);
                    pending = pending[written..];
                }

                Volatile.Write(ref _lastWriteTimestamp, _timeProvider.GetTimestamp());
            }

            bool isClosing;
            lock (_lifecycleGate)
            {
                _isDrained = true;
                isClosing = _closeReason is not null;
            }

            if (isClosing)
            {
                _transport.Abort();
            }
        }
        catch (Exception exception)
        {
            Abort(ToCloseReason(exception, RemoteEndpoint));
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "Every failure becomes the close reason of the connection.")]
    private async Task ReadLoopAsync(IFrameProtocol protocol)
    {
        using var window = new ReceiveWindow(_options.ReceiveBufferSize);
        try
        {
            while (true)
            {
                var length = protocol.HeaderSize;
                while (IsOpen && TryGetFrameLength(protocol, window, out length))
                {
                    // Not in a helper method: a nested async call per frame would allocate.
                    var handling = protocol.OnFrameAsync(window.GetFrame(length));
                    if (handling.IsCompletedSuccessfully)
                    {
                        await handling.ConfigureAwait(false);
                    }
                    else
                    {
                        _readerPaused = true;
                        await handling.ConfigureAwait(false);
                        ResumeReader();
                    }

                    window.Consume(length);
                }

                if (!IsOpen)
                {
                    return;
                }

                var read = await _transport.ReadAsync(window.GetFreeMemory(length)).ConfigureAwait(false);
                if (read == 0)
                {
                    throw CreatePeerClosedException(window.Length);
                }

                window.Commit(read);
                Volatile.Write(ref _lastReadTimestamp, _timeProvider.GetTimestamp());
            }
        }
        catch (Exception exception)
        {
            Abort(ToCloseReason(exception, RemoteEndpoint));
        }
    }

    /// <summary>Checks the header of the next frame.</summary>
    /// <param name="protocol">The protocol that knows the header.</param>
    /// <param name="window">The unread bytes.</param>
    /// <param name="length">The length of the next frame, or how many bytes are needed to go on.</param>
    /// <returns>Whether the whole frame was received.</returns>
    private bool TryGetFrameLength(
        IFrameProtocol protocol,
        ReceiveWindow window,
        out int length)
    {
        var headerSize = protocol.HeaderSize;
        if (window.Length < headerSize)
        {
            length = headerSize;
            return false;
        }

        var declared = protocol.GetFrameLength(window.Peek(headerSize));
        var maximum = MaxFrameLength;
        if (declared < headerSize
            || declared > maximum)
        {
            throw new HareProtocolException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The broker sent a frame of {declared} bytes. The allowed range is {headerSize} to {maximum}."));
        }

        length = (int)declared;
        return window.Length >= length;
    }

    private ConnectionClosedException CreatePeerClosedException(int bufferedBytes) =>
        new(
            bufferedBytes == 0
                ? $"The broker at {RemoteEndpoint} closed the connection."
                : $"The broker at {RemoteEndpoint} closed the connection in the middle of a frame.");

    private void ResumeReader()
    {
        // The peer could not reach us while the reader was paused, so its silence starts now.
        Volatile.Write(ref _lastReadTimestamp, _timeProvider.GetTimestamp());
        _readerPaused = false;
    }

    private async Task HeartbeatLoopAsync(
        IFrameProtocol protocol,
        PeriodicTimer timer,
        TimeSpan sendInterval,
        TimeSpan receiveTimeout,
        TimeSpan period)
    {
        while (await timer.WaitForNextTickAsync(CancellationToken.None).ConfigureAwait(false))
        {
            if (receiveTimeout > TimeSpan.Zero
                && !_readerPaused)
            {
                var silence = _timeProvider.GetElapsedTime(Volatile.Read(ref _lastReadTimestamp));
                if (silence > receiveTimeout)
                {
                    Abort(
                        new HeartbeatTimeoutException(
                            string.Create(
                                CultureInfo.InvariantCulture,
                                $"The broker at {RemoteEndpoint} sent nothing for {silence.TotalSeconds:F1} seconds.")));
                    return;
                }
            }

            if (sendInterval > TimeSpan.Zero
                && _outbound.IsEmpty)
            {
                var idle = _timeProvider.GetElapsedTime(Volatile.Read(ref _lastWriteTimestamp));
                if (idle + period >= sendInterval)
                {
                    protocol.WriteHeartbeat();
                }
            }
        }
    }
}
