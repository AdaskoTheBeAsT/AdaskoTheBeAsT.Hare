using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Requests;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp091.Connections;

/// <summary>Channel 0, which carries the methods of the connection itself.</summary>
internal sealed class ControlChannel
{
    private readonly ConnectionContext _context;
    private readonly Lock _gate = new();
    private readonly RequestQueue _requests = new();
    private readonly TaskCompletionSource _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private HareException? _termination;
    private string? _blockedReason;
    private volatile bool _isAuthenticated;
    private volatile bool _isOpen;
    private volatile bool _isClosing;
    private volatile bool _isClosedByBroker;

    public ControlChannel(ConnectionContext context)
    {
        _context = context;
    }

    public string? BlockedReason => Volatile.Read(ref _blockedReason);

    /// <summary>Tells the channel that the handshake is over.</summary>
    public void MarkOpen() => _isOpen = true;

    /// <summary>Sends a frame and waits for the reply.</summary>
    public Task<TResult> CallAsync<TFrame, TResult>(
        TFrame frame,
        PendingRequest<TResult> request,
        TimeSpan timeout,
        CancellationToken cancellationToken)
        where TFrame : struct, IOutboundFrame
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (_termination is not null)
            {
                throw CreateError(request, _termination);
            }

            _context.Frames.Write(frame);
            _requests.Enqueue(request);
        }

        return request.WaitAsync(timeout, _context.TimeProvider, cancellationToken);
    }

    /// <summary>Says goodbye and waits for the answer for a limited time.</summary>
    public async Task CloseAsync(TimeSpan timeout)
    {
        _isClosing = true;
        if (_context.Frames.TryWriteLast(new MethodFrame(0, ConnectionMethods.Close(), int.MaxValue)))
        {
            await _closed.Task.WaitAsync(timeout, _context.TimeProvider)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        await WaitForCloseOkAsync(timeout).ConfigureAwait(false);
    }

    /// <summary>
    /// Gives the answer to a close by the broker the time to leave. Disposing the connection drops unsent output.
    /// </summary>
    public async Task WaitForCloseOkAsync(TimeSpan timeout)
    {
        if (_isClosedByBroker)
        {
            await _context.Frames.Completion.WaitAsync(timeout, _context.TimeProvider)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    public void OnMethod(ReadOnlySpan<byte> payload)
    {
        var reader = new WireReader(payload);
        var method = reader.ReadUInt32();
        switch (method)
        {
            case MethodIds.ConnectionClose:
                OnClosedByBroker(BrokerErrors.ReadClose(ref reader, "connection"));
                break;
            case MethodIds.ConnectionCloseOk when _isClosing:
                // The broker closes the socket next. Without this, that would look like a lost connection.
                _context.Frames.Abort(
                    new ConnectionClosedException("The connection was closed by this client.")
                    {
                        IsClientInitiated = true,
                    });
                break;
            case MethodIds.ConnectionBlocked:
                OnBlocked(reader.ReadShortString());
                break;
            case MethodIds.ConnectionUnblocked:
                OnUnblocked();
                break;
            case MethodIds.ConnectionSecure:
                throw new AuthenticationFailedException(
                    "The broker asked for a second authentication step, which the SASL mechanism does not have.");
            default:
                OnReply(method, ref reader);
                break;
        }
    }

    public void OnTerminated(HareException reason)
    {
        lock (_gate)
        {
            _termination = reason;
            _requests.FailAll(request => CreateError(request, reason));
        }

        _closed.TrySetResult();
    }

    private void OnReply(
        uint method,
        ref WireReader reader)
    {
        _isAuthenticated |= method == MethodIds.ConnectionTune;
        lock (_gate)
        {
            _requests.Complete(method, ref reader);
        }
    }

    private void OnClosedByBroker(Amqp091BrokerException error)
    {
        HareException reason = error;
        if (!_isAuthenticated
            && error.Code == ReplyCodes.AccessRefused)
        {
            reason = new AuthenticationFailedException(error.Message, error);
        }

        Amqp091Log.ConnectionClosedByBroker(_context.Logger, _context.Frames.RemoteEndpoint, error.Message);
        _isClosedByBroker = true;
        _context.Frames.TryWriteLast(new MethodFrame(0, ConnectionMethods.CloseOk(), int.MaxValue));
        _context.Frames.CloseAfterFlush(reason, _context.Options.CloseTimeout);
    }

    private void OnBlocked(string reason)
    {
        Volatile.Write(ref _blockedReason, reason);
        _context.Blocked.Pause();
        Amqp091Log.ConnectionBlocked(_context.Logger, _context.Frames.RemoteEndpoint, reason);
    }

    private void OnUnblocked()
    {
        Volatile.Write(ref _blockedReason, value: null);
        _context.Blocked.Resume();
        Amqp091Log.ConnectionUnblocked(_context.Logger, _context.Frames.RemoteEndpoint);
    }

    private HareException CreateError(
        PendingRequest request,
        HareException reason) =>
        !_isOpen || (reason is Amqp091BrokerException error && error.IsCausedBy(request.Call.Method))
            ? reason
            : _context.Frames.CreateClosedException();
}
