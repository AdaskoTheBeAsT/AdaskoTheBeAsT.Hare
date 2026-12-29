using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Core.Resilience;

/// <summary>
/// Keeps one connection open. It connects on first use, connects again after a loss, and hands the open connection to
/// everyone who asks.
/// </summary>
/// <typeparam name="TConnection">The connection type.</typeparam>
public sealed class ConnectionSupervisor<TConnection> : IAsyncDisposable
    where TConnection : class, ISupervisedConnection
{
    private readonly Func<CancellationToken, Task<TConnection>> _connect;
    private readonly IReconnectPolicy _policy;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly Lock _gate = new();

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "DisposeCoreAsync disposes it after the loop ended.")]
    private readonly CancellationTokenSource _stop = new();

    private TConnection? _current;
    private TaskCompletionSource<TConnection>? _next;
    private Task _loop = Task.CompletedTask;
    private Task? _disposal;

    /// <summary>Creates a supervisor. Nothing is connected before the first <see cref="GetAsync"/>.</summary>
    /// <param name="connect">Opens a connection and prepares it, for example by declaring the topology.</param>
    /// <param name="policy">Decides about retries.</param>
    /// <param name="timeProvider">Measures delays.</param>
    /// <param name="logger">Receives reconnect events.</param>
    public ConnectionSupervisor(
        Func<CancellationToken, Task<TConnection>> connect,
        IReconnectPolicy policy,
        TimeProvider timeProvider,
        ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(connect);
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);
        _connect = connect;
        _policy = policy;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    /// <summary>
    /// Returns the open connection, waiting for it if necessary. It fails when the policy gives up, and a later call
    /// starts over.
    /// </summary>
    public ValueTask<TConnection> GetAsync(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled<TConnection>(cancellationToken);
        }

        if (Volatile.Read(ref _current) is { IsOpen: true } current)
        {
            return ValueTask.FromResult(current);
        }

        Task<TConnection> next;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposal is not null, this);
            if (_current is { IsOpen: true } opened)
            {
                return ValueTask.FromResult(opened);
            }

            _next ??= new TaskCompletionSource<TConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
            next = _next.Task;
            if (_loop.IsCompleted)
            {
                _loop = Task.Run(RunAsync, CancellationToken.None);
            }
        }

        return new ValueTask<TConnection>(next.WaitAsync(cancellationToken));
    }

    /// <summary>Stops reconnecting, closes the current connection and waits until it is gone.</summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= Task.Run(DisposeCoreAsync, CancellationToken.None);
            return new ValueTask(_disposal);
        }
    }

    private static void FailWaiters(
        TaskCompletionSource<TConnection>? waiters,
        Exception error)
    {
        if (waiters is null)
        {
            return;
        }

        waiters.TrySetException(error);

        // Every waiter may have been canceled by now. Reading the exception keeps it from being reported as unobserved.
        _ = waiters.Task.Exception;
    }

    private async Task DisposeCoreAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        Task loop;
        lock (_gate)
        {
            loop = _loop;
        }

        await loop.ConfigureAwait(false);
        TaskCompletionSource<TConnection>? waiters;
        lock (_gate)
        {
            waiters = _next;
            _next = null;
        }

        FailWaiters(waiters, new ObjectDisposedException(typeof(ConnectionSupervisor<TConnection>).FullName));
        _stop.Dispose();
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "Every connect failure goes to the retry policy or to the callers that wait.")]
    private async Task RunAsync()
    {
        var stopToken = _stop.Token;
        var streak = new FailureStreak();
        while (!stopToken.IsCancellationRequested)
        {
            Exception error;
            try
            {
                var connection = await _connect(stopToken).ConfigureAwait(false);
                var openedAt = _timeProvider.GetTimestamp();
                await ServeAsync(connection, stopToken).ConfigureAwait(false);
                if (stopToken.IsCancellationRequested)
                {
                    return;
                }

                streak.AddLoss(_timeProvider.GetElapsedTime(openedAt));
                error = new ConnectionClosedException("The connection was lost.");
            }
            catch (Exception exception)
            {
                if (stopToken.IsCancellationRequested)
                {
                    return;
                }

                streak.AddFailure();
                error = exception;
            }

            if (!_policy.ShouldRetry(streak.Count, error, out var delay))
            {
                SupervisorLog.GaveUp(_logger, streak.Count, error);
                GiveUp(error);
                return;
            }

            SupervisorLog.Retrying(_logger, streak.Count, delay, error);
            await Task.Delay(delay, _timeProvider, stopToken)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    private async Task ServeAsync(
        TConnection connection,
        CancellationToken stopToken)
    {
        TaskCompletionSource<TConnection>? waiters;
        lock (_gate)
        {
            Volatile.Write(ref _current, connection);
            waiters = _next;
            _next = null;
        }

        waiters?.TrySetResult(connection);
        await connection.Completion.WaitAsync(stopToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        lock (_gate)
        {
            Volatile.Write(ref _current, value: null);
        }

        await connection.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>Reports the error to all waiting callers and ends the loop.</summary>
    private void GiveUp(Exception error)
    {
        TaskCompletionSource<TConnection>? waiters;
        lock (_gate)
        {
            waiters = _next;
            _next = null;

            // Replacing the task here lets the next GetAsync start a new loop without waiting for this one to unwind.
            _loop = Task.CompletedTask;
        }

        FailWaiters(waiters, error);
    }
}
