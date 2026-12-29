using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Diagnostics;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>
/// Periodically queries a super stream for newly added partitions and coalesces concurrent on-demand refreshes.
/// </summary>
internal sealed class SuperStreamPartitionMonitor : IAsyncDisposable
{
    private readonly string _superStream;
    private readonly TimeSpan _interval;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly Func<CancellationToken, Task<IReadOnlyList<string>>> _refresh;
    private readonly Func<ConnectionClosedException> _createClosedException;
    private readonly Lock _gate = new();

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "DisposeAsync cancels and disposes it.")]
    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP002:Dispose member",
        Justification = "DisposeAsync cancels and disposes it.")]
    [SuppressMessage(
        "IDisposableAnalyzers.Correctness",
        "IDISP006:Implement IDisposable",
        Justification = "The class implements IAsyncDisposable.")]
    private CancellationTokenSource? _cts = new();

    private Task? _loop;
    private Task<IReadOnlyList<string>>? _inFlight;
    private bool _stopped;

    public SuperStreamPartitionMonitor(
        string superStream,
        TimeSpan interval,
        TimeProvider timeProvider,
        ILogger logger,
        Func<CancellationToken, Task<IReadOnlyList<string>>> refresh,
        Func<ConnectionClosedException> createClosedException)
    {
        _superStream = superStream;
        _interval = interval;
        _timeProvider = timeProvider;
        _logger = logger;
        _refresh = refresh;
        _createClosedException = createClosedException;
    }

    public void Start()
    {
        if (_interval <= TimeSpan.Zero)
        {
            return;
        }

        lock (_gate)
        {
            if (_stopped || _loop is not null)
            {
                return;
            }

            _loop = RunLoopAsync(_cts!.Token);
        }
    }

    public Task<IReadOnlyList<string>> RefreshAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        TaskCompletionSource<IReadOnlyList<string>>? owned = null;
        Task<IReadOnlyList<string>> task;
        CancellationToken token = default;
        lock (_gate)
        {
            if (_stopped)
            {
                throw _createClosedException();
            }

            if (_inFlight is { } existing)
            {
                task = existing;
            }
            else
            {
                owned = new TaskCompletionSource<IReadOnlyList<string>>(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                _inFlight = owned.Task;
                task = owned.Task;
                token = _cts!.Token;
            }
        }

        if (owned is not null)
        {
            _ = ExecuteRefreshAsync(owned, token);
        }

        return task.WaitAsync(cancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        CancellationTokenSource? cts;
        Task? loop;
        Task? inFlight;
        lock (_gate)
        {
            if (_stopped)
            {
                return;
            }

            _stopped = true;
            cts = _cts;
            _cts = null;
            loop = _loop;
            _loop = null;
            inFlight = _inFlight;
        }

        if (cts is not null)
        {
            await cts.CancelAsync().ConfigureAwait(false);
        }

        if (loop is not null)
        {
            await loop.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        if (inFlight is not null)
        {
            await inFlight.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        cts?.Dispose();
    }

    private static async ValueTask<bool> TryWaitForNextTickAsync(
        PeriodicTimer timer,
        CancellationToken cancellationToken)
    {
        try
        {
            return await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return false;
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "A failed refresh must resolve the shared task so all waiters see the error.")]
    private async Task ExecuteRefreshAsync(
        TaskCompletionSource<IReadOnlyList<string>> completion,
        CancellationToken cancellationToken)
    {
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            var result = await _refresh(cancellationToken).ConfigureAwait(false);
            ClearInFlight(completion.Task);
            completion.TrySetResult(result);
        }
        catch (OperationCanceledException exception) when (cancellationToken.IsCancellationRequested)
        {
            ClearInFlight(completion.Task);
            completion.TrySetCanceled(exception.CancellationToken);
        }
        catch (Exception exception)
        {
            ClearInFlight(completion.Task);
            completion.TrySetException(exception);
        }
    }

    private void ClearInFlight(Task<IReadOnlyList<string>> completed)
    {
        lock (_gate)
        {
            if (ReferenceEquals(_inFlight, completed))
            {
                _inFlight = null;
            }
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "A transient broker error during background polling is logged and retried on the next tick.")]
    private async Task RunLoopAsync(CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(_interval, _timeProvider);
        while (await TryWaitForNextTickAsync(timer, cancellationToken).ConfigureAwait(false))
        {
            try
            {
                await RefreshAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception)
            {
                StreamLog.PartitionRefreshFailed(_logger, _superStream, exception);
            }
        }
    }
}
