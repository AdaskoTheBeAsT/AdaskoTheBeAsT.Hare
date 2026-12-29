using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Core.Threading;

namespace AdaskoTheBeAsT.Hare.Amqp.Consuming;

/// <summary>Calls the callback for the active state in its own loop. It reports only changes.</summary>
internal sealed class ActiveStateNotifier : IAsyncDisposable
{
    private readonly ClientContext _context;
    private readonly string _queue;
    private readonly AmqpActiveStateHandler _handler;
    private readonly AsyncSignal _signal = new();
    private readonly CancellationTokenSource _stop = new();
    private readonly Task _loop;
    private volatile bool _isActive;
    private volatile bool _isStopping;

    public ActiveStateNotifier(
        ClientContext context,
        string queue,
        AmqpActiveStateHandler handler)
    {
        _context = context;
        _queue = queue;
        _handler = handler;
        _loop = Task.Run(RunAsync, CancellationToken.None);
    }

    public void Set(bool isActive)
    {
        _isActive = isActive;
        _signal.Set();
    }

    /// <summary>Reports the last state and ends the loop. A callback that takes too long is canceled.</summary>
    public async ValueTask DisposeAsync()
    {
        _isStopping = true;
        _signal.Set();
        var timeout = _context.Options.CloseTimeout;
        await _loop.WaitAsync(timeout, _context.TimeProvider, CancellationToken.None)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (!_loop.IsCompleted)
        {
            await Task.WhenAll(_stop.CancelAsync(), _loop)
                .WaitAsync(timeout, _context.TimeProvider, CancellationToken.None)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        if (_loop.IsCompleted)
        {
            _stop.Dispose();
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "The callback is foreign code. Its failures are logged.")]
    private async Task RunAsync()
    {
        var reported = false;
        while (true)
        {
            await _signal.WaitAsync().ConfigureAwait(false);
            var isStopping = _isStopping;
            var isActive = _isActive;
            if (isActive != reported)
            {
                reported = isActive;
                try
                {
                    await _handler(isActive, _stop.Token).ConfigureAwait(false);
                }
                catch (Exception exception)
                {
                    AmqpLog.ActiveCallbackFailed(_context.Logger, _queue, exception);
                }
            }

            if (isStopping)
            {
                return;
            }
        }
    }
}
