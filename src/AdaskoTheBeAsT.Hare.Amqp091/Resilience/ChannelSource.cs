using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091.Resilience;

/// <summary>Keeps one channel open and replaces it when it was closed.</summary>
internal sealed class ChannelSource : IAsyncDisposable
{
    private readonly Func<CancellationToken, ValueTask<Amqp091Connection>> _getConnection;
    private readonly Amqp091ChannelOptions _options;
    private readonly Lock _gate = new();

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseAsync disposes it after its last user ended.")]
    private readonly CancellationTokenSource _stop = new();

    private Amqp091Channel? _current;
    private Task<Amqp091Channel>? _opening;
    private Task? _disposal;

    public ChannelSource(
        Func<CancellationToken, ValueTask<Amqp091Connection>> getConnection,
        Amqp091ChannelOptions options)
    {
        _getConnection = getConnection;
        _options = options;
    }

    public bool IsDisposed => Volatile.Read(ref _disposal) is not null;

    public bool TryGet([NotNullWhen(true)] out Amqp091Channel? channel)
    {
        channel = Volatile.Read(ref _current);
        return channel is { IsOpen: true };
    }

    /// <summary>Returns the open channel. All callers that find it closed wait for the same new one.</summary>
    public ValueTask<Amqp091Channel> GetAsync(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled<Amqp091Channel>(cancellationToken);
        }

        Task<Amqp091Channel> opening;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposal is not null, typeof(Amqp091Publisher));
            if (TryGet(out var channel))
            {
                return ValueTask.FromResult(channel);
            }

            _opening ??= OpenAsync(_current);
            opening = _opening;
        }

        return new ValueTask<Amqp091Channel>(opening.WaitAsync(cancellationToken));
    }

    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            if (_disposal is null)
            {
                Volatile.Write(ref _disposal, Task.Run(CloseAsync, CancellationToken.None));
            }

            return new ValueTask(_disposal);
        }
    }

    private Task<Amqp091Channel> OpenAsync(Amqp091Channel? previous)
    {
        var opening = Task.Run(() => OpenCoreAsync(previous), CancellationToken.None);

        // Every caller may have been canceled by the time it fails. Reading the exception keeps it from being reported
        // as unobserved.
        _ = opening.ContinueWith(
            static task => _ = task.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return opening;
    }

    private async Task<Amqp091Channel> OpenCoreAsync(Amqp091Channel? previous)
    {
        try
        {
            if (previous is not null)
            {
                await previous.DisposeAsync().ConfigureAwait(false);
            }

            while (true)
            {
                var connection = await _getConnection(_stop.Token).ConfigureAwait(false);
                try
                {
                    var channel = await connection.OpenChannelAsync(_options, _stop.Token).ConfigureAwait(false);
                    Volatile.Write(ref _current, channel);
                    return channel;
                }
                catch (ConnectionClosedException) when (!connection.IsOpen)
                {
                    // The connection ended in between. The next one comes from the supervisor, which limits the rate.
                    continue;
                }
            }
        }
        catch (OperationCanceledException exception) when (_stop.IsCancellationRequested)
        {
            throw new ObjectDisposedException("The publisher was disposed.", exception);
        }
        finally
        {
            lock (_gate)
            {
                _opening = null;
            }
        }
    }

    private async Task CloseAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        Task opening;
        lock (_gate)
        {
            opening = _opening ?? Task.CompletedTask;
        }

        await opening.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (_current is { } channel)
        {
            await channel.DisposeAsync().ConfigureAwait(false);
        }

        _stop.Dispose();
    }
}
