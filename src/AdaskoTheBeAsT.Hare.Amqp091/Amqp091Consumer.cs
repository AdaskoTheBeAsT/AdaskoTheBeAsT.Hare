using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Diagnostics;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>
/// A consumer that subscribes again after a lost connection, a closed channel or a deleted queue. It waits for the
/// running handlers first, because the broker delivers their messages again.
/// </summary>
public sealed class Amqp091Consumer : IAmqp091Consumer
{
    private static readonly Amqp091ChannelOptions ChannelOptions = new()
    {
        PublisherConfirms = false,
    };

    private readonly Func<CancellationToken, ValueTask<Amqp091Connection>> _getConnection;
    private readonly Amqp091ConsumerOptions _options;
    private readonly Amqp091MessageHandler _handler;
    private readonly IReconnectPolicy _policy;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly Action<Amqp091Consumer> _onDisposed;
    private readonly Lock _gate = new();
    private readonly TaskCompletionSource _subscribed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseAsync disposes it after the loop ended.")]
    private readonly CancellationTokenSource _stop = new();

    private Task _loop = Task.CompletedTask;
    private Task? _disposal;
    private HareException? _closeReason;

    internal Amqp091Consumer(
        Func<CancellationToken, ValueTask<Amqp091Connection>> getConnection,
        Amqp091ConsumerOptions options,
        Amqp091MessageHandler handler,
        IReconnectPolicy policy,
        TimeProvider timeProvider,
        ILogger logger,
        Action<Amqp091Consumer> onDisposed)
    {
        _getConnection = getConnection;
        ConsumerTag = options.ConsumerTag ?? $"hare-{Guid.NewGuid():N}";
        _options = options with
        {
            ConsumerTag = ConsumerTag,
        };
        _handler = handler;
        _policy = policy;
        _timeProvider = timeProvider;
        _logger = logger;
        _onDisposed = onDisposed;
    }

    public string ConsumerTag { get; }

    public string Queue => _options.Queue;

    public Task Completion => Volatile.Read(ref _loop);

    /// <summary>
    /// Gets the error that ended the consumer for good, or <see langword="null"/> while it runs or when it was
    /// disposed.
    /// </summary>
    public HareException? CloseReason => Volatile.Read(ref _closeReason);

    /// <summary>
    /// Stops new deliveries, waits for the running handlers and gives the other messages back. The waiting is limited
    /// by <see cref="Amqp091ClientOptions.CloseTimeout"/> per step.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= Task.Run(CloseAsync, CancellationToken.None);
            return new ValueTask(_disposal);
        }
    }

    /// <summary>Subscribes for the first time. An error that repeating cannot fix goes to the caller.</summary>
    internal async Task StartAsync(CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            if (_disposal is null)
            {
                Volatile.Write(ref _loop, Task.Run(RunAsync, CancellationToken.None));
            }
            else
            {
                _subscribed.TrySetException(new ObjectDisposedException(typeof(Amqp091Client).FullName));
            }
        }

        try
        {
            await _subscribed.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private static HareException ToHareException(Exception error) =>
        error as HareException ?? new HareException($"The consumer failed: {error.Message}", error);

    /// <summary>
    /// A queue that was there before can come back, because another client or the topology function declares it again.
    /// </summary>
    private static Exception ToRetryable(Exception? error) =>
        error switch
        {
            null => new ConnectionClosedException("The consumer ended."),
            BrokerException { Code: ReplyCodes.NotFound, IsTransient: false } =>
                new ConnectionClosedException(error.Message, error),
            _ => error,
        };

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "Every failure goes to the retry policy, and from there to the caller or the close reason.")]
    private async Task RunAsync()
    {
        var streak = new FailureStreak();
        while (!_stop.IsCancellationRequested)
        {
            Exception error;
            try
            {
                var connection = await _getConnection(_stop.Token).ConfigureAwait(false);
                error = await ServeAsync(connection, streak).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                // The supervisor has tried for as long as the policy allows.
                GiveUp(exception);
                return;
            }

            if (_stop.IsCancellationRequested)
            {
                break;
            }

            if (!_policy.ShouldRetry(streak.Count, error, out var delay))
            {
                GiveUp(error);
                return;
            }

            Amqp091Log.Resubscribing(_logger, Queue, delay, error);
            await Task.Delay(delay, _timeProvider, _stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        Finish(new ObjectDisposedException(typeof(Amqp091Consumer).FullName));
    }

    /// <summary>Consumes on one connection and returns why that ended.</summary>
    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "The error is returned and goes to the retry policy.")]
    [SuppressMessage(
        "Reliability",
        "CA2000:Dispose objects before losing scope",
        Justification = "The channel disposes its consumers.")]
    private async Task<Exception> ServeAsync(
        Amqp091Connection connection,
        FailureStreak streak)
    {
        Amqp091Channel? channel = null;
        try
        {
            channel = await connection.OpenChannelAsync(ChannelOptions, _stop.Token).ConfigureAwait(false);
            var consumer = await channel.ConsumeAsync(_options, _handler, _stop.Token).ConfigureAwait(false);
            var subscribedAt = _timeProvider.GetTimestamp();
            _subscribed.TrySetResult();
            await consumer.Completion.WaitAsync(_stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            streak.AddLoss(_timeProvider.GetElapsedTime(subscribedAt));
            return ToRetryable(consumer.CloseReason);
        }
        catch (Exception exception)
        {
            streak.AddFailure();
            return _subscribed.Task.IsCompletedSuccessfully ? ToRetryable(exception) : exception;
        }
        finally
        {
            if (channel is not null)
            {
                await channel.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private void GiveUp(Exception error)
    {
        if (_stop.IsCancellationRequested)
        {
            Finish(new ObjectDisposedException(typeof(Amqp091Consumer).FullName));
            return;
        }

        if (_subscribed.Task.IsCompletedSuccessfully)
        {
            Amqp091Log.ConsumerGaveUp(_logger, Queue, error);
        }

        Volatile.Write(ref _closeReason, ToHareException(error));
        Finish(error);
    }

    /// <summary>Tells a caller that still waits for the first subscription.</summary>
    private void Finish(Exception error)
    {
        if (_subscribed.TrySetException(error))
        {
            // The caller may have stopped waiting, and then nobody else reads the exception.
            _ = _subscribed.Task.Exception;
        }
    }

    private async Task CloseAsync()
    {
        await _stop.CancelAsync().ConfigureAwait(false);
        await Completion.ConfigureAwait(false);
        _stop.Dispose();
        _onDisposed(this);
    }
}
