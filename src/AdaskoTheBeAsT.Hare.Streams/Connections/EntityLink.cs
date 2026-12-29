using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>
/// One declaration of a producer or a consumer on one connection. It ends with the connection or when the broker removes
/// the stream from the node, and is then replaced by a new one.
/// </summary>
internal abstract class EntityLink
    : IConnectionEntity,
        ISupervisedConnection
{
    private readonly ConnectionLease _lease;
    private readonly TimeSpan _closeTimeout;
    private readonly TimeProvider _timeProvider;
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Lock _gate = new();
    private Task? _disposal;
    private HareException? _endReason;
    private bool _isDeclared;

    protected EntityLink(
        ConnectionLease lease,
        string stream,
        TimeSpan closeTimeout,
        TimeProvider timeProvider)
    {
        _lease = lease;
        _closeTimeout = closeTimeout;
        _timeProvider = timeProvider;
        Stream = stream;
    }

    public string Stream { get; }

    public StreamConnection Connection => _lease.Connection;

    public byte Id => _lease.Id;

    public bool IsOpen => Volatile.Read(ref _endReason) is null;

    public Task Completion => _completion.Task;

    /// <summary>Registers the link at the connection and declares it at the broker.</summary>
    public Task OpenAsync(CancellationToken cancellationToken)
    {
        // The answer can be followed at once by data for this link, so it has to be known before.
        Register();
        _isDeclared = true;
        return DeclareAsync(cancellationToken);
    }

    /// <summary>Ends the link without waiting for anything. Only the first call has an effect.</summary>
    public void End(HareException reason)
    {
        if (Interlocked.CompareExchange(ref _endReason, reason, comparand: null) is null)
        {
            OnEnded(reason);
            _completion.TrySetResult();
        }
    }

    public void OnConnectionLost(HareException reason) => End(reason);

    public void OnStreamUnavailable(StreamResponseCode code) =>
        End(StreamErrors.Create(code, $"Using the stream '{Stream}'"));

    /// <summary>Removes the declaration, if the connection is still open, and gives up the place on it.</summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= Task.Run(() => DisposeAsyncCore().AsTask(), CancellationToken.None);
            return new ValueTask(_disposal);
        }
    }

    protected abstract void Register();

    protected abstract void Unregister();

    protected abstract Task DeclareAsync(CancellationToken cancellationToken);

    protected abstract Task DeleteAsync(CancellationToken cancellationToken);

    /// <summary>Called once, before <see cref="Completion"/> finishes. It must not block.</summary>
    protected abstract void OnEnded(HareException reason);

    [SuppressMessage(
        "Code Cracker",
        "CC0061:Asynchronous method can be terminated with the 'Async' keyword",
        Justification = "This is the name of the .NET dispose pattern.")]
    protected virtual async ValueTask DisposeAsyncCore()
    {
        End(
            new ConnectionClosedException("Closed by the client.")
            {
                IsClientInitiated = true,
            });
        var isIdFree = !_isDeclared || !Connection.IsOpen || await TryDeleteAsync().ConfigureAwait(false);
        Unregister();
        await _lease.ReleaseAsync(isIdFree).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes the declaration also when the broker already removed it. The answer proves that no more frames for this id
    /// are on the way, so the id can be used again.
    /// </summary>
    private async Task<bool> TryDeleteAsync()
    {
        using var timeout = new CancellationTokenSource(_closeTimeout, _timeProvider);
        try
        {
            await DeleteAsync(timeout.Token).ConfigureAwait(false);
            return true;
        }
        catch (BrokerException exception)
        {
            return (StreamResponseCode)exception.Code
                is StreamResponseCode.PublisherDoesNotExist
                or StreamResponseCode.SubscriptionIdDoesNotExist;
        }
        catch (Exception exception) when (exception is HareException or TimeoutException or OperationCanceledException)
        {
            return false;
        }
    }
}
