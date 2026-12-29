using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>Closes a producer or a consumer once, no matter how many callers or errors ask for it.</summary>
internal sealed class EntityLifetime
{
    private readonly string _name;
    private readonly Func<HareException, Task> _close;
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Lock _gate = new();
    private HareException? _closeReason;
    private Task? _closing;

    public EntityLifetime(
        string name,
        Func<HareException, Task> close)
    {
        _name = name;
        _close = close;
    }

    public HareException? CloseReason => Volatile.Read(ref _closeReason);

    /// <summary>Gets a task that finishes, without an error, when everything is released.</summary>
    public Task Completion => _completion.Task;

    /// <summary>Starts the close, or joins the one that is running. The first reason wins.</summary>
    public Task CloseAsync(HareException reason)
    {
        lock (_gate)
        {
            if (_closing is null)
            {
                Volatile.Write(ref _closeReason, reason);
                _closing = Task.Run(() => RunAsync(reason), CancellationToken.None);
            }

            return _closing;
        }
    }

    public Task CloseByClientAsync() =>
        CloseAsync(
            new ConnectionClosedException($"The {_name} was closed by the client.")
            {
                IsClientInitiated = true,
            });

    /// <summary>Ends the entity because of an error, for example after its stream was deleted.</summary>
    public void Fail(Exception error) =>
        _ = CloseAsync(error as HareException ?? new HareException($"The {_name} failed: {error.Message}", error));

    public ConnectionClosedException CreateClosedException()
    {
        var reason = CloseReason;
        return new ConnectionClosedException($"The {_name} is closed: {reason?.Message}", reason)
        {
            IsClientInitiated = reason is ConnectionClosedException { IsClientInitiated: true },
        };
    }

    private async Task RunAsync(HareException reason)
    {
        try
        {
            await _close(reason).ConfigureAwait(false);
        }
        finally
        {
            _completion.TrySetResult();
        }
    }
}
