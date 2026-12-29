using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.DependencyInjection.Test;

/// <summary>Remembers where a client wants to connect to. Every attempt fails.</summary>
internal sealed class UnreachableTransportFactory : ITransportFactory
{
    private readonly TaskCompletionSource<HareEndpoint> _firstAttempt =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public bool WasUsed => _firstAttempt.Task.IsCompleted;

    public ValueTask<ITransport> ConnectAsync(
        HareEndpoint endpoint,
        CancellationToken cancellationToken)
    {
        _firstAttempt.TrySetResult(endpoint);
        return ValueTask.FromException<ITransport>(new IOException("There is no broker."));
    }

    public Task<HareEndpoint> FirstAttemptAsync() => _firstAttempt.Task.WaitAsync(TimeSpan.FromSeconds(30));
}
