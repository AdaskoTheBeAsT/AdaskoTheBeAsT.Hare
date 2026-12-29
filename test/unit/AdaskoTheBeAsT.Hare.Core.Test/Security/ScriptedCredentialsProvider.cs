using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Security;

namespace AdaskoTheBeAsT.Hare.Core.Test.Security;

/// <summary>Answers each request with the next prepared step. It then answers with credentials that never expire.</summary>
internal sealed class ScriptedCredentialsProvider : ICredentialsProvider
{
    private readonly ConcurrentQueue<Func<Task<HareCredentials>>> _steps = new();
    private int _requests;

    public int Requests => Volatile.Read(ref _requests);

    public ScriptedCredentialsProvider Then(Func<Task<HareCredentials>> step)
    {
        _steps.Enqueue(step);
        return this;
    }

    public ValueTask<HareCredentials> GetCredentialsAsync(CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _requests);
        return _steps.TryDequeue(out var step)
            ? new ValueTask<HareCredentials>(step())
            : ValueTask.FromResult(new HareCredentials("user", "last"));
    }
}
