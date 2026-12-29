using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Security;

namespace AdaskoTheBeAsT.Hare.Amqp.Test;

/// <summary>Gives the credentials that a function creates from the number of the request.</summary>
internal sealed class TestCredentialsProvider(Func<int, HareCredentials> create) : ICredentialsProvider
{
    private int _count;

    public int Count => Volatile.Read(ref _count);

    public ValueTask<HareCredentials> GetCredentialsAsync(CancellationToken cancellationToken) =>
        ValueTask.FromResult(create(Interlocked.Increment(ref _count)));
}
