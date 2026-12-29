using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.IntegrationKit;

namespace AdaskoTheBeAsT.Hare.Amqp091.IntegrationTest;

/// <summary>Returns the valid credentials with a short lifetime and counts the requests.</summary>
internal sealed class ExpiringCredentialsProvider : ICredentialsProvider
{
    private readonly TimeSpan _lifetime;
    private int _requestCount;

    public ExpiringCredentialsProvider(TimeSpan lifetime)
    {
        _lifetime = lifetime;
    }

    public int RequestCount => Volatile.Read(ref _requestCount);

    public ValueTask<HareCredentials> GetCredentialsAsync(CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _requestCount);
        return ValueTask.FromResult(
            new HareCredentials(
                BrokerContainer.UserName,
                BrokerContainer.Password,
                DateTimeOffset.UtcNow + _lifetime));
    }
}
