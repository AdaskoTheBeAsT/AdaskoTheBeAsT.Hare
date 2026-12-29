using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Security;

namespace AdaskoTheBeAsT.Hare.Amqp091.Test.Support;

/// <summary>Gives out numbered secrets that expire. After the first secret it can fail for some calls.</summary>
internal sealed class ExpiringCredentialsProvider(
    TimeProvider time,
    TimeSpan lifetime) : ICredentialsProvider
{
    private int _calls;
    private int _issued;

    public int FailingCalls { get; init; }

    public ValueTask<HareCredentials> GetCredentialsAsync(CancellationToken cancellationToken)
    {
        var call = Interlocked.Increment(ref _calls);
        if (call > 1
            && call <= 1 + FailingCalls)
        {
            return ValueTask.FromException<HareCredentials>(new InvalidOperationException("The login server is down."));
        }

        var number = Interlocked.Increment(ref _issued);
        return ValueTask.FromResult(
            new HareCredentials(
                "user",
                string.Create(CultureInfo.InvariantCulture, $"token-{number}"),
                time.GetUtcNow() + lifetime));
    }
}
