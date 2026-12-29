using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Security;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>Gives out numbered secrets that expire.</summary>
internal sealed class ExpiringCredentialsProvider(
    TimeProvider time,
    TimeSpan lifetime) : ICredentialsProvider
{
    private int _issued;

    public ValueTask<HareCredentials> GetCredentialsAsync(CancellationToken cancellationToken)
    {
        var number = Interlocked.Increment(ref _issued);
        return ValueTask.FromResult(
            new HareCredentials(
                "user",
                string.Create(CultureInfo.InvariantCulture, $"token-{number}"),
                time.GetUtcNow() + lifetime));
    }
}
