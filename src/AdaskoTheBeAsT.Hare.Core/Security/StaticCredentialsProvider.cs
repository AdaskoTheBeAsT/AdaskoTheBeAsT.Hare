using System;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>Always returns the same credentials.</summary>
public sealed class StaticCredentialsProvider : ICredentialsProvider
{
    private readonly HareCredentials _credentials;

    public StaticCredentialsProvider(
        string userName,
        string password)
        : this(new HareCredentials(userName, password))
    {
    }

    public StaticCredentialsProvider(HareCredentials credentials)
    {
        ArgumentNullException.ThrowIfNull(credentials);
        _credentials = credentials;
    }

    public ValueTask<HareCredentials> GetCredentialsAsync(CancellationToken cancellationToken) =>
        cancellationToken.IsCancellationRequested
            ? ValueTask.FromCanceled<HareCredentials>(cancellationToken)
            : ValueTask.FromResult(_credentials);
}
