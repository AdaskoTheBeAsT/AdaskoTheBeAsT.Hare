using System;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>Asks an <see cref="ICredentialsProvider"/> safely.</summary>
public static class CredentialsProviderExtensions
{
    /// <summary>
    /// Gets credentials and stops waiting when the token is canceled. The provider belongs to the application and may
    /// ignore the token, which must not block a connect or a close.
    /// </summary>
    public static Task<HareCredentials> WaitForCredentialsAsync(
        this ICredentialsProvider provider,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(provider);
        return provider.GetCredentialsAsync(cancellationToken).AsTask().WaitAsync(cancellationToken);
    }
}
