using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Security;

/// <summary>Supplies credentials. It is asked for every connection attempt and again before they expire.</summary>
public interface ICredentialsProvider
{
    ValueTask<HareCredentials> GetCredentialsAsync(CancellationToken cancellationToken);
}
