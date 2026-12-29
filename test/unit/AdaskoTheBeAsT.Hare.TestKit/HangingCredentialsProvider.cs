using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Security;

namespace AdaskoTheBeAsT.Hare.TestKit;

/// <summary>Never answers and ignores its cancellation token, like a login client without a timeout.</summary>
public sealed class HangingCredentialsProvider : ICredentialsProvider
{
    private readonly TaskCompletionSource _asked = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<HareCredentials> _never = new();

    /// <summary>Gets a task that completes when somebody asks for credentials.</summary>
    public Task Asked => _asked.Task;

    public ValueTask<HareCredentials> GetCredentialsAsync(CancellationToken cancellationToken)
    {
        _asked.TrySetResult();
        return new ValueTask<HareCredentials>(_never.Task);
    }
}
