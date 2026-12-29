using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;

namespace AdaskoTheBeAsT.Hare.Amqp.Management;

/// <summary>The two links that carry requests and answers.</summary>
internal sealed class ManagementLinkPair
{
    private readonly Lock _gate = new();
    private readonly RequestLink _requests = new();
    private readonly ResponseLink _responses = new();

    public ManagementLinkPair(ConnectionEngine engine)
    {
        // Many callers wait for it, so none of their tokens can stop it.
        Opened = engine.OpenSessionAsync(_gate, [_requests, _responses], CancellationToken.None);
    }

    /// <summary>Gets a task that finishes when the links are attached, and fails when the broker refused them.</summary>
    public Task Opened { get; }

    public bool IsOpen => _responses.IsOpen && !Opened.IsFaulted;

    public Task<ManagementResponse> SendAsync(
        string requestId,
        OutboundMessage request)
    {
        lock (_gate)
        {
            if (_responses.CloseReason is { } reason)
            {
                return Task.FromException<ManagementResponse>(reason);
            }

            var response = _responses.ExpectAsync(requestId);
            _requests.Send(request);
            return response;
        }
    }

    public void Forget(string requestId)
    {
        lock (_gate)
        {
            _responses.Forget(requestId);
        }
    }
}
