using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp.Management;

/// <summary>Receives management answers and matches them to the requests by their number.</summary>
internal sealed class ResponseLink : ReceiverLink
{
    private const int Credit = 100;

    private readonly Dictionary<string, TaskCompletionSource<ManagementResponse>> _requests =
        [with(StringComparer.Ordinal)];

    public ResponseLink()
        : base(ManagementNode.CreateLink(isReceiver: true), Credit)
    {
    }

    /// <summary>Waits for the answer to a request. The caller holds the gate.</summary>
    public Task<ManagementResponse> ExpectAsync(string requestId)
    {
        var request = new TaskCompletionSource<ManagementResponse>(TaskCreationOptions.RunContinuationsAsynchronously);
        _requests.Add(requestId, request);
        return request.Task;
    }

    /// <summary>Ignores the answer to a request from now on. The caller holds the gate.</summary>
    public void Forget(string requestId) => _requests.Remove(requestId);

    protected override void OnMessage(in ReceivedMessage message)
    {
        try
        {
            var view = AmqpMessageView.Parse(message.Encoded);
            var properties = view.GetProperties();
            if (properties is null
                || !properties.CorrelationId.TryGetString(out var requestId))
            {
                throw new HareProtocolException("The broker sent a management answer without a correlation-id.");
            }

            if (!int.TryParse(properties.Subject, NumberStyles.None, CultureInfo.InvariantCulture, out var status))
            {
                throw new HareProtocolException("The broker sent a management answer without a status code.");
            }

            // The answer to a request that timed out has no entry any more.
            if (_requests.Remove(requestId, out var request))
            {
                request.TrySetResult(new ManagementResponse(status, view.ValueBody));
            }
        }
        finally
        {
            message.Block.Release();
        }

        CompleteOne();
    }

    protected override void OnClosed(HareException reason)
    {
        base.OnClosed(reason);
        foreach (var request in _requests.Values)
        {
            request.TrySetException(reason);

            // The caller may have stopped waiting. Reading the exception keeps it from being reported as unobserved.
            _ = request.Task.Exception;
        }

        _requests.Clear();
    }
}
