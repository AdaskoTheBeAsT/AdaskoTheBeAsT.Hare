using System;
using System.Collections.Generic;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp.Management;

/// <summary>Sends management requests.</summary>
internal sealed class RequestLink : SenderLink
{
    private readonly Queue<OutboundMessage> _waiting = new();
    private long _offset;

    public RequestLink()
        : base(ManagementNode.CreateLink(isReceiver: false))
    {
    }

    /// <summary>Sends the request now, or later when the broker gives credit. The caller holds the gate.</summary>
    public void Send(OutboundMessage request)
    {
        if (MaxMessageSize > 0
            && (ulong)request.Length > MaxMessageSize)
        {
            throw new ArgumentException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The request has {request.Length} bytes. The broker accepts at most {MaxMessageSize}."));
        }

        _waiting.Enqueue(request);
        SendWaiting();
    }

    protected override void SendWaiting()
    {
        while (_waiting.TryPeek(out var request)
               && TrySend(request, ref _offset))
        {
            _waiting.Dequeue();
            _offset = 0;
        }
    }

    protected override void OnClosed(HareException reason) => _waiting.Clear();
}
