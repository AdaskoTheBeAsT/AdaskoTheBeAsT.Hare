using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.Amqp.Rpc;

/// <summary>One supervised sender + direct reply-to receiver link pair sharing a single AMQP 1.0 session.</summary>
internal sealed class RequesterLinkPair : ISupervisedConnection
{
    private readonly Lock _gate = new();
    private readonly DirectReplySenderLink _sender;
    private readonly DirectReplyReceiverLink _receiver;

    private RequesterLinkPair(AmqpRequesterOptions options)
    {
        _receiver = new DirectReplyReceiverLink(options.ReplyToAddress, options.Credit);
        _sender = new DirectReplySenderLink(options.Address, _receiver.FailPending);
    }

    public string ReplyToAddress =>
        _receiver.ReplyToAddress ?? throw new InvalidOperationException("The reply-to link is not attached.");

    public bool IsOpen => _sender.IsOpen && _receiver.IsOpen;

    public Task Completion => _receiver.Completion;

    public static async Task<RequesterLinkPair> AttachAsync(
        AmqpConnection connection,
        AmqpRequesterOptions options,
        CancellationToken cancellationToken)
    {
        var pair = new RequesterLinkPair(options);
        await connection.Engine.OpenSessionAsync(pair._gate, [pair._sender, pair._receiver], cancellationToken)
            .ConfigureAwait(false);
        return pair;
    }

    public Task<AmqpMessage> SendAsync(
        AmqpValue correlationId,
        OutboundMessage request)
    {
        lock (_gate)
        {
            if (_receiver.CloseReason is { } receiverReason)
            {
                return Task.FromException<AmqpMessage>(receiverReason);
            }

            if (_sender.CloseReason is { } senderReason)
            {
                return Task.FromException<AmqpMessage>(senderReason);
            }

            var response = _receiver.ExpectAsync(correlationId);
            try
            {
                _sender.Send(correlationId, request);
            }
            catch
            {
                _receiver.Forget(correlationId);
                throw;
            }

            return response;
        }
    }

    public void Forget(AmqpValue correlationId)
    {
        lock (_gate)
        {
            _receiver.Forget(correlationId);
        }
    }

    public async ValueTask DisposeAsync() => await _receiver.Session.CloseAsync().ConfigureAwait(false);
}
