using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Rpc;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>
/// Consumes RPC requests from a queue and publishes correlated replies to each request's <c>reply-to</c> address
/// through an anonymous terminus.
/// </summary>
public sealed class AmqpResponder : IAsyncDisposable
{
    private readonly IConnectionSource _owner;
    private readonly AmqpRequestHandler _handler;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "DisposeCoreAsync disposes it.")]
    private readonly AmqpPublisher _publisher;

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "DisposeCoreAsync disposes it.")]
    private readonly AmqpConsumer _consumer;

    private readonly Lock _gate = new();
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Task? _disposal;

    internal AmqpResponder(
        IConnectionSource owner,
        AmqpResponderOptions options,
        AmqpRequestHandler handler)
    {
        _owner = owner;
        _handler = handler;
        Queue = options.Queue;
        _publisher = new AmqpPublisher(owner, new AmqpPublisherOptions());
        _consumer = new AmqpConsumer(
            owner,
            new AmqpConsumerOptions(options.Queue)
            {
                Credit = options.Credit,
                Concurrency = options.Concurrency,
                OnHandlerError = options.OnHandlerError,
            },
            HandleRequestAsync);
    }

    /// <summary>Gets the request queue name.</summary>
    public string Queue { get; }

    /// <summary>Gets a task that finishes, without an error, when the responder is closed.</summary>
    public Task Completion => _completion.Task;

    /// <summary>Gets why the responder is closed, or <see langword="null"/> while it is open.</summary>
    public HareException? CloseReason { get; private set; }

    /// <summary>Stops consuming requests, waits for running handlers to send replies, and closes the responder.</summary>
    public ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            _disposal ??= Task.Run(DisposeCoreAsync, CancellationToken.None);
            return new ValueTask(_disposal);
        }
    }

    internal async Task StartAsync(CancellationToken cancellationToken)
    {
        await _publisher.StartAsync(cancellationToken).ConfigureAwait(false);
        await _consumer.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask HandleRequestAsync(
        AmqpDelivery delivery,
        CancellationToken cancellationToken)
    {
        var properties = delivery.Message.GetProperties();
        var replyTo = properties?.ReplyTo;
        var correlationId = default(AmqpValue);
        if (properties is not null)
        {
            correlationId = !properties.CorrelationId.IsNull ? properties.CorrelationId : properties.MessageId;
        }

        var reply = await _handler(delivery, cancellationToken).ConfigureAwait(false);
        if (reply is null)
        {
            return;
        }

        var targetAddress = reply.Properties?.To ?? replyTo;
        if (string.IsNullOrEmpty(targetAddress))
        {
            throw new InvalidOperationException(
                "Cannot send a reply because neither the request's reply-to nor the reply's To property is set.");
        }

        var prepared = DirectReplyNode.PrepareReply(reply, targetAddress, correlationId);
        await _publisher.PublishAsync(prepared, cancellationToken).ConfigureAwait(false);
    }

    private async Task DisposeCoreAsync()
    {
        await _consumer.DisposeAsync().ConfigureAwait(false);
        await _publisher.DisposeAsync().ConfigureAwait(false);
        CloseReason = new ConnectionClosedException("The responder was closed.")
        {
            IsClientInitiated = true,
        };
        _owner.Forget(this);
        _completion.TrySetResult();
    }
}
