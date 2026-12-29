using System;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Resilience;

namespace AdaskoTheBeAsT.Hare.Amqp.Publishing;

/// <summary>The link of a publisher on one connection.</summary>
internal sealed class PublisherLink
    : SenderLink,
        ISupervisedConnection
{
    private readonly PublishPipeline _pipeline;

    public PublisherLink(
        PublishPipeline pipeline,
        AmqpAddress? address)
        : base(
            new LinkDefinition
            {
                Name = $"publisher-{Guid.NewGuid():N}",
                IsReceiver = false,
                TargetAddress = address?.ToString(),
            })
    {
        _pipeline = pipeline;
    }

    public override void OnDisposition(DispositionPerformative disposition) => _pipeline.OnOutcome(disposition);

    public async ValueTask DisposeAsync() => await Session.CloseAsync().ConfigureAwait(false);

    protected override HareException? OnAttached(AttachPerformative attach)
    {
        var refusal = base.OnAttached(attach);
        _pipeline.Attach(this);
        return refusal;
    }

    protected override void SendWaiting() => _pipeline.SendWaiting();

    protected override void OnClosed(HareException reason) => _pipeline.Detach(this, reason);
}
