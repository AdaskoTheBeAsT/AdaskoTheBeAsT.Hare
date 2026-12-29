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
    private const uint UnsettledStateDurability = 2;
    private const string NeverExpiryPolicy = "never";

    private readonly PublishPipeline _pipeline;

    public PublisherLink(
        PublishPipeline pipeline,
        AmqpAddress? address,
        string linkName,
        bool linkRecovery,
        int maxFrameSize)
        : base(CreateDefinition(pipeline, address, linkName, linkRecovery, maxFrameSize))
    {
        _pipeline = pipeline;
    }

    public override void OnDisposition(DispositionPerformative disposition) => _pipeline.OnOutcome(disposition);

    public async ValueTask DisposeAsync() => await Session.CloseAsync().ConfigureAwait(false);

    protected override HareException? OnAttached(AttachPerformative attach)
    {
        var refusal = base.OnAttached(attach);
        _pipeline.Attach(this, attach);
        return refusal;
    }

    protected override void SendWaiting() => _pipeline.SendWaiting();

    protected override void OnClosed(HareException reason) => _pipeline.Detach(this, reason);

    private static LinkDefinition CreateDefinition(
        PublishPipeline pipeline,
        AmqpAddress? address,
        string linkName,
        bool linkRecovery,
        int maxFrameSize)
    {
        if (!linkRecovery)
        {
            return new LinkDefinition
            {
                Name = linkName,
                IsReceiver = false,
                TargetAddress = address?.ToString(),
            };
        }

        var unsettled = pipeline.BuildAttachUnsettled(maxFrameSize, out var incomplete);
        return new LinkDefinition
        {
            Name = linkName,
            IsReceiver = false,
            TargetAddress = address?.ToString(),
            TargetDurability = UnsettledStateDurability,
            TargetExpiryPolicy = NeverExpiryPolicy,
            Unsettled = unsettled,
            IncompleteUnsettled = incomplete,
        };
    }
}
