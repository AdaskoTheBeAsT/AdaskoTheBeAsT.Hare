using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Streams.Connections;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Publishing;

/// <summary>One declaration of a producer.</summary>
internal sealed class PublisherLink
    : EntityLink,
        IPublisherSink
{
    private readonly string? _name;
    private readonly PublishPipeline _pipeline;

    public PublisherLink(
        ConnectionLease lease,
        string stream,
        string? name,
        PublishPipeline pipeline,
        TimeSpan closeTimeout,
        TimeProvider timeProvider)
        : base(lease, stream, closeTimeout, timeProvider)
    {
        _name = name;
        _pipeline = pipeline;
    }

    public void OnConfirmed(ReadOnlySpan<byte> publishingIds) => _pipeline.OnConfirmed(publishingIds);

    public void OnRejected(
        ulong publishingId,
        StreamResponseCode code) =>
        _pipeline.OnRejected(this, publishingId, code);

    protected override void Register() => Connection.SetPublisher(Id, this);

    protected override void Unregister() => Connection.SetPublisher(Id, sink: null);

    protected override Task DeclareAsync(CancellationToken cancellationToken) =>
        Connection.DeclarePublisherAsync(Id, _name, Stream, cancellationToken);

    protected override Task DeleteAsync(CancellationToken cancellationToken) =>
        Connection.DeletePublisherAsync(Id, cancellationToken);

    protected override void OnEnded(HareException reason) => _pipeline.Deactivate(this, reason);
}
