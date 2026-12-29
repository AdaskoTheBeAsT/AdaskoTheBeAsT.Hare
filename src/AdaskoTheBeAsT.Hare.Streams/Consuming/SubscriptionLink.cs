using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Streams.Connections;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Consuming;

/// <summary>One declaration of a consumer.</summary>
internal sealed class SubscriptionLink
    : EntityLink,
        ISubscriptionSink
{
    private readonly ConsumerSession _session;

    public SubscriptionLink(
        ConnectionLease lease,
        string stream,
        ConsumerSession session,
        TimeSpan closeTimeout,
        TimeProvider timeProvider)
        : base(lease, stream, closeTimeout, timeProvider)
    {
        _session = session;
    }

    public void OnChunk(
        ReceivedFrame frame,
        int chunkStart) =>
        _session.Queue.AddChunk(this, frame, chunkStart);

    public void OnConsumerUpdate(
        uint correlationId,
        bool isActive) =>
        _session.Queue.AddUpdate(this, correlationId, isActive);

    /// <summary>
    /// Answers a change of the single active consumer. The offset is stored before a consumer becomes inactive, because
    /// the next one starts there. An error ends the link, so the broker does not wait for an answer forever.
    /// </summary>
    public async Task AnswerAsync(
        QueuedWork update,
        CancellationToken cancellationToken)
    {
        if (!IsOpen)
        {
            return;
        }

        try
        {
            if (update.IsActive)
            {
                var start = await _session.GetStartAsync(Connection, cancellationToken).ConfigureAwait(false);
                if (_session.Queue.Activate(update, start))
                {
                    _session.Tracker?.Open(Connection);
                }
            }
            else
            {
                if (_session.Tracker is { } tracker)
                {
                    await tracker.FlushAsync(cancellationToken).ConfigureAwait(false);
                    tracker.Close(Connection);
                }

                Connection.Frames.TryWrite(new ConsumerUpdateResponseFrame(update.CorrelationId, offset: null));
            }
        }
        catch (Exception exception) when (exception is HareException or TimeoutException or OperationCanceledException)
        {
            End(
                exception as HareException
                ?? new HareException($"Changing the active consumer failed: {exception.Message}", exception));
        }
    }

    protected override void Register()
    {
        _session.Queue.Attach(this);
        Connection.SetSubscription(Id, this);
    }

    protected override void Unregister() => Connection.SetSubscription(Id, sink: null);

    protected override async Task DeclareAsync(CancellationToken cancellationToken)
    {
        var start = await _session.GetStartAsync(Connection, cancellationToken).ConfigureAwait(false);
        await Connection.SubscribeAsync(
                Id,
                Stream,
                start,
                _session.Credit,
                _session.GetProperties(Connection.Capabilities),
                cancellationToken)
            .ConfigureAwait(false);
        if (!_session.IsSingleActive)
        {
            _session.Tracker?.Open(Connection);
        }
    }

    protected override Task DeleteAsync(CancellationToken cancellationToken) =>
        Connection.UnsubscribeAsync(Id, cancellationToken);

    protected override void OnEnded(HareException reason)
    {
        _session.Queue.Detach(this);
        _session.Tracker?.Close(Connection);
    }
}
