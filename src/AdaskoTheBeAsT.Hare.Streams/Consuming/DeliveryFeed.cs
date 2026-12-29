using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Consuming;

/// <summary>Turns the queued chunks into single messages for the worker. Only the worker uses it.</summary>
internal sealed class DeliveryFeed
{
    private readonly DeliveryQueue _queue;
    private readonly ConsumerPosition _position;
    private readonly OffsetTracker? _tracker;
    private readonly StreamDelivery _delivery;
    private readonly ChunkReader _reader;
    private QueuedWork _chunk;
    private bool _hasChunk;

    public DeliveryFeed(
        ConsumerSession session,
        StreamDelivery delivery,
        ChunkReader reader)
    {
        _queue = session.Queue;
        _position = session.Position;
        _tracker = session.Tracker;
        _delivery = delivery;
        _reader = reader;
    }

    /// <summary>Gets the change that belongs to <see cref="FeedStep.Update"/>.</summary>
    public QueuedWork Update { get; private set; }

    /// <summary>Gets the link that delivered the last chunk.</summary>
    public SubscriptionLink? LastLink => _chunk.Link;

    /// <summary>
    /// Finds the next step. For a message, the delivery has its data afterwards. A damaged chunk is given up before the
    /// exception leaves this method.
    /// </summary>
    public FeedStep Advance()
    {
        while (true)
        {
            if (_hasChunk && TryMoveToMessage())
            {
                return FeedStep.Message;
            }

            if (!_queue.TryTake(out var work))
            {
                return _queue.IsClosed ? FeedStep.End : FeedStep.Wait;
            }

            if (work.IsUpdate)
            {
                Update = work;
                return FeedStep.Update;
            }

            Open(work);
        }
    }

    /// <summary>Marks the message of the last step as handled.</summary>
    public void Complete()
    {
        _position.AdvanceTo(_delivery.Offset + 1);
        _tracker?.OnHandled(_delivery.Offset);
    }

    /// <summary>Gives up the current chunk, if there is one.</summary>
    public void CloseChunk()
    {
        if (_hasChunk)
        {
            _hasChunk = false;
            _reader.Close();
            _queue.Finish(_chunk);
        }
    }

    private void Open(QueuedWork work)
    {
        _chunk = work;
        _hasChunk = true;
        try
        {
            _reader.Open(work.Frame.Memory[work.ChunkStart..]);
        }
        catch
        {
            CloseChunk();
            throw;
        }
    }

    private bool TryMoveToMessage()
    {
        try
        {
            while (_queue.Epoch == _chunk.Epoch)
            {
                if (!_reader.MoveNext())
                {
                    _position.AdvanceTo(_reader.EndOffset);
                    break;
                }

                // A chunk can start before the requested offset, and it comes again after a reconnect.
                if (!_position.IsHandled(_reader.Offset))
                {
                    _delivery.Set(_reader.Offset, _reader.Timestamp, _reader.Message);
                    return true;
                }
            }
        }
        catch
        {
            CloseChunk();
            throw;
        }

        CloseChunk();
        return false;
    }
}
