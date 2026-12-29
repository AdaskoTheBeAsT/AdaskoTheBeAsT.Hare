using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Threading;
using AdaskoTheBeAsT.Hare.Streams.Protocol;

namespace AdaskoTheBeAsT.Hare.Streams.Consuming;

/// <summary>
/// Takes chunks from the read loop and hands them to the worker of one consumer. The credit bounds it. The epoch changes
/// whenever the chunks received so far must not be handled any more.
/// </summary>
internal sealed class DeliveryQueue
{
    private readonly bool _startsActive;
    private readonly ushort _initialCredit;
    private readonly Lock _gate = new();
    private readonly AsyncSignal _signal = new();
    private readonly Queue<QueuedWork> _items = [];
    private SubscriptionLink? _link;
    private int _epoch;
    private int _credit;
    private bool _isActive;
    private bool _isClosed;

    public DeliveryQueue(
        ushort initialCredit,
        bool startsActive)
    {
        _initialCredit = initialCredit;
        _startsActive = startsActive;
    }

    public int Epoch => Volatile.Read(ref _epoch);

    public bool IsClosed => Volatile.Read(ref _isClosed);

    /// <summary>Takes work only from this link from now on.</summary>
    public void Attach(SubscriptionLink link)
    {
        lock (_gate)
        {
            _link = link;
            _credit = _initialCredit;
            _isActive = _startsActive;
            _epoch++;
        }
    }

    /// <summary>Drops everything that a lost link delivered. The next link delivers it again.</summary>
    public void Detach(SubscriptionLink link)
    {
        lock (_gate)
        {
            if (ReferenceEquals(_link, link))
            {
                _link = null;
                _epoch++;
                DropAll();
            }
        }
    }

    public void AddChunk(
        SubscriptionLink link,
        ReceivedFrame frame,
        int chunkStart)
    {
        lock (_gate)
        {
            if (!ReferenceEquals(_link, link))
            {
                return;
            }

            if (_credit == 0)
            {
                throw new HareProtocolException("The broker sent more chunks than the consumer asked for.");
            }

            _credit--;
            if (_isClosed)
            {
                return;
            }

            if (!_isActive)
            {
                ReturnCredit(count: 1);
                return;
            }

            frame.Block.Retain();
            _items.Enqueue(QueuedWork.Chunk(link, _epoch, frame, chunkStart));
        }

        _signal.Set();
    }

    /// <summary>
    /// Takes a change of the single active consumer. Chunks of a consumer that becomes inactive are dropped at once, but
    /// the worker sends the answer after the running handler finished.
    /// </summary>
    public void AddUpdate(
        SubscriptionLink link,
        uint correlationId,
        bool isActive)
    {
        lock (_gate)
        {
            if (!ReferenceEquals(_link, link) || _isClosed)
            {
                return;
            }

            if (!isActive)
            {
                _isActive = false;
                _epoch++;
                DropChunks();
            }

            _items.Enqueue(QueuedWork.Update(link, _epoch, correlationId, isActive));
        }

        _signal.Set();
    }

    public bool TryTake(out QueuedWork work)
    {
        lock (_gate)
        {
            return _items.TryDequeue(out work);
        }
    }

    /// <summary>Waits until <see cref="TryTake"/> may find something or the queue is closed.</summary>
    public ValueTask WaitAsync() => _signal.WaitAsync();

    /// <summary>Releases a chunk that the worker took and allows the broker to send the next one.</summary>
    public void Finish(QueuedWork chunk)
    {
        chunk.Frame.Block.Release();
        lock (_gate)
        {
            // Under the lock, because after a detach the id can belong to another consumer.
            if (ReferenceEquals(_link, chunk.Link))
            {
                ReturnCredit(count: 1);
            }
        }
    }

    /// <summary>
    /// Tells the broker where the consumer starts. Returns <see langword="false"/> when the consumer became inactive again
    /// in the meantime.
    /// </summary>
    public bool Activate(
        QueuedWork update,
        StreamOffset start)
    {
        lock (_gate)
        {
            if (!ReferenceEquals(_link, update.Link))
            {
                return false;
            }

            _isActive = _epoch == update.Epoch;
            _link.Connection.Frames.TryWrite(new ConsumerUpdateResponseFrame(update.CorrelationId, start));
            return _isActive;
        }
    }

    /// <summary>Drops everything and lets the worker end.</summary>
    public void Close()
    {
        lock (_gate)
        {
            Volatile.Write(ref _isClosed, value: true);
            _epoch++;
            DropAll();
        }

        _signal.Set();
    }

    private void DropAll()
    {
        while (_items.TryDequeue(out var work))
        {
            if (!work.IsUpdate)
            {
                work.Frame.Block.Release();
            }
        }
    }

    private void DropChunks()
    {
        var chunks = 0;
        for (var i = _items.Count; i > 0; i--)
        {
            var work = _items.Dequeue();
            if (work.IsUpdate)
            {
                _items.Enqueue(work);
            }
            else
            {
                work.Frame.Block.Release();
                chunks++;
            }
        }

        if (chunks > 0)
        {
            ReturnCredit(chunks);
        }
    }

    /// <summary>The broker keeps the credit of an inactive consumer for later.</summary>
    private void ReturnCredit(int count)
    {
        _credit += count;
        _link!.Connection.Frames.TryWrite(new CreditFrame(_link.Id, (ushort)count));
    }
}
