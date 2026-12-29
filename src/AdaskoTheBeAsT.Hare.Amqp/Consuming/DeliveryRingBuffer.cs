using System;
using System.Numerics;

namespace AdaskoTheBeAsT.Hare.Amqp.Consuming;

/// <summary>A growable circular queue of deliveries that supports batch dequeue and returning items to the front.</summary>
internal sealed class DeliveryRingBuffer
{
    private const int MinimumCapacity = 16;

    private QueuedDelivery[] _items;
    private int _head;
    private int _tail;
    private int _count;

    public DeliveryRingBuffer(int initialCapacity = MinimumCapacity)
    {
        var capacity = Math.Max(
            MinimumCapacity,
            (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(1, initialCapacity)));
        _items = new QueuedDelivery[capacity];
    }

    public int Count => _count;

    public void Enqueue(in QueuedDelivery item)
    {
        if (_count == _items.Length)
        {
            Grow(_items.Length * 2);
        }

        _items[_tail] = item;
        _tail = (_tail + 1) & (_items.Length - 1);
        _count++;
    }

    public bool TryDequeue(out QueuedDelivery item)
    {
        if (_count == 0)
        {
            item = default;
            return false;
        }

        item = _items[_head];
        _items[_head] = default;
        _head = (_head + 1) & (_items.Length - 1);
        _count--;
        return true;
    }

    public int DequeueBatch(Span<QueuedDelivery> destination)
    {
        var toTake = Math.Min(_count, destination.Length);
        if (toTake == 0)
        {
            return 0;
        }

        var firstPart = Math.Min(toTake, _items.Length - _head);
        _items.AsSpan(_head, firstPart).CopyTo(destination);
        _items.AsSpan(_head, firstPart).Clear();
        var secondPart = toTake - firstPart;
        if (secondPart > 0)
        {
            _items.AsSpan(0, secondPart).CopyTo(destination[firstPart..]);
            _items.AsSpan(0, secondPart).Clear();
        }

        _head = (_head + toTake) & (_items.Length - 1);
        _count -= toTake;
        return toTake;
    }

    public void PushFront(in QueuedDelivery item)
    {
        if (_count == _items.Length)
        {
            Grow(_items.Length * 2);
        }

        _head = (_head - 1) & (_items.Length - 1);
        _items[_head] = item;
        _count++;
    }

    public void Drop(ConsumerLink link)
    {
        if (_count == 0)
        {
            return;
        }

        var mask = _items.Length - 1;
        var kept = 0;
        var write = _head;
        for (var i = 0; i < _count; i++)
        {
            var read = (_head + i) & mask;
            var delivery = _items[read];
            _items[read] = default;
            if (ReferenceEquals(delivery.Link, link))
            {
                delivery.Message.Block.Release();
            }
            else
            {
                _items[write] = delivery;
                write = (write + 1) & mask;
                kept++;
            }
        }

        _tail = write;
        _count = kept;
    }

    public QueuedDelivery[] DrainAll()
    {
        if (_count == 0)
        {
            return [];
        }

        var result = new QueuedDelivery[_count];
        DequeueBatch(result);
        return result;
    }

    private void Grow(int newCapacity)
    {
        var next = new QueuedDelivery[newCapacity];
        if (_count > 0)
        {
            var firstPart = Math.Min(_count, _items.Length - _head);
            Array.Copy(_items, _head, next, 0, firstPart);
            var secondPart = _count - firstPart;
            if (secondPart > 0)
            {
                Array.Copy(_items, 0, next, firstPart, secondPart);
            }
        }

        _items = next;
        _head = 0;
        _tail = _count;
    }
}
