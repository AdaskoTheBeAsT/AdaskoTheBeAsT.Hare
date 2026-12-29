using System.Runtime.InteropServices;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;

namespace AdaskoTheBeAsT.Hare.Amqp.Consuming;

/// <summary>Holds a contiguous range of auto-accepted deliveries waiting to be sent in one disposition frame.</summary>
[StructLayout(LayoutKind.Auto)]
internal struct PendingAccepts
{
    private ConsumerLink? _link;
    private uint _first;
    private uint _last;
    private int _count;

    public void Accumulate(
        ConsumerLink link,
        uint deliveryId,
        int maxBatch)
    {
        if (_count > 0)
        {
            if (ReferenceEquals(_link, link)
                && deliveryId == unchecked(_last + 1))
            {
                _last = deliveryId;
                _count++;
                if (_count >= maxBatch)
                {
                    Flush();
                }

                return;
            }

            Flush();
        }

        _link = link;
        _first = deliveryId;
        _last = deliveryId;
        _count = 1;
        if (maxBatch <= 1)
        {
            Flush();
        }
    }

    public void Flush()
    {
        if (_count == 0)
        {
            return;
        }

        var link = _link!;
        var first = _first;
        var last = _last;
        var count = _count;
        _link = null;
        _count = 0;
        link.SettleRange(first, last, count, SettleAction.Accept);
    }
}
