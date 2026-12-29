using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.TestKit;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>A handler that remembers what it got, as "offset:text".</summary>
internal sealed class HandlerLog
{
    private readonly ConcurrentQueue<string> _items = new();

    public IReadOnlyCollection<string> Items => _items;

    public ValueTask HandleAsync(
        StreamDelivery delivery,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        _items.Enqueue(
            string.Create(
                CultureInfo.InvariantCulture,
                $"{delivery.Offset}:{Encoding.UTF8.GetString(delivery.Body.Span)}"));
        return ValueTask.CompletedTask;
    }

    /// <summary>Waits for as many messages as expected and compares them.</summary>
    public async Task<string[]> WaitAsync(int count)
    {
        await Eventually.TrueAsync(
            () => _items.Count >= count,
            string.Create(CultureInfo.InvariantCulture, $"the handler got {count} messages"));
        return _items.ToArray();
    }
}
