using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.TestKit;

namespace AdaskoTheBeAsT.Hare.Streams.IntegrationTest;

/// <summary>A handler that remembers what it got.</summary>
internal sealed class MessageCollector
{
    private readonly Lock _gate = new();
    private readonly List<CollectedMessage> _messages = [];

    public CollectedMessage[] Messages
    {
        get
        {
            lock (_gate)
            {
                return [.. _messages];
            }
        }
    }

    public string[] Texts => [.. Messages.Select(message => message.Text)];

    public int Count
    {
        get
        {
            lock (_gate)
            {
                return _messages.Count;
            }
        }
    }

    public ValueTask HandleAsync(
        StreamDelivery delivery,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Add(delivery);
        return ValueTask.CompletedTask;
    }

    public void Add(StreamDelivery delivery)
    {
        var message = new CollectedMessage(
            delivery.Stream,
            delivery.Offset,
            delivery.Timestamp,
            Encoding.UTF8.GetString(delivery.Body.Span));
        lock (_gate)
        {
            _messages.Add(message);
        }
    }

    public Task WaitForAsync(
        int count,
        TimeSpan? timeout = null) =>
        Eventually.TrueAsync(
            () => Count >= count,
            string.Create(CultureInfo.InvariantCulture, $"{count} messages arrived"),
            timeout ?? TimeSpan.FromSeconds(30));
}
