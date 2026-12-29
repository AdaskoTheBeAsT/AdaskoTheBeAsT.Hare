using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.TestKit;

namespace AdaskoTheBeAsT.Hare.Amqp.IntegrationTest;

/// <summary>A handler that remembers the text of every message.</summary>
internal sealed class MessageCollector
{
    private readonly ConcurrentQueue<string> _texts = new();

    public IReadOnlyCollection<string> Texts => _texts;

    public ValueTask HandleAsync(
        AmqpDelivery delivery,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Add(delivery);
        return ValueTask.CompletedTask;
    }

    public void Add(AmqpDelivery delivery) => _texts.Enqueue(Encoding.UTF8.GetString(delivery.Body.Span));

    public Task WaitForAsync(int count) =>
        Eventually.TrueAsync(
            () => _texts.Count >= count,
            string.Create(CultureInfo.InvariantCulture, $"{count} messages arrived"),
            TimeSpan.FromSeconds(30));

    public Task WaitForAllAsync(IEnumerable<string> expected) =>
        Eventually.TrueAsync(
            () => !expected.Except(_texts, StringComparer.Ordinal).Any(),
            "all messages arrived",
            TimeSpan.FromSeconds(60));
}
