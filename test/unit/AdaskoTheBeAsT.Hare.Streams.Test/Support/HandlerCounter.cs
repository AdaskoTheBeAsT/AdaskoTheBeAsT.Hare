using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Streams.Test.Support;

/// <summary>Handlers that count the messages and do not allocate.</summary>
internal sealed class HandlerCounter
{
    private int _count;

    public int Count => Volatile.Read(ref _count);

    public ValueTask HandleAsync(
        StreamDelivery delivery,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (delivery.Body.IsEmpty)
        {
            throw new InvalidOperationException("The body is lost.");
        }

        Interlocked.Increment(ref _count);
        return ValueTask.CompletedTask;
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask HandleAsynchronouslyAsync(
        StreamDelivery delivery,
        CancellationToken cancellationToken)
    {
        await Task.Yield();
        await HandleAsync(delivery, cancellationToken);
    }
}
