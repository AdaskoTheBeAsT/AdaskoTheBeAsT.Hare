using System.Threading;

namespace AdaskoTheBeAsT.Hare.Core.Test.Threading;

internal sealed class RecordingSynchronizationContext : SynchronizationContext
{
    private int _postCount;

    public int PostCount => Volatile.Read(ref _postCount);

    public override void Post(
        SendOrPostCallback d,
        object? state)
    {
        Interlocked.Increment(ref _postCount);
        ThreadPool.QueueUserWorkItem(
            static tuple =>
            {
                var (context, callback, callbackState) = tuple;
                var previous = Current;
                SetSynchronizationContext(context);
                try
                {
                    callback(callbackState);
                }
                finally
                {
                    SetSynchronizationContext(previous);
                }
            },
            (this, d, state),
            preferLocal: false);
    }
}
