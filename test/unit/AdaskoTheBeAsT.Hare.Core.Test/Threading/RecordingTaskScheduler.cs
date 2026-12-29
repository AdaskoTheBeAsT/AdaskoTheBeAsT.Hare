using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Hare.Core.Test.Threading;

internal sealed class RecordingTaskScheduler : TaskScheduler
{
    private int _queueCount;

    public int QueueCount => Volatile.Read(ref _queueCount);

    protected override IEnumerable<Task>? GetScheduledTasks() => null;

    protected override void QueueTask(Task task)
    {
        Interlocked.Increment(ref _queueCount);
        ThreadPool.QueueUserWorkItem(
            static state =>
            {
                var (scheduler, scheduled) = state;
                scheduler.TryExecuteTask(scheduled);
            },
            (this, task),
            preferLocal: false);
    }

    protected override bool TryExecuteTaskInline(
        Task task,
        bool taskWasPreviouslyQueued) =>
        false;
}
