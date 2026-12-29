using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp.Transactions;

/// <summary>AMQP 1.0 transaction coordinator control link (<c>amqp:coordinator:list</c>).</summary>
internal sealed class TransactionCoordinatorLink : SenderLink
{
    public const string LocalTransactionsCapability = "amqp:local-transactions";

    private readonly Queue<(OutboundMessage Message, TaskCompletionSource<DispositionPerformative> Completion)>
        _waiting =
            new();

    private readonly Dictionary<uint, TaskCompletionSource<DispositionPerformative>> _inFlight = [];
    private long _offset;

    public TransactionCoordinatorLink()
        : base(
            new LinkDefinition
            {
                Name = $"txn-coordinator-{Guid.NewGuid():N}",
                IsReceiver = false,
                IsPreSettled = false,
                TargetIsCoordinator = true,
                TargetCapabilities = [LocalTransactionsCapability],
            })
    {
    }

    public Task<DispositionPerformative> SendCommandAsync(OutboundMessage command)
    {
        if (CloseReason is { } reason)
        {
            return Task.FromException<DispositionPerformative>(reason);
        }

        var completion = new TaskCompletionSource<DispositionPerformative>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        _waiting.Enqueue((command, completion));
        SendWaiting();
        return completion.Task;
    }

    public override void OnDisposition(DispositionPerformative disposition)
    {
        var end = unchecked(disposition.Last + 1);
        for (var id = disposition.First; SerialNumber.Distance(end, id) > 0; id = unchecked(id + 1))
        {
            if (_inFlight.Remove(id, out var completion))
            {
                completion.TrySetResult(disposition);
            }
        }
    }

    protected override void SendWaiting()
    {
        while (_waiting.TryPeek(out var item))
        {
            var isStart = _offset == 0;
            var deliveryId = NextDeliveryId;
            if (!TrySend(item.Message, ref _offset))
            {
                if (isStart && _offset > 0)
                {
                    _inFlight[deliveryId] = item.Completion;
                }

                return;
            }

            if (isStart)
            {
                _inFlight[deliveryId] = item.Completion;
            }

            _waiting.Dequeue();
            _offset = 0;
        }
    }

    protected override void OnClosed(HareException reason)
    {
        while (_waiting.TryDequeue(out var waiting))
        {
            waiting.Completion.TrySetException(reason);
            _ = waiting.Completion.Task.Exception;
        }

        foreach (var completion in _inFlight.Values)
        {
            completion.TrySetException(reason);
            _ = completion.Task.Exception;
        }

        _inFlight.Clear();
    }
}
