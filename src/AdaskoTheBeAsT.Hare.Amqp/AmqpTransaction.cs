using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Engine;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Transactions;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>
/// An AMQP 1.0 local transaction bound to one connection. Publish messages and retire received deliveries within the
/// transaction, then call <see cref="CommitAsync"/> or <see cref="RollbackAsync"/>. Disposing an uncommitted
/// transaction rolls it back.
/// </summary>
public sealed class AmqpTransaction : IAsyncDisposable
{
    private readonly TransactionCoordinatorChannel _coordinator;
    private readonly byte[] _id;
    private readonly Lock _gate = new();
    private readonly List<RetiredDelivery> _retired = [];
    private int _dischargeState;
    private volatile bool _isCompleted;

    internal AmqpTransaction(
        TransactionCoordinatorChannel coordinator,
        byte[] id)
    {
        _coordinator = coordinator;
        _id = id;
    }

    /// <summary>Gets the broker-assigned AMQP 1.0 transaction identifier (<c>txn-id</c>).</summary>
    public ReadOnlyMemory<byte> Id => _id;

    /// <summary>Gets a value indicating whether this transaction has been committed, rolled back, or disposed.</summary>
    public bool IsCompleted => _isCompleted;

    internal ConnectionEngine Engine => _coordinator.Engine;

    internal byte[] IdBytes => _id;

    /// <summary>Publishes a message with an opaque body inside this transaction.</summary>
    public ValueTask PublishAsync(
        AmqpPublisher publisher,
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(publisher);
        return publisher.PublishAsync(body, this, cancellationToken);
    }

    /// <summary>Publishes a message with properties inside this transaction.</summary>
    public ValueTask PublishAsync(
        AmqpPublisher publisher,
        AmqpMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(publisher);
        return publisher.PublishAsync(message, this, cancellationToken);
    }

    /// <summary>Publishes a batch of opaque bodies inside this transaction.</summary>
    public ValueTask PublishBatchAsync(
        AmqpPublisher publisher,
        IReadOnlyList<ReadOnlyMemory<byte>> bodies,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(publisher);
        return publisher.PublishBatchAsync(bodies, this, cancellationToken);
    }

    /// <summary>Publishes a batch of messages inside this transaction.</summary>
    public ValueTask PublishBatchAsync(
        AmqpPublisher publisher,
        IReadOnlyList<AmqpMessage> messages,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(publisher);
        return publisher.PublishBatchAsync(messages, this, cancellationToken);
    }

    /// <summary>Retires a received delivery as accepted inside this transaction.</summary>
    public void Accept(AmqpDelivery delivery)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        delivery.Accept(this);
    }

    /// <summary>Retires a received delivery as discarded inside this transaction.</summary>
    public void Discard(
        AmqpDelivery delivery,
        AmqpMap? annotations = null)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        delivery.Discard(this, annotations);
    }

    /// <summary>Retires a received delivery as requeued inside this transaction.</summary>
    public void Requeue(
        AmqpDelivery delivery,
        AmqpMap? annotations = null)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        delivery.Requeue(this, annotations);
    }

    /// <summary>Commits the transaction (<c>discharge(fail=false)</c>).</summary>
    public async Task CommitAsync(CancellationToken cancellationToken = default)
    {
        BeginDischarge();
        try
        {
            await _coordinator.DischargeAsync(_id, fail: false, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            _isCompleted = true;
            RevertRetired();
            throw;
        }

        _isCompleted = true;
        CompleteRetired();
    }

    /// <summary>Rolls back the transaction (<c>discharge(fail=true)</c>).</summary>
    public async Task RollbackAsync(CancellationToken cancellationToken = default)
    {
        BeginDischarge();
        try
        {
            await _coordinator.DischargeAsync(_id, fail: true, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _isCompleted = true;
            RevertRetired();
        }
    }

    /// <summary>Rolls back the transaction if it has not been committed or rolled back yet.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.CompareExchange(ref _dischargeState, 1, 0) != 0)
        {
            return;
        }

        try
        {
            if (_coordinator.Engine.Frames.IsOpen)
            {
                var context = _coordinator.Engine.Context;
                using var timeout = new CancellationTokenSource(context.Options.CloseTimeout, context.TimeProvider);
                await _coordinator.DischargeAsync(_id, fail: true, timeout.Token)
                    .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
        finally
        {
            _isCompleted = true;
            RevertRetired();
        }
    }

    internal void EnsureActive()
    {
        if (_isCompleted || Volatile.Read(ref _dischargeState) != 0)
        {
            throw new InvalidOperationException("The transaction has already been completed.");
        }

        if (!_coordinator.Engine.Frames.IsOpen)
        {
            throw _coordinator.Engine.Frames.CreateClosedException();
        }
    }

    internal void RegisterRetired(in RetiredDelivery retired)
    {
        lock (_gate)
        {
            _retired.Add(retired);
        }
    }

    private void BeginDischarge()
    {
        if (Interlocked.CompareExchange(ref _dischargeState, 1, 0) != 0)
        {
            throw new InvalidOperationException("The transaction has already been completed.");
        }
    }

    private void CompleteRetired()
    {
        RetiredDelivery[] items;
        lock (_gate)
        {
            items = [.. _retired];
            _retired.Clear();
        }

        foreach (var item in items)
        {
            item.Delivery.CompleteTransactionalSettlement();
            item.Link.CompleteTransactionalSettlement(item.DeliveryId, item.Action, item.Annotations);
        }
    }

    private void RevertRetired()
    {
        RetiredDelivery[] items;
        lock (_gate)
        {
            items = [.. _retired];
            _retired.Clear();
        }

        foreach (var item in items)
        {
            item.Link.RevertTransactionalSettlement(item.DeliveryId);
            item.Delivery.RevertTransactionalSettlement();
        }
    }
}
