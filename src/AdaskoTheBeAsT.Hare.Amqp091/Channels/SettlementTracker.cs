using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using AdaskoTheBeAsT.Hare.Core;

namespace AdaskoTheBeAsT.Hare.Amqp091.Channels;

/// <summary>
/// Knows which deliveries of a channel are not settled. The broker closes a channel that settles a delivery twice, so
/// a second attempt has to fail here. The channel serializes access.
/// </summary>
internal sealed class SettlementTracker
{
    private readonly HashSet<ulong> _outstanding = [];
    private List<ulong>? _settledInTransaction;
    private int _recoveries;

    /// <summary>
    /// Gets a value indicating whether the broker was asked to deliver everything again. What arrives before its
    /// answer is back in the queue already.
    /// </summary>
    public bool IsRecovering => _recoveries > 0;

    public int Count => _outstanding.Count;

    public void Track(ulong deliveryTag)
    {
        if (!_outstanding.Add(deliveryTag))
        {
            throw new HareProtocolException("The broker used the number of an unsettled delivery again.");
        }
    }

    public bool IsOutstanding(ulong deliveryTag) => _outstanding.Contains(deliveryTag);

    /// <summary>Settles one delivery. Returns <see langword="false"/> when it is not waiting.</summary>
    public bool TrySettle(ulong deliveryTag)
    {
        if (!_outstanding.Remove(deliveryTag))
        {
            return false;
        }

        _settledInTransaction?.Add(deliveryTag);
        return true;
    }

    /// <summary>Settles a delivery, or all up to it, and throws when it is not waiting.</summary>
    public void Settle(
        ulong deliveryTag,
        bool multiple)
    {
        if (multiple && deliveryTag == 0)
        {
            SettleThrough(ulong.MaxValue);
            return;
        }

        if (!TrySettle(deliveryTag))
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Delivery {deliveryTag} was settled before, or this channel did not receive it for acknowledgement."));
        }

        if (multiple)
        {
            SettleThrough(deliveryTag);
        }
    }

    public void BeginTransaction() => _settledInTransaction ??= [];

    public void CommitTransaction() => _settledInTransaction?.Clear();

    /// <summary>The broker forgets the settlements of a transaction that is rolled back.</summary>
    public void RollbackTransaction()
    {
        if (_settledInTransaction is not null)
        {
            _outstanding.UnionWith(_settledInTransaction);
            _settledInTransaction.Clear();
        }
    }

    public void BeginRecovery()
    {
        _outstanding.Clear();
        _settledInTransaction?.Clear();
        _recoveries++;
    }

    public void EndRecovery() => _recoveries--;

    [SuppressMessage(
        "Minor Code Smell",
        "S3267:Loops should be simplified with LINQ expressions",
        Justification = "LINQ allocates, and this runs per acknowledgement.")]
    private void SettleThrough(ulong deliveryTag)
    {
        // Removing from a HashSet while enumerating it is allowed.
        foreach (var candidate in _outstanding)
        {
            if (candidate <= deliveryTag)
            {
                TrySettle(candidate);
            }
        }
    }
}
