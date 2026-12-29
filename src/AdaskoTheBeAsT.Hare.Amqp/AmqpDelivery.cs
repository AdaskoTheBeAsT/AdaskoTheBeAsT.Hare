using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using AdaskoTheBeAsT.Hare.Amqp.Consuming;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Amqp.Transactions;
using AdaskoTheBeAsT.Hare.Core.Messages;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>
/// A received message. The content is valid only until the handler returns. The object is reused for the next message,
/// except with <see cref="AmqpSettleMode.Manual"/>, where it can be settled later.
/// </summary>
public sealed class AmqpDelivery
{
    private const int Unsettled = 0;
    private const int Settled = 1;
    private const int TransactionPending = 2;

    private readonly bool _isPreSettled;
    private ConsumerLink? _link;
    private AmqpMessageView _message;
    private uint _deliveryId;
    private bool _isContentValid;
    private int _state = Settled;

    internal AmqpDelivery(bool isPreSettled)
    {
        _isPreSettled = isPreSettled;
    }

    /// <summary>Gets the body of a message with opaque bytes. It is not copied.</summary>
    public ReadOnlyMemory<byte> Body =>
        _isContentValid
            ? _message.Body
            : throw new InvalidOperationException("The content of a message is valid only until its handler returns.");

    /// <summary>Gets all sections of the message.</summary>
    public AmqpMessageView Message =>
        _isContentValid
            ? _message
            : throw new InvalidOperationException("The content of a message is valid only until its handler returns.");

    /// <summary>Gets the position in the stream, or <see langword="null"/> when the source is not a stream.</summary>
    public long? StreamOffset
    {
        get
        {
            if (!_isContentValid)
            {
                throw new InvalidOperationException(
                    "The content of a message is valid only until its handler returns.");
            }

            if (_message.TryGetMessageAnnotation("x-stream-offset"u8, out var value)
                && value.TryGetInt64(out var offset))
            {
                return offset;
            }

            return null;
        }
    }

    /// <summary>Gets a value indicating whether the broker knows, or will know, what happened to the message.</summary>
    public bool IsSettled => _isPreSettled || Volatile.Read(ref _state) == Settled;

    /// <summary>
    /// Gets a value indicating whether the broker took the unsettled message back, because the consumer timeout
    /// passed. The decision has no effect then, but the consumer gets no more messages before it is made.
    /// </summary>
    public bool IsTimedOut => !IsSettled && _link!.IsTimedOut(_deliveryId);

    /// <summary>
    /// Tells the broker that the message was processed. When the connection was lost before, this has no effect, and
    /// the broker delivers the message again.
    /// </summary>
    public void Accept() => Settle(SettleAction.Accept, annotations: null);

    /// <summary>Retires the message as accepted inside <paramref name="transaction"/>.</summary>
    public void Accept(AmqpTransaction transaction) =>
        RetireInTransaction(transaction, SettleAction.Accept, annotations: null);

    /// <summary>Dead-letters the message, or drops it when the queue has no dead letter exchange.</summary>
    /// <param name="annotations">Annotations to add. The names must start with <c>x-</c>. Only quorum queues keep them.</param>
    public void Discard(AmqpMap? annotations = null) => Settle(SettleAction.Discard, annotations);

    /// <summary>Retires the message as discarded inside <paramref name="transaction"/>.</summary>
    public void Discard(
        AmqpTransaction transaction,
        AmqpMap? annotations = null) =>
        RetireInTransaction(transaction, SettleAction.Discard, annotations);

    /// <summary>Gives the message back to the queue without counting a failure.</summary>
    /// <param name="annotations">Annotations to add. The names must start with <c>x-</c>. Only quorum queues keep them.</param>
    public void Requeue(AmqpMap? annotations = null) => Settle(SettleAction.Release, annotations);

    /// <summary>Retires the message as requeued inside <paramref name="transaction"/>.</summary>
    public void Requeue(
        AmqpTransaction transaction,
        AmqpMap? annotations = null) =>
        RetireInTransaction(transaction, SettleAction.Release, annotations);

    [SuppressMessage(
        "Concurrency",
        "ParallelChecker:Data race",
        Justification = "The state is written last, and nobody else has the object before the handler starts.")]
    internal void Open(
        ConsumerLink link,
        uint deliveryId,
        AmqpMessageView message)
    {
        _link = link;
        _deliveryId = deliveryId;
        _message = message;
        _isContentValid = true;
        Volatile.Write(ref _state, Unsettled);
    }

    /// <summary>Updates the link and delivery-id after AMQP 1.0 link recovery resumes an in-flight delivery.</summary>
    internal void Rebind(
        ConsumerLink link,
        uint deliveryId)
    {
        _link = link;
        _deliveryId = deliveryId;
    }

    /// <summary>Claims the settlement of the message unless that was done before.</summary>
    internal bool TryClaimSettlement() => Interlocked.CompareExchange(ref _state, Settled, Unsettled) == Unsettled;

    /// <summary>Settles the message unless that was done before.</summary>
    internal bool TrySettle(SettleAction action) => TrySettle(action, annotations: null);

    internal void CompleteTransactionalSettlement() => Volatile.Write(ref _state, Settled);

    internal void RevertTransactionalSettlement() =>
        Interlocked.CompareExchange(ref _state, Unsettled, TransactionPending);

    /// <summary>Makes the content unusable, because the handler returned and its memory is reused.</summary>
    internal void CloseContent()
    {
        _isContentValid = false;
        _message = default;
    }

    private static void ValidateAnnotations(AmqpMap annotations)
    {
        foreach (var (key, _) in annotations)
        {
            if (!key.TryGetString(out var name)
                || !name.StartsWith("x-", StringComparison.Ordinal))
            {
                throw new ArgumentException($"The annotation name '{key}' must start with x-.", nameof(annotations));
            }
        }
    }

    private void Settle(
        SettleAction action,
        AmqpMap? annotations)
    {
        if (_isPreSettled)
        {
            throw new InvalidOperationException("The broker settled the message when it was sent.");
        }

        if (annotations is not null)
        {
            ValidateAnnotations(annotations);
        }

        if (!TrySettle(action, annotations))
        {
            throw new InvalidOperationException("The message was already settled.");
        }
    }

    private void RetireInTransaction(
        AmqpTransaction transaction,
        SettleAction action,
        AmqpMap? annotations)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        transaction.EnsureActive();
        if (_isPreSettled)
        {
            throw new InvalidOperationException("The broker settled the message when it was sent.");
        }

        if (annotations is not null)
        {
            ValidateAnnotations(annotations);
        }

        if (Interlocked.CompareExchange(ref _state, TransactionPending, Unsettled) != Unsettled)
        {
            throw new InvalidOperationException("The message was already settled or retired in a transaction.");
        }

        var link = _link!;
        var deliveryId = _deliveryId;
        try
        {
            link.RetireInTransaction(deliveryId, action, annotations, transaction);
            transaction.RegisterRetired(new RetiredDelivery(this, link, deliveryId, action, annotations));
        }
        catch
        {
            Volatile.Write(ref _state, Unsettled);
            throw;
        }
    }

    private bool TrySettle(
        SettleAction action,
        AmqpMap? annotations)
    {
        if (Interlocked.CompareExchange(ref _state, Settled, Unsettled) != Unsettled)
        {
            return false;
        }

        try
        {
            _link!.Settle(_deliveryId, action, annotations, this);
            return true;
        }
        catch (ArgumentException)
        {
            // Nothing was sent, for example because the annotations do not fit into a frame.
            Volatile.Write(ref _state, Unsettled);
            throw;
        }
    }
}
