using System;
using System.Diagnostics.CodeAnalysis;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>A link that receives. It joins the frames of a message and gives credit to the broker.</summary>
internal abstract class ReceiverLink : AmqpLink
{
    /// <summary>The largest message that RabbitMQ can be configured to accept.</summary>
    private const int MaximumMessageSize = 512 * 1024 * 1024;

    private readonly int _credit;
    private uint _deliveryCount;
    private uint _deliveryLimit;
    private uint _deliveryId;
    private bool _isSettled;
    private int _doneSinceGrant;
    private int _pending;
    private bool _isStopped;
    private ReceiveBlock? _assembly;
    private int _assembledLength;

    protected ReceiverLink(
        LinkDefinition definition,
        int credit)
        : base(definition)
    {
        _credit = credit;
    }

    /// <summary>Gets a value indicating whether delivery tags and resumed transfers are tracked for link recovery.</summary>
    protected virtual bool TracksDeliveryTags => false;

    public override void OnFlow(FlowPerformative flow)
    {
        if (flow.Echo)
        {
            Session.SendFlow(Handle, _deliveryCount, GetFreeCredit());
        }
    }

    public override void OnTransfer(
        TransferPerformative transfer,
        ReadOnlySpan<byte> deliveryTag,
        ReceivedFrame frame,
        int payloadStart)
    {
        if (_assembly is null)
        {
            StartMessage(transfer);
            if (TracksDeliveryTags
                && transfer.IsResumed
                && !transfer.IsAborted
                && OnResumedTransfer(transfer, _deliveryId, deliveryTag, frame, payloadStart))
            {
                return;
            }

            if (TracksDeliveryTags && !transfer.IsAborted)
            {
                OnDeliveryStarted(_deliveryId, deliveryTag);
            }
        }

        if (transfer.IsAborted)
        {
            DropAssembly();
            if (TracksDeliveryTags)
            {
                OnPartialAborted(_deliveryId);
            }

            CompleteOne();
            return;
        }

        var length = frame.Length - payloadStart;
        if (_assembly is null
            && !transfer.HasMore)
        {
            frame.Block.Retain();
            OnMessage(new ReceivedMessage(frame.Block, frame.Start + payloadStart, length, _deliveryId, _isSettled));
            return;
        }

        Append(frame.Span[payloadStart..]);
        _isSettled |= transfer.IsSettled;
        if (!transfer.HasMore)
        {
            var block = _assembly!;
            _assembly = null;
            OnMessage(new ReceivedMessage(block, start: 0, _assembledLength, _deliveryId, _isSettled));
        }
    }

    /// <summary>Asks the broker for no more messages. The caller holds the gate.</summary>
    public void Stop()
    {
        if (!IsOpen || _isStopped)
        {
            return;
        }

        _isStopped = true;
        Session.SendFlow(Handle, _deliveryCount, linkCredit: 0);
    }

    /// <summary>
    /// Handles a complete message. The link gets the reference to the memory block and must release it. The caller
    /// holds the gate.
    /// </summary>
    protected abstract void OnMessage(in ReceivedMessage message);

    /// <summary>
    /// Handles a resumed transfer (<c>resume=true</c>). Returns <see langword="true"/> when the transfer is fully
    /// handled and should not continue into normal payload assembly/delivery.
    /// </summary>
    protected virtual bool OnResumedTransfer(
        TransferPerformative transfer,
        uint deliveryId,
        ReadOnlySpan<byte> deliveryTag,
        ReceivedFrame frame,
        int payloadStart) =>
        false;

    /// <summary>Records the delivery tag of a newly started delivery when <see cref="TracksDeliveryTags"/> is enabled.</summary>
    protected virtual void OnDeliveryStarted(
        uint deliveryId,
        ReadOnlySpan<byte> deliveryTag)
    {
    }

    /// <summary>Notifies the subclass that a partially received delivery was aborted.</summary>
    protected virtual void OnPartialAborted(uint deliveryId)
    {
    }

    /// <summary>Detaches any in-progress multi-frame assembly buffer for link recovery, transferring ownership to the caller.</summary>
    protected ReceiveBlock? DetachAssembly(
        out uint deliveryId,
        out int assembledLength)
    {
        deliveryId = _deliveryId;
        assembledLength = _assembledLength;
        var block = _assembly;
        _assembly = null;
        _assembledLength = 0;
        return block;
    }

    /// <summary>Restores a previously saved partial assembly buffer before appending resumed frames.</summary>
    protected void RestoreAssembly(
        ReceiveBlock block,
        int assembledLength)
    {
        _assembly = block;
        _assembledLength = assembledLength;
    }

    /// <summary>Gives the place of a finished message to a new one. The caller holds the gate.</summary>
    protected void CompleteOne() => CompleteMany(1);

    /// <summary>Gives the place of finished messages to new ones. The caller holds the gate.</summary>
    protected void CompleteMany(int count)
    {
        _pending -= count;
        _doneSinceGrant += count;
        if (_doneSinceGrant >= Math.Max(1, _credit / 2)
            && !_isStopped)
        {
            GrantCredit();
        }
    }

    protected override HareException? OnAttached(AttachPerformative attach)
    {
        _deliveryCount = attach.InitialDeliveryCount;
        GrantCredit();
        return null;
    }

    protected override void OnClosed(HareException reason) => DropAssembly();

    private uint GetFreeCredit() => _isStopped ? 0 : (uint)Math.Max(0, _credit - _pending);

    private void GrantCredit()
    {
        _doneSinceGrant = 0;
        var credit = GetFreeCredit();
        _deliveryLimit = unchecked(_deliveryCount + credit);
        Session.SendFlow(Handle, _deliveryCount, credit);
    }

    private void StartMessage(TransferPerformative transfer)
    {
        if (SerialNumber.Distance(_deliveryLimit, _deliveryCount) <= 0)
        {
            throw new HareProtocolException("The broker sent more messages than the link credit allows.");
        }

        _deliveryId = transfer.DeliveryId
                      ?? throw new HareProtocolException("The broker sent a message without a delivery-id.");
        _isSettled = transfer.IsSettled;
        _deliveryCount = unchecked(_deliveryCount + 1);
        _assembledLength = 0;
        _pending++;
    }

    private void Append(ReadOnlySpan<byte> payload)
    {
        var required = (long)_assembledLength + payload.Length;
        if (required > MaximumMessageSize)
        {
            throw new HareProtocolException("The broker sent a message that is larger than 512 MiB.");
        }

        if (_assembly is null
            || _assembly.Capacity < required)
        {
            var larger = ReceiveBlock.Rent((int)Math.Max(64, Math.Min(required * 2, MaximumMessageSize)));
            if (_assembly is not null)
            {
                _assembly.GetSpan(0, _assembledLength).CopyTo(larger.GetSpan(0, _assembledLength));
                _assembly.Release();
            }

            _assembly = larger;
        }

        payload.CopyTo(_assembly.GetSpan(_assembledLength, payload.Length));
        _assembledLength = (int)required;
    }

    [SuppressMessage(
        "Concurrency",
        "ParallelChecker:Data race",
        Justification = "The session calls it while it holds the gate.")]
    private void DropAssembly()
    {
        _assembly?.Release();
        _assembly = null;
    }
}
