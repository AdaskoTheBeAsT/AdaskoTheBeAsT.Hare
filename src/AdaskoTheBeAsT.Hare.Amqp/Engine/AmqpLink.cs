using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>One direction of messages in a session. The session calls the members while its gate is held.</summary>
internal abstract class AmqpLink
{
    private readonly TaskCompletionSource _attached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private AmqpSession? _session;
    private HareException? _closeReason;

    protected AmqpLink(LinkDefinition definition)
    {
        Definition = definition;
    }

    public LinkDefinition Definition { get; }

    /// <summary>Gets a task that finishes when the broker attached the link, and fails when it refused.</summary>
    public Task Attached => _attached.Task;

    /// <summary>Gets a task that finishes, without an error, when the link is closed.</summary>
    public Task Completion => _completion.Task;

    public HareException? CloseReason => Volatile.Read(ref _closeReason);

    public bool IsOpen => CloseReason is null;

    public uint Handle { get; private set; }

    public uint? RemoteHandle { get; private set; }

    public AmqpSession Session => _session ?? throw new System.InvalidOperationException("The link has no session.");

    public void Bind(
        AmqpSession session,
        uint handle)
    {
        _session = session;
        Handle = handle;
    }

    public void OnAttach(AttachPerformative attach)
    {
        RemoteHandle = attach.Handle;

        // An attach without the far end announces a refusal. The error follows in a detach.
        if (Definition.IsReceiver ? !attach.HasSource : !attach.HasTarget)
        {
            return;
        }

        if (OnAttached(attach) is { } refusal)
        {
            FailAttach(refusal);
            return;
        }

        _attached.TrySetResult();
    }

    /// <summary>Handles new credit or an echo request from the broker.</summary>
    public abstract void OnFlow(FlowPerformative flow);

    /// <summary>Handles a change of the number of frames that the session may send.</summary>
    public virtual void OnSendWindow()
    {
    }

    public virtual void OnTransfer(
        TransferPerformative transfer,
        ReadOnlySpan<byte> deliveryTag,
        ReceivedFrame frame,
        int payloadStart) =>
        throw new HareProtocolException("The broker sent a message on a link that only sends.");

    public virtual void OnDisposition(DispositionPerformative disposition)
    {
    }

    /// <summary>Handles deliveries that the broker takes back or settles on its own.</summary>
    public virtual void OnRemoteSettlement(DispositionPerformative disposition)
    {
    }

    public void Close(HareException reason)
    {
        if (!IsOpen)
        {
            return;
        }

        Volatile.Write(ref _closeReason, reason);
        FailAttach(reason);
        OnClosed(reason);
        _completion.TrySetResult();
    }

    /// <summary>Handles a successful attach.</summary>
    /// <returns>Why the link is not usable, or <see langword="null"/>.</returns>
    protected abstract HareException? OnAttached(AttachPerformative attach);

    protected abstract void OnClosed(HareException reason);

    private void FailAttach(HareException reason)
    {
        _attached.TrySetException(reason);

        // Nobody may be waiting. Reading the exception keeps it from being reported as unobserved.
        _ = _attached.Task.Exception;
    }
}
