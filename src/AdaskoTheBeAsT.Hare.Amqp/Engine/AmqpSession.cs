using System;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>
/// One session. Every publisher and every consumer has its own, because RabbitMQ ends the whole session for most
/// errors of a link.
/// </summary>
/// <remarks>
/// <see cref="Gate"/> guards the session and its links. The links are called while it is held, so they must not run
/// foreign code.
/// </remarks>
internal sealed class AmqpSession
{
    /// <summary>The number of transfer frames that the broker may send before the client allows more.</summary>
    public const uint IncomingWindow = 2048;

    private const uint OutgoingWindow = int.MaxValue;

    private readonly ConnectionEngine _engine;
    private readonly TaskCompletionSource _ended = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private AmqpLink[] _links = [];
    private SessionState _state;
    private uint _nextIncomingId;
    private uint _incomingWindow = IncomingWindow;
    private uint _nextOutgoingId;
    private uint _remoteIncomingWindow;

    public AmqpSession(
        ConnectionEngine engine,
        ushort channel,
        Lock gate)
    {
        _engine = engine;
        Channel = channel;
        Gate = gate;
    }

    public ushort Channel { get; }

    public Lock Gate { get; }

    public ConnectionEngine Engine => _engine;

    public FrameConnection Frames => _engine.Frames;

    public int MaxFrameSize => _engine.MaxFrameSize;

    public string? BrokerVersion =>
        _engine.BrokerProperties is { } properties
        && properties.TryGetValue("version", out var version)
        && version.TryGetString(out var text)
            ? text
            : null;

    /// <summary>Gets the number of transfer frames that the broker accepts now.</summary>
    public uint SendWindow => _remoteIncomingWindow;

    /// <summary>Gets the number of the first message and of the first frame.</summary>
    public uint InitialOutgoingId => _engine.Context.Options.InitialSequenceNumber;

    public void Open(AmqpLink[] links)
    {
        lock (Gate)
        {
            _nextOutgoingId = InitialOutgoingId;
            _links = links;
            for (var i = 0; i < links.Length; i++)
            {
                links[i].Bind(this, (uint)i);
            }

            Frames.Write(
                new BeginFrame
                {
                    Channel = Channel,
                    NextOutgoingId = _nextOutgoingId,
                    IncomingWindow = IncomingWindow,
                    OutgoingWindow = OutgoingWindow,
                    HandleMax = (uint)links.Length - 1,
                });
            foreach (var link in links)
            {
                Frames.Write(new AttachFrame(Channel, link.Handle, link.Definition, InitialOutgoingId, MaxFrameSize));
            }
        }
    }

    /// <summary>Ends the session without waiting for the broker.</summary>
    public void Abandon()
    {
        lock (Gate)
        {
            SendEnd(
                new ConnectionClosedException("The link was closed by this client.")
                {
                    IsClientInitiated = true,
                });
        }
    }

    /// <summary>Ends the session and waits for the answer of the broker within the time limit.</summary>
    public Task CloseAsync()
    {
        Abandon();
        return WaitForEndAsync();
    }

    /// <summary>Suspends all links (<c>closed=false</c>) and ends the session so durable termini survive.</summary>
    public Task SuspendAsync()
    {
        lock (Gate)
        {
            SendEnd(
                new ConnectionClosedException("The link was suspended by this client.")
                {
                    IsClientInitiated = true,
                },
                closed: false);
        }

        return WaitForEndAsync();
    }

    /// <summary>Sends one or more transfer frames. The caller holds <see cref="Gate"/> and checked the window.</summary>
    public bool TrySend(TransferFrame transfer) => TrySend(transfer, transfer.FrameCount);

    /// <summary>Sends transfer frames from a batch. The caller holds <see cref="Gate"/> and checked the window.</summary>
    public bool TrySend<TFrame>(
        scoped TFrame transfer,
        int frameCount)
        where TFrame : IOutboundFrame, allows ref struct
    {
        if (!Frames.TryWrite(transfer))
        {
            return false;
        }

        unchecked
        {
            _nextOutgoingId += (uint)frameCount;
        }

        _remoteIncomingWindow -= (uint)frameCount;
        return true;
    }

    /// <summary>
    /// Enqueues transfer frames without flushing yet. The caller holds <see cref="Gate"/> and checked the window, and
    /// flushes <paramref name="flush"/> after releasing <see cref="Gate"/>.
    /// </summary>
    public bool TryEnqueue<TFrame>(
        scoped TFrame transfer,
        int frameCount,
        out OutboundFlush flush)
        where TFrame : IOutboundFrame, allows ref struct
    {
        if (!Frames.TryEnqueue(transfer, out flush))
        {
            return false;
        }

        unchecked
        {
            _nextOutgoingId += (uint)frameCount;
        }

        _remoteIncomingWindow -= (uint)frameCount;
        return true;
    }

    /// <summary>Sends the state of a link together with the state of the session. The caller holds the gate.</summary>
    public void SendFlow(
        uint? handle = null,
        uint? deliveryCount = null,
        uint? linkCredit = null)
    {
        if (linkCredit is > 0 and <= IncomingWindow / 2)
        {
            _incomingWindow = IncomingWindow;
        }

        Frames.TryWrite(
            new FlowFrame
            {
                Channel = Channel,
                NextIncomingId = _nextIncomingId,
                IncomingWindow = _incomingWindow,
                NextOutgoingId = _nextOutgoingId,
                OutgoingWindow = OutgoingWindow,
                Handle = handle,
                DeliveryCount = deliveryCount,
                LinkCredit = linkCredit,
            });
    }

    public void OnBegin(BeginPerformative begin)
    {
        lock (Gate)
        {
            _nextIncomingId = begin.NextOutgoingId;
            _remoteIncomingWindow = begin.IncomingWindow;
            if (_state == SessionState.Opening)
            {
                _state = SessionState.Open;
            }
        }
    }

    public void OnAttach(AttachPerformative attach)
    {
        lock (Gate)
        {
            if (_state != SessionState.Open)
            {
                return;
            }

            foreach (var link in _links)
            {
                // The two links of a pair share a name and differ in direction.
                if (link.RemoteHandle is null
                    && link.Definition.IsReceiver != attach.IsReceiver
                    && string.Equals(link.Definition.Name, attach.Name, StringComparison.Ordinal))
                {
                    link.OnAttach(attach);
                    return;
                }
            }
        }

        throw new HareProtocolException("The broker attached a link that this client did not ask for.");
    }

    public void OnFlow(FlowPerformative flow)
    {
        lock (Gate)
        {
            if (_state != SessionState.Open)
            {
                return;
            }

            var nextExpected = flow.NextIncomingId ?? InitialOutgoingId;
            var window = SerialNumber.Distance(unchecked(nextExpected + flow.IncomingWindow), _nextOutgoingId);
            _remoteIncomingWindow = flow.IncomingWindow > int.MaxValue ? int.MaxValue : (uint)Math.Max(0, window);
            if (flow.Handle is { } handle)
            {
                FindLink(handle).OnFlow(flow);
            }
            else if (flow.Echo)
            {
                SendFlow();
            }

            foreach (var link in _links)
            {
                link.OnSendWindow();
            }
        }
    }

    public void OnTransfer(
        TransferPerformative transfer,
        ReadOnlySpan<byte> deliveryTag,
        ReceivedFrame frame,
        int payloadStart)
    {
        lock (Gate)
        {
            if (_state != SessionState.Open)
            {
                return;
            }

            if (_incomingWindow == 0)
            {
                throw new HareProtocolException("The broker sent more frames than the session window allows.");
            }

            _nextIncomingId = unchecked(_nextIncomingId + 1);
            _incomingWindow--;
            FindLink(transfer.Handle).OnTransfer(transfer, deliveryTag, frame, payloadStart);
            if (_incomingWindow <= IncomingWindow / 2)
            {
                _incomingWindow = IncomingWindow;
                SendFlow();
            }
        }
    }

    public void OnDisposition(DispositionPerformative disposition)
    {
        lock (Gate)
        {
            if (_state != SessionState.Open)
            {
                return;
            }

            if (!disposition.IsFromReceiver)
            {
                foreach (var link in _links)
                {
                    link.OnRemoteSettlement(disposition);
                }

                return;
            }

            foreach (var link in _links)
            {
                link.OnDisposition(disposition);
            }

            if (!disposition.IsSettled
                && (disposition.Outcome is not null || disposition.DeclaredTransactionId is not null))
            {
                Frames.TryWrite(new SettledFrame(Channel, disposition.First, disposition.Last));
            }
        }
    }

    public void OnDetach(DetachPerformative detach)
    {
        lock (Gate)
        {
            // The links of a session belong together, so the end of one ends all.
            SendEnd(ToReason(detach.Error, "the link"), closed: detach.Closed);
        }
    }

    public void OnEnd(AmqpErrorInfo? error)
    {
        lock (Gate)
        {
            if (_state is SessionState.Opening or SessionState.Open)
            {
                Frames.TryWrite(new EndFrame(Channel));
            }

            _state = SessionState.Ended;
            CloseLinks(ToReason(error, "the session"));
        }

        _engine.Remove(this);
        _ended.TrySetResult();
    }

    /// <summary>Ends everything because the connection is gone.</summary>
    public void Terminate(HareException reason)
    {
        lock (Gate)
        {
            _state = SessionState.Ended;
            CloseLinks(reason);
        }

        _ended.TrySetResult();
    }

    private static HareException ToReason(
        AmqpErrorInfo? error,
        string what) =>
        error is null
            ? new ConnectionClosedException($"The broker closed {what}.")
            : error.ToException(what);

    private async Task WaitForEndAsync()
    {
        var context = _engine.Context;
        await _ended.Task
            .WaitAsync(context.Options.CloseTimeout, context.TimeProvider)
            .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (!_ended.Task.IsCompleted)
        {
            AmqpLog.EndNotAnswered(context.Logger, Channel);
        }
    }

    private void SendEnd(
        HareException reason,
        bool closed = true)
    {
        if (_state is SessionState.Ending or SessionState.Ended)
        {
            return;
        }

        _state = SessionState.Ending;
        foreach (var link in _links.Where(link => link.RemoteHandle is not null))
        {
            Frames.TryWrite(new DetachFrame(Channel, link.Handle, closed));
        }

        Frames.TryWrite(new EndFrame(Channel));
        CloseLinks(reason);
    }

    private void CloseLinks(HareException reason)
    {
        foreach (var link in _links)
        {
            link.Close(reason);
        }
    }

    [SuppressMessage(
        "Minor Code Smell",
        "S3267:Loops should be simplified with LINQ expressions",
        Justification = "LINQ allocates, and this runs for every message.")]
    private AmqpLink FindLink(uint remoteHandle)
    {
        foreach (var link in _links)
        {
            if (link.RemoteHandle == remoteHandle)
            {
                return link;
            }
        }

        throw new HareProtocolException("The broker used a link that is not attached.");
    }
}
