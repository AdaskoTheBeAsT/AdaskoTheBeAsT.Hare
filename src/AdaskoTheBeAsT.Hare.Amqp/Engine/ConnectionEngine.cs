using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>Runs the AMQP 1.0 protocol over one connection and hands frames to the sessions.</summary>
internal sealed class ConnectionEngine
    : IFrameProtocol,
        IAsyncDisposable
{
    private const ushort HighestChannel = 1023;

    private readonly ClientContext _context;
    private readonly Handshake _handshake;
    private readonly Lock _gate = new();
    private readonly Dictionary<ushort, AmqpSession> _sessions = [];

    // Only the read loop uses it.
    private readonly Dictionary<ushort, AmqpSession> _sessionsByRemoteChannel = [];
    private readonly TaskCompletionSource _closeReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _channelCount;
    private bool _isClosing;
    private bool _isTerminated;

    private ConnectionEngine(
        ClientContext context,
        ITransport transport)
    {
        _context = context;
        var options = context.Options;
        Frames = new FrameConnection(
            transport,
            new FrameConnectionOptions
            {
                OutputHighWaterMark = options.OutputHighWaterMark,
                MaxFrameLength = options.MaxFrameSize,
            },
            context.TimeProvider);
        MaxFrameSize = options.MaxFrameSize;
        _handshake = new Handshake(Frames, options, CreateOpenFrame(options));
    }

    public FrameConnection Frames { get; }

    /// <summary>Gets the largest frame that both sides accept.</summary>
    public int MaxFrameSize { get; private set; }

    public AmqpMap? BrokerProperties { get; private set; }

    public ClientContext Context => _context;

    public int HeaderSize => InboundFrame.HeaderSize;

    /// <summary>Opens the AMQP connection. It owns <paramref name="transport"/> from now on, also after a failure.</summary>
    public static async Task<ConnectionEngine> OpenAsync(
        ClientContext context,
        ITransport transport,
        HareCredentials credentials,
        CancellationToken cancellationToken)
    {
        var engine = new ConnectionEngine(context, transport);
        try
        {
            engine.Frames.Start(engine);
            var open = await engine._handshake.RunAsync(credentials, cancellationToken).ConfigureAwait(false);
            engine.OnOpened(open);
            return engine;
        }
        catch
        {
            await engine.Frames.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public long GetFrameLength(ReadOnlySpan<byte> header) =>
        InboundFrame.IsProtocolHeader(header)
            ? InboundFrame.HeaderSize
            : BinaryPrimitives.ReadUInt32BigEndian(header);

    public ValueTask OnFrameAsync(ReceivedFrame frame)
    {
        if (_handshake.IsDone)
        {
            Dispatch(frame);
        }
        else
        {
            _handshake.OnFrame(frame);
        }

        return ValueTask.CompletedTask;
    }

    public void WriteHeartbeat() => Frames.TryWrite(default(EmptyFrame));

    public void OnTerminated(HareException reason)
    {
        AmqpSession[] sessions;
        lock (_gate)
        {
            _isTerminated = true;
            sessions = [.. _sessions.Values];
            _sessions.Clear();
        }

        _handshake.Fail(reason);
        _closeReceived.TrySetResult();
        foreach (var session in sessions)
        {
            session.Terminate(Frames.CreateClosedException());
        }
    }

    /// <summary>Starts a session with its links and waits until the broker attached them.</summary>
    /// <param name="gate">The lock for the state of the session and its links.</param>
    /// <param name="links">The links.</param>
    /// <param name="cancellationToken">Stops waiting and ends the session.</param>
    public async Task OpenSessionAsync(
        Lock gate,
        AmqpLink[] links,
        CancellationToken cancellationToken)
    {
        var session = CreateSession(gate);
        try
        {
            session.Open(links);
            await Task.WhenAll(links.Select(link => link.Attached))
                .WaitAsync(_context.Options.RequestTimeout, _context.TimeProvider, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException exception)
        {
            session.Abandon();
            throw new TimeoutException("The broker did not attach the link in time.", exception);
        }
        catch
        {
            session.Abandon();
            throw;
        }
    }

    /// <summary>Forgets a session that ended on both sides, which frees its channel number.</summary>
    public void Remove(AmqpSession session)
    {
        lock (_gate)
        {
            _sessions.Remove(session.Channel);
        }
    }

    /// <summary>Closes the connection in an orderly way within the time limit, or at once when that fails.</summary>
    public async ValueTask DisposeAsync()
    {
        bool isFirst;
        lock (_gate)
        {
            isFirst = !_isClosing;
            _isClosing = true;
        }

        if (isFirst
            && _handshake.IsDone
            && Frames.TryWriteLast(default(CloseFrame)))
        {
            await _closeReceived.Task
                .WaitAsync(_context.Options.CloseTimeout, _context.TimeProvider)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        await Frames.DisposeAsync().ConfigureAwait(false);
    }

    private static OpenFrame CreateOpenFrame(AmqpClientOptions options)
    {
        var assembly = typeof(ConnectionEngine).Assembly.GetName();
        return new OpenFrame
        {
            ContainerId = options.ClientName,
            Hostname = $"vhost:{options.VirtualHost}",
            MaxFrameSize = (uint)options.MaxFrameSize,
            ChannelMax = HighestChannel,
            IdleTimeoutMilliseconds =
                options.Heartbeat == TimeSpan.Zero ? null : (uint)options.Heartbeat.TotalMilliseconds,
            Properties = new AmqpMap
            {
                ["connection_name"] = options.ClientName,
                ["product"] = assembly.Name,
                ["version"] = assembly.Version?.ToString(3),
                ["platform"] = ".NET",
            },
        };
    }

    private void OnOpened(OpenPerformative open)
    {
        MaxFrameSize = (int)Math.Min(open.MaxFrameSize, (uint)_context.Options.MaxFrameSize);
        _channelCount = Math.Min(open.ChannelMax, HighestChannel) + 1;
        BrokerProperties = open.Properties;
        var sendInterval = open.IdleTimeoutMilliseconds is { } idle and > 0
            ? TimeSpan.FromMilliseconds(idle / 2.0)
            : TimeSpan.Zero;
        Frames.StartHeartbeat(sendInterval, _context.Options.Heartbeat * 1.5);
    }

    private AmqpSession CreateSession(Lock gate)
    {
        lock (_gate)
        {
            if (_isTerminated || _isClosing)
            {
                throw Frames.CreateClosedException();
            }

            for (var channel = 0; channel < _channelCount; channel++)
            {
                if (!_sessions.ContainsKey((ushort)channel))
                {
                    var session = new AmqpSession(this, (ushort)channel, gate);
                    _sessions.Add(session.Channel, session);
                    return session;
                }
            }
        }

        throw new BrokerException(
            string.Create(
                CultureInfo.InvariantCulture,
                $"The broker allows {_channelCount} sessions per connection, and all are in use. Every publisher and consumer needs one. The broker setting is session_max_per_connection."))
        {
            Condition = "amqp:resource-limit-exceeded",
        };
    }

    private void Dispatch(ReceivedFrame frame)
    {
        var bytes = frame.Span;
        if (InboundFrame.IsProtocolHeader(bytes))
        {
            throw new HareProtocolException("The broker sent a protocol header on an open connection.");
        }

        var parsed = InboundFrame.Parse(bytes);
        if (parsed.Type != InboundFrame.AmqpType)
        {
            throw new HareProtocolException("The broker sent a SASL frame on an open connection.");
        }

        if (parsed.Body.IsEmpty)
        {
            return;
        }

        var reader = new AmqpReader(parsed.Body);
        var code = reader.ReadDescriptor();
        var fields = FieldReader.Open(ref reader);
        switch (code)
        {
            case PerformativeCode.Begin:
                OnBegin(parsed.Channel, BeginPerformative.Read(ref fields));
                break;
            case PerformativeCode.Close:
                OnClose(AmqpErrorInfo.Read(ref fields));
                break;
            default:
                // The session may have ended while the frame was on its way.
                if (_sessionsByRemoteChannel.TryGetValue(parsed.Channel, out var session))
                {
                    OnSessionFrame(
                        session,
                        parsed.Channel,
                        code,
                        ref fields,
                        frame,
                        parsed.BodyStart + reader.Position);
                }

                break;
        }
    }

    private void OnSessionFrame(
        AmqpSession session,
        ushort remoteChannel,
        ulong code,
        ref FieldReader fields,
        ReceivedFrame frame,
        int payloadStart)
    {
        switch (code)
        {
            case PerformativeCode.Transfer:
                var transfer = TransferPerformative.Read(ref fields, out var deliveryTag);
                session.OnTransfer(transfer, deliveryTag, frame, payloadStart);
                break;
            case PerformativeCode.Disposition:
                session.OnDisposition(DispositionPerformative.Read(ref fields));
                break;
            case PerformativeCode.Flow:
                session.OnFlow(FlowPerformative.Read(ref fields));
                break;
            case PerformativeCode.Attach:
                session.OnAttach(AttachPerformative.Read(ref fields));
                break;
            case PerformativeCode.Detach:
                session.OnDetach(DetachPerformative.Read(ref fields));
                break;
            case PerformativeCode.End:
                _sessionsByRemoteChannel.Remove(remoteChannel);
                session.OnEnd(AmqpErrorInfo.Read(ref fields));
                break;
            default:
                throw new HareProtocolException($"The broker sent an unknown performative 0x{code:x}.");
        }
    }

    private void OnBegin(
        ushort remoteChannel,
        BeginPerformative begin)
    {
        AmqpSession? session = null;
        if (begin.RemoteChannel is { } channel)
        {
            lock (_gate)
            {
                _sessions.TryGetValue(channel, out session);
            }
        }

        if (session is null
            || !_sessionsByRemoteChannel.TryAdd(remoteChannel, session))
        {
            throw new HareProtocolException("The broker started a session that this client did not ask for.");
        }

        session.OnBegin(begin);
    }

    private void OnClose(AmqpErrorInfo? error)
    {
        // It fails when this client sent its own close before, and then this frame is the answer.
        if (!Frames.TryWriteLast(default(CloseFrame)))
        {
            _closeReceived.TrySetResult();
            return;
        }

        Frames.CloseAfterFlush(
            error?.ToException("the connection")
            ?? (HareException)new ConnectionClosedException("The broker closed the connection."),
            _context.Options.CloseTimeout);
    }
}
