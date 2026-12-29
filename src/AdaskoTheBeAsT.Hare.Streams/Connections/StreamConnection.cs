using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Diagnostics;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AdaskoTheBeAsT.Hare.Streams.Diagnostics;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>One connection to a broker node. It matches responses with requests and forwards the rest to entities.</summary>
internal sealed class StreamConnection
    : IFrameProtocol,
        ISupervisedConnection,
        IStreamRequestChannel
{
    public const int MaxEntities = 256;

    private const int NotOpened = 0;
    private const int Opened = 1;
    private const int Ended = 2;
    private const int FrameHeaderSize = 8;

    private static readonly BrokerCapabilities UnknownCapabilities = new(string.Empty, []);

    private readonly StreamClientOptions _options;
    private readonly HareMetrics _metrics;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;
    private readonly PendingRequestTable _requests = new();
    private readonly IPublisherSink?[] _publishers = new IPublisherSink?[MaxEntities];
    private readonly ISubscriptionSink?[] _subscriptions = new ISubscriptionSink?[MaxEntities];
    private readonly TaskCompletionSource<TuneSettings> _tune = new(TaskCreationOptions.RunContinuationsAsynchronously);

    [SuppressMessage(
        "Usage",
        "CA2213:Disposable fields should be disposed",
        Justification = "CloseCoreAsync disposes it after everything that uses it ended.")]
    private readonly CancellationTokenSource _closing = new();

    private readonly Lock _closeGate = new();
    private Task? _close;
    private Task _credentialRefresh = Task.CompletedTask;
    private int _maxFrameSize;
    private int _maxChunkSize;
    private int _state;
    private volatile bool _isClosing;
    private volatile bool _isClosedByClient;

    public StreamConnection(
        ITransport transport,
        StreamClientOptions options,
        HareMetrics metrics,
        ILogger logger,
        TimeProvider timeProvider)
    {
        _options = options;
        _metrics = metrics;
        _logger = logger;
        _timeProvider = timeProvider;
        _maxFrameSize = options.MaxFrameSize;

        // Nothing larger than a normal frame is accepted before the peer has proved to be a broker.
        _maxChunkSize = options.MaxFrameSize;
        Frames = new FrameConnection(
            transport,
            new FrameConnectionOptions
            {
                OutputHighWaterMark = options.OutputHighWaterMark,
                MaxFrameLength = Math.Max(options.MaxFrameSize, options.MaxChunkSize)
                                 + StreamFrameWriter.SizeFieldLength,
            },
            timeProvider);
    }

    public FrameConnection Frames { get; }

    public HareEndpoint RemoteEndpoint => Frames.RemoteEndpoint;

    public bool IsOpen => Frames.IsOpen && !_isClosing;

    public Task Completion => Frames.Completion;

    /// <summary>Gets the negotiated size of a frame without its size field.</summary>
    public int MaxFrameSize => Volatile.Read(ref _maxFrameSize);

    public BrokerCapabilities Capabilities { get; private set; } = UnknownCapabilities;

    int IFrameProtocol.HeaderSize => FrameHeaderSize;

    public void Start() => Frames.Start(this);

    /// <summary>Waits for the settings that the broker suggests after the authentication.</summary>
    public Task<TuneSettings> GetTuneAsync(CancellationToken cancellationToken) =>
        _tune.Task.WaitAsync(cancellationToken);

    public void ApplyTune(TuneSettings settings) =>
        Volatile.Write(ref _maxFrameSize, checked((int)settings.MaxFrameSize));

    /// <summary>Marks the handshake as finished.</summary>
    public void CompleteHandshake(BrokerCapabilities capabilities)
    {
        Capabilities = capabilities;
        Volatile.Write(ref _maxChunkSize, _options.MaxChunkSize);
        if (Interlocked.CompareExchange(ref _state, Opened, NotOpened) == NotOpened)
        {
            _metrics.ConnectionOpened();
            StreamLog.Connected(_logger, RemoteEndpoint, capabilities.BrokerVersion);
        }
    }

    /// <summary>Keeps the credentials valid until the connection is closed.</summary>
    public void StartCredentialRefresh(
        CredentialRefresher refresher,
        DateTimeOffset expiresAt) =>
        _credentialRefresh = refresher.RunAsync(expiresAt, _closing.Token);

    /// <summary>Registers an entity before it is declared, or removes it with <see langword="null"/>.</summary>
    public void SetPublisher(
        byte publisherId,
        IPublisherSink? sink) =>
        Volatile.Write(ref _publishers[publisherId], sink);

    /// <inheritdoc cref="SetPublisher"/>
    public void SetSubscription(
        byte subscriptionId,
        ISubscriptionSink? sink) =>
        Volatile.Write(ref _subscriptions[subscriptionId], sink);

    public async Task<TResult> RequestAsync<TState, TResult>(
        ushort key,
        TState state,
        Action<PooledBufferWriter, TState> writeContent,
        StreamResponseParser<TResult> parse,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var request = new PendingRequest<TResult>(key, parse);
        var correlationId = _requests.Add(request);
        try
        {
            Frames.Write(new RequestFrame<TState>(key, correlationId, state, writeContent, MaxFrameSize));
            return await request.Task
                .WaitAsync(_options.RequestTimeout, _timeProvider, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException exception)
        {
            throw new TimeoutException(
                $"The broker at {RemoteEndpoint} did not answer {StreamCommandKey.GetName(key)} within {_options.RequestTimeout}.",
                exception);
        }
        catch (ConnectionClosedException exception) when (_isClosedByClient && !exception.IsClientInitiated)
        {
            // The broker can end the connection as soon as it got the close, before this side does.
            throw new ConnectionClosedException(
                $"The connection to {RemoteEndpoint} was closed by the client.",
                exception)
            {
                IsClientInitiated = true,
            };
        }
        finally
        {
            _requests.Remove(correlationId);
        }
    }

    /// <summary>Closes the connection politely, waits a limited time for the answer and releases everything.</summary>
    public ValueTask DisposeAsync()
    {
        lock (_closeGate)
        {
            _close ??= Task.Run(CloseCoreAsync, CancellationToken.None);
            return new ValueTask(_close);
        }
    }

    long IFrameProtocol.GetFrameLength(ReadOnlySpan<byte> header)
    {
        var size = BinaryPrimitives.ReadUInt32BigEndian(header);
        var key = BinaryPrimitives.ReadUInt16BigEndian(header[StreamFrameWriter.SizeFieldLength..]);
        var limit = key == StreamCommandKey.Deliver ? Volatile.Read(ref _maxChunkSize) : MaxFrameSize;
        return size <= (uint)limit
            ? size + StreamFrameWriter.SizeFieldLength
            : throw new HareProtocolException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The broker sent a frame of {size} bytes with the key 0x{key:x4}. The limit is {limit}."));
    }

    ValueTask IFrameProtocol.OnFrameAsync(ReceivedFrame frame)
    {
        var reader = new StreamFrameReader(frame.Span[StreamFrameWriter.SizeFieldLength..]);
        var key = reader.ReadUInt16();
        var version = reader.ReadUInt16();
        switch (key)
        {
            case StreamCommandKey.PublishConfirm:
                OnPublishConfirm(ref reader);
                break;
            case StreamCommandKey.Deliver:
                OnDeliver(frame, ref reader, version);
                break;
            case StreamCommandKey.Heartbeat:
                break;
            case StreamCommandKey.PublishError:
                OnPublishError(ref reader);
                break;
            case StreamCommandKey.MetadataUpdate:
                OnMetadataUpdate(ref reader);
                break;
            case StreamCommandKey.ConsumerUpdate:
                OnConsumerUpdate(ref reader);
                break;
            case StreamCommandKey.Tune:
                _tune.TrySetResult(new TuneSettings(reader.ReadUInt32(), reader.ReadUInt32()));
                break;
            case StreamCommandKey.Close:
                OnClose(ref reader);
                break;
            case StreamCommandKey.Credit | StreamCommandKey.ResponseFlag:

                // Credit for a subscription that was just removed is refused. That is expected and harmless.
                StreamLog.Ignored(_logger, "a credit error", RemoteEndpoint);
                break;
            case > StreamCommandKey.ResponseFlag:
                OnResponse(key, ref reader);
                break;
            default:
                if (_logger.IsEnabled(LogLevel.Debug))
                {
                    var command = StreamCommandKey.GetName(key);
                    StreamLog.Ignored(_logger, command, RemoteEndpoint);
                }

                break;
        }

        return ValueTask.CompletedTask;
    }

    void IFrameProtocol.WriteHeartbeat() => Frames.TryWrite(default(HeartbeatFrame));

    void IFrameProtocol.OnTerminated(HareException reason)
    {
        _requests.FailAll(Frames.CreateClosedException);
        _tune.TrySetException(Frames.CreateClosedException());

        // Reading the exception keeps it from being reported as unobserved when the handshake never came this far.
        _ = _tune.Task.Exception;
        foreach (var entity in GetEntities())
        {
            entity.OnConnectionLost(reason);
        }

        if (Interlocked.Exchange(ref _state, Ended) == Opened)
        {
            _metrics.ConnectionClosed(_isClosing || reason is ConnectionClosedException { IsClientInitiated: true });
            StreamLog.Disconnected(_logger, RemoteEndpoint, reason);
        }
    }

    private IEnumerable<IConnectionEntity> GetEntities() =>
        _publishers.Cast<IConnectionEntity?>().Concat(_subscriptions).OfType<IConnectionEntity>();

    private void OnPublishConfirm(ref StreamFrameReader reader)
    {
        var publisherId = reader.ReadByte();
        var count = reader.ReadArrayLength(sizeof(ulong));
        var publishingIds = reader.Take(count * sizeof(ulong));
        if (Volatile.Read(ref _publishers[publisherId]) is { } publisher)
        {
            publisher.OnConfirmed(publishingIds);
        }
        else
        {
            StreamLog.Ignored(_logger, "a confirm", RemoteEndpoint);
        }
    }

    private void OnPublishError(ref StreamFrameReader reader)
    {
        var publisherId = reader.ReadByte();
        var count = reader.ReadArrayLength(sizeof(ulong) + sizeof(ushort));
        var publisher = Volatile.Read(ref _publishers[publisherId]);
        for (var i = 0; i < count; i++)
        {
            var publishingId = reader.ReadUInt64();
            var code = (StreamResponseCode)reader.ReadUInt16();
            publisher?.OnRejected(publishingId, code);
        }
    }

    private void OnDeliver(
        ReceivedFrame frame,
        ref StreamFrameReader reader,
        ushort version)
    {
        var subscriptionId = reader.ReadByte();
        if (version > 1)
        {
            // The offset up to which the stream is replicated. Nothing here needs it.
            reader.ReadUInt64();
        }

        if (Volatile.Read(ref _subscriptions[subscriptionId]) is { } subscription)
        {
            subscription.OnChunk(frame, StreamFrameWriter.SizeFieldLength + reader.Position);
        }
        else
        {
            StreamLog.Ignored(_logger, "a chunk", RemoteEndpoint);
        }
    }

    private void OnMetadataUpdate(ref StreamFrameReader reader)
    {
        var code = (StreamResponseCode)reader.ReadUInt16();
        var stream = reader.ReadRequiredString();
        foreach (var entity in GetEntities().Where(e => string.Equals(e.Stream, stream, StringComparison.Ordinal)))
        {
            entity.OnStreamUnavailable(code);
        }
    }

    private void OnConsumerUpdate(ref StreamFrameReader reader)
    {
        var correlationId = reader.ReadUInt32();
        var subscriptionId = reader.ReadByte();
        var isActive = reader.ReadByte() == 1;
        if (Volatile.Read(ref _subscriptions[subscriptionId]) is { } subscription)
        {
            subscription.OnConsumerUpdate(correlationId, isActive);
        }
        else
        {
            Frames.TryWrite(new ConsumerUpdateResponseFrame(correlationId, offset: null));
        }
    }

    private void OnClose(ref StreamFrameReader reader)
    {
        var correlationId = reader.ReadUInt32();
        var code = (StreamResponseCode)reader.ReadUInt16();
        var text = reader.ReadRequiredString();
        Frames.TryWriteLast(new CloseResponseFrame(correlationId));
        Frames.CloseAfterFlush(
            new ConnectionClosedException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The broker closed the connection: {text} (code {(int)code}).")),
            _options.CloseTimeout);
    }

    private void OnResponse(
        ushort key,
        ref StreamFrameReader reader)
    {
        if (!_requests.TryComplete((ushort)(key & ~StreamCommandKey.ResponseFlag), reader.ReadUInt32(), ref reader)
            && _logger.IsEnabled(LogLevel.Debug))
        {
            var command = StreamCommandKey.GetName(key);
            StreamLog.Ignored(_logger, command, RemoteEndpoint);
        }
    }

    private async Task CloseCoreAsync()
    {
        _isClosedByClient = Frames.IsOpen;
        _isClosing = true;
        await _closing.CancelAsync().ConfigureAwait(false);
        if (Volatile.Read(ref _state) == Opened)
        {
            var request = new PendingRequest<bool>(StreamCommandKey.Close, StreamRequests.ReadNothing);
            var frame = new RequestFrame<string>(
                StreamCommandKey.Close,
                _requests.Add(request),
                "Closed by the client",
                StreamRequests.WriteClose,
                MaxFrameSize);
            if (Frames.TryWriteLast(frame))
            {
                await ((Task)request.Task)
                    .WaitAsync(_options.CloseTimeout, _timeProvider, CancellationToken.None)
                    .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }

        await Frames.DisposeAsync().ConfigureAwait(false);
        await _credentialRefresh.ConfigureAwait(false);
        _closing.Dispose();
    }
}
