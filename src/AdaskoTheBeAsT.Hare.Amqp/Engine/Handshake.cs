using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp.Protocol;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Buffers;
using AdaskoTheBeAsT.Hare.Core.Connections;
using AdaskoTheBeAsT.Hare.Core.Messages;
using AdaskoTheBeAsT.Hare.Core.Security;

namespace AdaskoTheBeAsT.Hare.Amqp.Engine;

/// <summary>The steps from an open socket to an open AMQP connection.</summary>
internal sealed class Handshake
{
    private readonly FrameConnection _frames;
    private readonly AmqpClientOptions _options;
    private readonly OpenFrame _open;

    private readonly TaskCompletionSource<IReadOnlyCollection<string>> _mechanisms =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly TaskCompletionSource<OpenPerformative> _opened =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private volatile HandshakeStage _stage;

    public Handshake(
        FrameConnection frames,
        AmqpClientOptions options,
        OpenFrame open)
    {
        _frames = frames;
        _options = options;
        _open = open;
    }

    public bool IsDone => _stage == HandshakeStage.Done;

    public async Task<OpenPerformative> RunAsync(
        HareCredentials credentials,
        CancellationToken cancellationToken)
    {
        _frames.TryWrite(new ProtocolHeaderFrame(ProtocolId.Sasl));
        var offered = await _mechanisms.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        var mechanism = SaslMechanisms.Select(_options.SaslMechanisms, offered);
        _stage = HandshakeStage.Outcome;
        _frames.TryWrite(
            new SaslInitFrame(
                mechanism.Name,
                mechanism.CreateInitialResponse(credentials),
                _open.Hostname));
        return await _opened.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Handles a frame on the read loop.</summary>
    public void OnFrame(ReceivedFrame frame)
    {
        var bytes = frame.Span;
        if (InboundFrame.IsProtocolHeader(bytes))
        {
            OnProtocolHeader(bytes);
            return;
        }

        var parsed = InboundFrame.Parse(bytes);
        var isSasl = _stage is HandshakeStage.Mechanisms or HandshakeStage.Outcome;
        if (parsed.Type != (isSasl ? InboundFrame.SaslType : InboundFrame.AmqpType))
        {
            throw CreateUnexpectedFrame();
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
            case PerformativeCode.SaslMechanisms when _stage == HandshakeStage.Mechanisms:
                _mechanisms.TrySetResult(SaslMechanismsPerformative.Read(ref fields).Names);
                break;
            case PerformativeCode.SaslOutcome when _stage == HandshakeStage.Outcome:
                OnOutcome(ref fields);
                break;
            case PerformativeCode.Open when _stage == HandshakeStage.Open:
                var open = OpenPerformative.Read(ref fields);
                _stage = HandshakeStage.Done;
                _opened.TrySetResult(open);
                break;
            case PerformativeCode.Close when _stage == HandshakeStage.Open:
                var error = AmqpErrorInfo.Read(ref fields);
                throw error?.ToException("the connection")
                      ?? (HareException)new ConnectionClosedException("The broker refused the connection.");
            default:
                throw CreateUnexpectedFrame();
        }
    }

    public void Fail(HareException reason)
    {
        _mechanisms.TrySetException(reason);
        _opened.TrySetException(reason);

        // Nobody may be waiting. Reading the exception keeps it from being reported as unobserved.
        _ = _mechanisms.Task.Exception;
        _ = _opened.Task.Exception;
    }

    private static HareProtocolException CreateUnexpectedFrame() =>
        new("The broker sent an unexpected frame while the connection was opened.");

    private void OnProtocolHeader(ReadOnlySpan<byte> header)
    {
        var expected = _stage switch
        {
            HandshakeStage.SaslHeader => ProtocolId.Sasl,
            HandshakeStage.AmqpHeader => ProtocolId.Amqp,
            _ => throw CreateUnexpectedFrame(),
        };
        if (header[4] != (byte)expected
            || header[5] != 1
            || header[6] != 0
            || header[7] != 0)
        {
            throw new HareProtocolException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"The broker offers protocol {header[4]} version {header[5]}.{header[6]}.{header[7]} instead of AMQP 1.0."));
        }

        _stage = expected == ProtocolId.Sasl ? HandshakeStage.Mechanisms : HandshakeStage.Open;
    }

    private void OnOutcome(ref FieldReader fields)
    {
        const byte success = 0;
        const byte wrongCredentials = 1;
        const byte permanentFailure = 3;
        var code = fields.ReadUInt8()
                   ?? throw new HareProtocolException("The broker sent a SASL outcome without a code.");
        switch (code)
        {
            case success:
                _stage = HandshakeStage.AmqpHeader;
                _frames.TryWrite(new ProtocolHeaderFrame(ProtocolId.Amqp));
                _frames.TryWrite(_open);
                break;
            case wrongCredentials:
                throw new AuthenticationFailedException("The broker refused the credentials.");
            default:
                throw new BrokerException("The broker could not check the credentials.")
                {
                    Code = code,
                    IsTransient = code != permanentFailure,
                };
        }
    }
}
