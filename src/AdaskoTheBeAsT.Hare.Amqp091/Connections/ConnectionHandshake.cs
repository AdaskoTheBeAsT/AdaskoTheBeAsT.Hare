using System;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Amqp091.Protocol;
using AdaskoTheBeAsT.Hare.Amqp091.Requests;
using AdaskoTheBeAsT.Hare.Core;
using AdaskoTheBeAsT.Hare.Core.Security;

namespace AdaskoTheBeAsT.Hare.Amqp091.Connections;

/// <summary>Logs in, negotiates the limits and opens the virtual host.</summary>
internal sealed class ConnectionHandshake
{
    private readonly ConnectionContext _context;
    private readonly Amqp091ClientOptions _options;

    public ConnectionHandshake(ConnectionContext context)
    {
        _context = context;
        _options = context.Options;
    }

    /// <summary>Runs the handshake and returns the credentials that were used.</summary>
    public async Task<HareCredentials> RunAsync(CancellationToken cancellationToken)
    {
        var greeting = await _context.Control.CallAsync(
                default(ProtocolHeaderFrame),
                new PendingRequest<ServerGreeting>(
                    new MethodCall("the protocol header", Method: 0, MethodIds.ConnectionStart),
                    ServerGreeting.Read),
                Timeout.InfiniteTimeSpan,
                cancellationToken)
            .ConfigureAwait(false);
        _context.ServerProperties = greeting.Properties;
        var mechanism = SaslMechanisms.Select(_options.SaslMechanisms, greeting.Mechanisms);
        var credentials = await _options.Credentials.WaitForCredentialsAsync(cancellationToken).ConfigureAwait(false);
        var limits = await LogInAsync(greeting, mechanism, credentials, cancellationToken).ConfigureAwait(false);
        ApplyLimits(
            limits.Negotiate(
                new TuneSettings(
                    (ushort)_options.MaxChannels,
                    _options.MaxFrameSize,
                    (ushort)Math.Ceiling(_options.Heartbeat.TotalSeconds))));
        await CallAsync(
                ConnectionMethods.Open(_options.VirtualHost),
                static (ref _) => true,
                cancellationToken)
            .ConfigureAwait(false);
        _context.Control.MarkOpen();
        return credentials;
    }

    private async Task<TuneSettings> LogInAsync(
        ServerGreeting greeting,
        ISaslMechanism mechanism,
        HareCredentials credentials,
        CancellationToken cancellationToken)
    {
        try
        {
            return await CallAsync(
                    ConnectionMethods.StartOk(
                        ConnectionMethods.CreateClientProperties(_options.ClientName),
                        mechanism.Name,
                        mechanism.CreateInitialResponse(credentials)),
                    TuneSettings.Read,
                    cancellationToken)
                .ConfigureAwait(false);
        }
        catch (ConnectionClosedException exception) when (!greeting.ReportsFailedLogin)
        {
            throw new AuthenticationFailedException(
                "The broker closed the connection instead of accepting the credentials.",
                exception);
        }
    }

    private void ApplyLimits(TuneSettings limits)
    {
        _context.MaxFrameSize = limits.MaxFrameSize;
        _context.Frames.MaxFrameLength = limits.MaxFrameSize;
        _context.Channels.Maximum = limits.MaxChannels;
        _context.Frames.Write(new MethodFrame(0, ConnectionMethods.TuneOk(limits), int.MaxValue));

        // The broker watches with the same timeout, so half of it leaves room for one late heartbeat.
        var heartbeat = TimeSpan.FromSeconds(limits.HeartbeatSeconds);
        _context.Frames.StartHeartbeat(heartbeat / 2, heartbeat * 1.5);
    }

    private Task<TResult> CallAsync<TResult>(
        MethodCall call,
        ReplyHandler<TResult> onReply,
        CancellationToken cancellationToken) =>
        _context.Control.CallAsync(
            new MethodFrame(0, call, int.MaxValue),
            new PendingRequest<TResult>(call, onReply),
            Timeout.InfiniteTimeSpan,
            cancellationToken);
}
