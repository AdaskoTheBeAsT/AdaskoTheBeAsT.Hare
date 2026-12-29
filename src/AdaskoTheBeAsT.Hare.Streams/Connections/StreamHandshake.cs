using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Streams.Protocol;
using Microsoft.Extensions.Logging;

namespace AdaskoTheBeAsT.Hare.Streams.Connections;

/// <summary>Brings a new connection to the state in which it can be used.</summary>
internal sealed class StreamHandshake
{
    private static readonly string ClientVersion =
        typeof(StreamHandshake).Assembly.GetName().Version?.ToString(3) ?? "0.0.0";

    private readonly StreamClientOptions _options;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;

    public StreamHandshake(
        StreamClientOptions options,
        ILogger logger,
        TimeProvider timeProvider)
    {
        _options = options;
        _logger = logger;
        _timeProvider = timeProvider;
    }

    public async Task RunAsync(
        StreamConnection connection,
        CancellationToken cancellationToken)
    {
        connection.Start();
        var brokerProperties = await connection
            .ExchangePropertiesAsync(CreateClientProperties(), cancellationToken)
            .ConfigureAwait(false);
        var brokerVersion = brokerProperties.GetValueOrDefault("version", string.Empty);
        var offered = await connection.GetSaslMechanismsAsync(cancellationToken).ConfigureAwait(false);
        var mechanism = SaslMechanisms.Select(_options.SaslMechanisms, offered);
        var credentials = await _options.Credentials.WaitForCredentialsAsync(cancellationToken).ConfigureAwait(false);
        await connection
            .AuthenticateAsync(mechanism.Name, mechanism.CreateInitialResponse(credentials), cancellationToken)
            .ConfigureAwait(false);

        var suggested = await connection.GetTuneAsync(cancellationToken).ConfigureAwait(false);
        var settings = suggested.Negotiate(_options.MaxFrameSize, _options.Heartbeat);
        connection.Frames.Write(new TuneFrame(settings));
        connection.ApplyTune(settings);
        await connection.OpenAsync(_options.VirtualHost, cancellationToken).ConfigureAwait(false);
        var capabilities =
            await GetCapabilitiesAsync(connection, brokerVersion, cancellationToken).ConfigureAwait(false);
        var heartbeat = TimeSpan.FromSeconds(settings.HeartbeatSeconds);
        connection.Frames.StartHeartbeat(heartbeat / 2, heartbeat * 1.5);
        connection.CompleteHandshake(capabilities);
        if (capabilities.SupportsSecretRefresh
            && credentials.ExpiresAt is { } expiresAt)
        {
            var refresher = new CredentialRefresher(
                _options.Credentials,
                async (
                    renewed,
                    stopToken) => await connection
                    .AuthenticateAsync(mechanism.Name, mechanism.CreateInitialResponse(renewed), stopToken)
                    .ConfigureAwait(false),
                _timeProvider,
                _logger);
            connection.StartCredentialRefresh(refresher, expiresAt);
        }
    }

    private static async Task<BrokerCapabilities> GetCapabilitiesAsync(
        StreamConnection connection,
        string brokerVersion,
        CancellationToken cancellationToken)
    {
        var commands = BrokerCapabilities.CanExchangeCommands(brokerVersion)
            ? await connection
                .ExchangeCommandVersionsAsync(BrokerCapabilities.Client, cancellationToken)
                .ConfigureAwait(false)
            : [];
        return new BrokerCapabilities(brokerVersion, commands);
    }

    private Dictionary<string, string> CreateClientProperties()
    {
        var properties = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["product"] = "AdaskoTheBeAsT.Hare.Streams",
            ["version"] = ClientVersion,
            ["platform"] = RuntimeInformation.FrameworkDescription,
        };
        if (_options.ClientName is { } name)
        {
            properties["connection_name"] = name;
        }

        return properties;
    }
}
