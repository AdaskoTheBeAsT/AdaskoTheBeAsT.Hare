using System;
using System.Collections.Generic;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Amqp;

/// <summary>Settings of an <see cref="AmqpClient"/>.</summary>
public sealed record AmqpClientOptions
{
    private const int DefaultPort = 5672;
    private const int SmallestFrameSize = 512;
    private const string DefaultGuest = "guest";

    /// <summary>
    /// Gets the brokers of one cluster. The client starts with a random one and tries the others when that fails.
    /// </summary>
    public IReadOnlyList<HareEndpoint> Endpoints { get; init; } = [new HareEndpoint("localhost", DefaultPort)];

    public string VirtualHost { get; init; } = "/";

    /// <summary>
    /// Gets the source of the credentials. For OAuth 2, return an empty user name, the token as the password and its
    /// expiry time.
    /// </summary>
    public ICredentialsProvider Credentials { get; init; } = new StaticCredentialsProvider(DefaultGuest, DefaultGuest);

    /// <summary>Gets the SASL mechanisms, the preferred one first.</summary>
    public IReadOnlyList<ISaslMechanism> SaslMechanisms { get; init; } = Core.Security.SaslMechanisms.Default;

    /// <summary>Gets the name that the broker shows for the connection.</summary>
    public string ClientName { get; init; } = "AdaskoTheBeAsT.Hare";

    /// <summary>Gets the TLS settings, or <see langword="null"/> for a plain connection.</summary>
    public TlsOptions? Tls { get; init; }

    /// <summary>
    /// Gets the time after which a silent connection counts as dead. <see cref="TimeSpan.Zero"/> switches the check
    /// off.
    /// </summary>
    public TimeSpan Heartbeat { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Gets the time limit for connecting to one endpoint, authentication included.</summary>
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets the time limit for the answer to a management request and for attaching a link.</summary>
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(20);

    /// <summary>Gets the time limit for each step of an orderly close.</summary>
    public TimeSpan CloseTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>Gets the rule for connecting again.</summary>
    public IReconnectPolicy ReconnectPolicy { get; init; } = new ExponentialBackoffReconnectPolicy();

    /// <summary>Gets another way to open connections, for example for tests.</summary>
    public ITransportFactory? TransportFactory { get; init; }

    /// <summary>
    /// Gets the size of the operating system send buffer. With <see langword="null"/> it is 1 MiB on Windows, and the
    /// system chooses it everywhere else. It is ignored when <see cref="TransportFactory"/> is set.
    /// </summary>
    public int? SendBufferSize { get; init; }

    /// <summary>
    /// Gets the size of the operating system receive buffer. The default and the exception are the same as for
    /// <see cref="SendBufferSize"/>.
    /// </summary>
    public int? ReceiveBufferSize { get; init; }

    /// <summary>Gets the number of unsent bytes from which on publishers wait.</summary>
    public int OutputHighWaterMark { get; init; } = 1024 * 1024;

    /// <summary>Gets the largest frame. Larger messages are split into several frames.</summary>
    public int MaxFrameSize { get; init; } = 128 * 1024;

    /// <summary>
    /// Gets a function that declares queues, exchanges and bindings. It runs after every connect, before publishers and
    /// consumers go on, so it must be repeatable.
    /// </summary>
    public AmqpTopologyHandler? Topology { get; init; }

    /// <summary>Gets the number of the first message and frame of a session. The protocol lets it start anywhere.</summary>
    internal uint InitialSequenceNumber { get; init; }

    /// <summary>
    /// Creates options from an address such as <c>amqps://user:password@host/vhost</c>. Change the rest with a
    /// <see langword="with"/> expression.
    /// </summary>
    public static AmqpClientOptions FromUri(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);
        var parsed = ConnectionUri.Parse(uri.OriginalString);
        return new AmqpClientOptions
        {
            Endpoints = [parsed.Endpoint],
            VirtualHost = parsed.VirtualHost,
            Tls = parsed.UseTls ? new TlsOptions() : null,
            Credentials = new StaticCredentialsProvider(
                parsed.UserName ?? DefaultGuest,
                parsed.Password ?? DefaultGuest),
        };
    }

    /// <summary>Throws when a setting is not usable.</summary>
    public void Validate()
    {
        ArgumentNullException.ThrowIfNull(Endpoints);
        ArgumentNullException.ThrowIfNull(SaslMechanisms);
        ArgumentNullException.ThrowIfNull(Credentials);
        ArgumentNullException.ThrowIfNull(ReconnectPolicy);
        ArgumentException.ThrowIfNullOrEmpty(VirtualHost);
        ArgumentException.ThrowIfNullOrEmpty(ClientName);
        ArgumentOutOfRangeException.ThrowIfZero(Endpoints.Count, nameof(Endpoints));
        ArgumentOutOfRangeException.ThrowIfZero(SaslMechanisms.Count, nameof(SaslMechanisms));
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(ConnectTimeout, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(RequestTimeout, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(CloseTimeout, TimeSpan.Zero);
        CreateSocketOptions().Validate();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(OutputHighWaterMark);
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxFrameSize, SmallestFrameSize);
        if (Heartbeat != TimeSpan.Zero)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(Heartbeat, TimeSpan.FromSeconds(1));
            ArgumentOutOfRangeException.ThrowIfGreaterThan(Heartbeat, TimeSpan.FromDays(1));
        }
    }

    /// <summary>Gets the settings for the TCP connections.</summary>
    internal SocketTransportOptions CreateSocketOptions() =>
        new()
        {
            Tls = Tls,
            SendBufferSize = SendBufferSize,
            ReceiveBufferSize = ReceiveBufferSize,
        };

    /// <summary>Returns a copy that later changes to the lists do not reach.</summary>
    internal AmqpClientOptions Copy() =>
        this with
        {
            Endpoints = [.. Endpoints],
            SaslMechanisms = [.. SaslMechanisms],
        };
}
