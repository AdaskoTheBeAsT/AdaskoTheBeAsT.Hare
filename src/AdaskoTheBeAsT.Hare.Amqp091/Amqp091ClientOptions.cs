using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Amqp091;

/// <summary>Settings of <see cref="Amqp091Client"/>.</summary>
public sealed record Amqp091ClientOptions
{
    private const int DefaultPort = 5672;
    private const int SmallestFrameSize = 4096;

    /// <summary>
    /// Gets the nodes of the cluster. The client starts with a random one and tries the others when it does not work.
    /// </summary>
    public IReadOnlyList<HareEndpoint> Endpoints { get; init; } = [new HareEndpoint("localhost", DefaultPort)];

    public string VirtualHost { get; init; } = "/";

    /// <summary>Gets the source of the user name and the password. It is asked for every connection attempt.</summary>
    public ICredentialsProvider Credentials { get; init; } = new StaticCredentialsProvider("guest", "guest");

    /// <summary>Gets the SASL mechanisms in the order of preference.</summary>
    public IReadOnlyList<ISaslMechanism> SaslMechanisms { get; init; } = Core.Security.SaslMechanisms.Default;

    /// <summary>Gets the name that the management UI shows for the connection.</summary>
    public string? ClientName { get; init; }

    /// <summary>Gets the TLS settings, or <see langword="null"/> for a connection without TLS.</summary>
    public TlsOptions? Tls { get; init; }

    /// <summary>
    /// Gets the heartbeat timeout in whole seconds. The broker may lower it. <see cref="TimeSpan.Zero"/> switches
    /// heartbeats off.
    /// </summary>
    public TimeSpan Heartbeat { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Gets the time for connecting to one endpoint, including the login.</summary>
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets the time to wait for the answer to a request such as a queue declaration.</summary>
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Gets the time that each step of a graceful close may take: running handlers, open confirms, and the goodbye of
    /// the broker.
    /// </summary>
    public TimeSpan CloseTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>Gets the policy for connecting and subscribing again.</summary>
    public IReconnectPolicy ReconnectPolicy { get; init; } = new ExponentialBackoffReconnectPolicy();

    /// <summary>Gets the factory for connections, or <see langword="null"/> for TCP. Tests can replace it.</summary>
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

    /// <summary>Gets the number of queued output bytes from which publishers have to wait.</summary>
    public int OutputHighWaterMark { get; init; } = 1024 * 1024;

    /// <summary>Gets the largest frame. The broker may lower it.</summary>
    public int MaxFrameSize { get; init; } = 128 * 1024;

    /// <summary>Gets the largest number of open channels per connection. The broker may lower it.</summary>
    public int MaxChannels { get; init; } = 2047;

    /// <summary>Gets the largest body that is accepted from the broker. A larger one closes the connection.</summary>
    public int MaxMessageSize { get; init; } = 512 * 1024 * 1024;

    /// <summary>
    /// Gets the function that declares the queues, exchanges and bindings. It runs on its own channel after every
    /// connect, so it must be repeatable.
    /// </summary>
    public Func<IAmqp091Topology, CancellationToken, ValueTask>? Topology { get; init; }

    /// <summary>
    /// Creates options from an address such as <c>amqps://user:password@host/vhost</c>. Change the rest with a
    /// <see langword="with"/> expression.
    /// </summary>
    public static Amqp091ClientOptions FromUri(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);
        var parsed = ConnectionUri.Parse(uri.OriginalString);
        var options = new Amqp091ClientOptions
        {
            Endpoints = [parsed.Endpoint],
            VirtualHost = parsed.VirtualHost,
            Tls = parsed.UseTls ? new TlsOptions() : null,
        };
        return parsed.UserName is null
            ? options
            : options with
            {
                Credentials = new StaticCredentialsProvider(parsed.UserName, parsed.Password ?? string.Empty),
            };
    }

    /// <summary>Throws an <see cref="ArgumentException"/> when a value cannot work.</summary>
    public void Validate()
    {
        ValidateList(Endpoints, nameof(Endpoints));
        ArgumentNullException.ThrowIfNull(VirtualHost);
        ArgumentNullException.ThrowIfNull(Credentials);
        ValidateList(SaslMechanisms, nameof(SaslMechanisms));
        ArgumentNullException.ThrowIfNull(ReconnectPolicy);
        ArgumentOutOfRangeException.ThrowIfLessThan(Heartbeat, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(Heartbeat.TotalSeconds, ushort.MaxValue, nameof(Heartbeat));
        ValidateTimeout(ConnectTimeout, nameof(ConnectTimeout));
        ValidateTimeout(RequestTimeout, nameof(RequestTimeout));
        ValidateTimeout(CloseTimeout, nameof(CloseTimeout));
        CreateSocketOptions().Validate();
        ArgumentOutOfRangeException.ThrowIfLessThan(OutputHighWaterMark, SmallestFrameSize);
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxFrameSize, SmallestFrameSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxChannels);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxChannels, ushort.MaxValue);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxMessageSize);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxMessageSize, Array.MaxLength);
    }

    /// <summary>Gets the settings for the TCP connections.</summary>
    internal SocketTransportOptions CreateSocketOptions() =>
        new()
        {
            Tls = Tls,
            SendBufferSize = SendBufferSize,
            ReceiveBufferSize = ReceiveBufferSize,
        };

    private static void ValidateList<T>(
        IReadOnlyList<T> values,
        string name)
    {
        ArgumentNullException.ThrowIfNull(values, name);
        if (values.Count == 0)
        {
            throw new ArgumentException("At least one value is needed.", name);
        }
    }

    private static void ValidateTimeout(
        TimeSpan value,
        string name)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero, name);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(value.TotalMilliseconds, int.MaxValue, name);
    }
}
