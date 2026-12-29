using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Resilience;
using AdaskoTheBeAsT.Hare.Core.Security;
using AdaskoTheBeAsT.Hare.Core.Transport;

namespace AdaskoTheBeAsT.Hare.Streams;

/// <summary>Settings of a <see cref="StreamClient"/>.</summary>
public sealed record StreamClientOptions
{
    /// <summary>The port of the broker plugin without TLS.</summary>
    public const int DefaultPort = 5552;

    private const int MaxEntitiesPerConnection = 256;

    /// <summary>Gets the brokers to ask for the location of streams. They are tried in a random order.</summary>
    public IReadOnlyList<HareEndpoint> Endpoints { get; init; } = [new HareEndpoint("localhost", DefaultPort)];

    public string VirtualHost { get; init; } = "/";

    public ICredentialsProvider Credentials { get; init; } = new StaticCredentialsProvider("guest", "guest");

    /// <summary>Gets the accepted SASL mechanisms in order of preference.</summary>
    public IReadOnlyList<ISaslMechanism> SaslMechanisms { get; init; } = Core.Security.SaslMechanisms.Default;

    /// <summary>Gets the name that the broker shows for the connections.</summary>
    public string? ClientName { get; init; }

    /// <summary>Gets the TLS settings, or <see langword="null"/> for plain connections.</summary>
    public TlsOptions? Tls { get; init; }

    /// <summary>Gets the time without traffic after which a peer counts as dead. Zero switches heartbeats off.</summary>
    public TimeSpan Heartbeat { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>Gets the limit for opening one connection, from the socket to the finished handshake.</summary>
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets the limit for the answer to one request.</summary>
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(20);

    /// <summary>Gets the limit for each step of a graceful close.</summary>
    public TimeSpan CloseTimeout { get; init; } = TimeSpan.FromSeconds(10);

    public IReconnectPolicy ReconnectPolicy { get; init; } = new ExponentialBackoffReconnectPolicy();

    /// <summary>Gets a replacement for TCP connections. <see cref="Tls"/> is ignored when it is set.</summary>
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

    /// <summary>Gets the number of queued output bytes from which publishers wait.</summary>
    public int OutputHighWaterMark { get; init; } = 1024 * 1024;

    /// <summary>Gets the mapping for advertised addresses, or <see langword="null"/> to use them as they are.</summary>
    public IStreamAddressResolver? AddressResolver { get; init; }

    /// <summary>Gets the number of producers that share a connection, at most 256.</summary>
    public int MaxProducersPerConnection { get; init; } = MaxEntitiesPerConnection;

    /// <summary>Gets the number of consumers that share a connection, at most 256.</summary>
    public int MaxConsumersPerConnection { get; init; } = MaxEntitiesPerConnection;

    /// <summary>
    /// Gets the largest frame. It limits the size of a published message and of every received frame except chunks.
    /// </summary>
    public int MaxFrameSize { get; init; } = 1024 * 1024;

    /// <summary>
    /// Gets the largest accepted chunk of messages. The broker builds chunks without looking at the frame size.
    /// </summary>
    public int MaxChunkSize { get; init; } = 256 * 1024 * 1024;

    /// <summary>Gets the largest accepted size of a compressed batch after decompression.</summary>
    public int MaxUncompressedBatchSize { get; init; } = 64 * 1024 * 1024;

    /// <summary>Gets a value indicating whether the checksum of every received chunk is verified.</summary>
    public bool VerifyChecksums { get; init; } = true;

    /// <summary>
    /// Gets more codecs for compressed batches. GZip, Snappy and LZ4 are built in, and so is Zstandard from .NET 11
    /// on. A codec in this list replaces a built-in one with the same <see cref="ICompressionCodec.Compression"/>.
    /// </summary>
    public IReadOnlyList<ICompressionCodec> CompressionCodecs { get; init; } = [];

    /// <summary>Gets a function that declares streams. It runs after every connect and reconnect of the client.</summary>
    public Func<IStreamTopology, CancellationToken, ValueTask>? Topology { get; init; }

    /// <summary>
    /// Creates options from a connection string such as <c>rabbitmq-stream://user:password@host:5552/vhost</c>. The
    /// scheme <c>rabbitmq-stream+tls</c> switches TLS on.
    /// </summary>
    public static StreamClientOptions FromUri(Uri uri)
    {
        ArgumentNullException.ThrowIfNull(uri);
        var parsed = ConnectionUri.Parse(uri.OriginalString);
        if (!uri.Scheme.StartsWith("rabbitmq-stream", StringComparison.OrdinalIgnoreCase))
        {
            throw new FormatException("The connection string scheme must be rabbitmq-stream or rabbitmq-stream+tls.");
        }

        var options = new StreamClientOptions
        {
            Endpoints = [parsed.Endpoint],
            VirtualHost = parsed.VirtualHost,
            Tls = parsed.UseTls ? new TlsOptions() : null,
        };
        return parsed.UserName is { } userName
            ? options with
            {
                Credentials = new StaticCredentialsProvider(userName, parsed.Password ?? string.Empty),
            }
            : options;
    }

    /// <summary>Throws an <see cref="ArgumentException"/> when a setting cannot work.</summary>
    public void Validate()
    {
        ArgumentNullException.ThrowIfNull(Endpoints);
        ArgumentNullException.ThrowIfNull(SaslMechanisms);
        ArgumentNullException.ThrowIfNull(CompressionCodecs);
        ArgumentNullException.ThrowIfNull(Credentials);
        ArgumentNullException.ThrowIfNull(ReconnectPolicy);
        ArgumentException.ThrowIfNullOrEmpty(VirtualHost);
        if (Endpoints.Count == 0
            || Endpoints.Any(endpoint => endpoint is null))
        {
            throw new ArgumentException("The option Endpoints needs at least one entry.");
        }

        if (SaslMechanisms.Count == 0)
        {
            throw new ArgumentException("The option SaslMechanisms needs at least one entry.");
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(Heartbeat, TimeSpan.Zero);
        ThrowIfNotPositive(ConnectTimeout, nameof(ConnectTimeout));
        ThrowIfNotPositive(RequestTimeout, nameof(RequestTimeout));
        ThrowIfNotPositive(CloseTimeout, nameof(CloseTimeout));
        CreateSocketOptions().Validate();
        ArgumentOutOfRangeException.ThrowIfLessThan(OutputHighWaterMark, 4096);
        ThrowIfNotEntityCount(MaxProducersPerConnection, nameof(MaxProducersPerConnection));
        ThrowIfNotEntityCount(MaxConsumersPerConnection, nameof(MaxConsumersPerConnection));
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxFrameSize, 4096);
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxChunkSize, 4096);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxChunkSize, Array.MaxLength / 2);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxFrameSize, Array.MaxLength / 2);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxUncompressedBatchSize);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(MaxUncompressedBatchSize, Array.MaxLength / 2);
    }

    /// <summary>Gets the settings for the TCP connections.</summary>
    internal SocketTransportOptions CreateSocketOptions() =>
        new()
        {
            Tls = Tls,
            SendBufferSize = SendBufferSize,
            ReceiveBufferSize = ReceiveBufferSize,
        };

    /// <summary>Copies the lists, so later changes by the caller have no effect.</summary>
    internal StreamClientOptions Copy() =>
        this with
        {
            Endpoints = [.. Endpoints],
            SaslMechanisms = [.. SaslMechanisms],
            CompressionCodecs = [.. CompressionCodecs],
        };

    private static void ThrowIfNotPositive(
        TimeSpan value,
        string name) =>
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero, name);

    private static void ThrowIfNotEntityCount(
        int value,
        string name)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value, name);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(value, MaxEntitiesPerConnection, name);
    }
}
