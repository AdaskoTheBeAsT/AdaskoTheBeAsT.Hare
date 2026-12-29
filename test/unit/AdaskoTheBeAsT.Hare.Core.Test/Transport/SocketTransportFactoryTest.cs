using System;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Hare.Core.Test.Transport;

public sealed class SocketTransportFactoryTest : IDisposable
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);

    public SocketTransportFactoryTest()
    {
        _listener.Start();
    }

    private HareEndpoint Endpoint => new("localhost", ((IPEndPoint)_listener.LocalEndpoint).Port);

    public void Dispose() => _listener.Dispose();

    [Fact]
    public async Task PlainConnectionsCarryDataInBothDirectionsAsync()
    {
        var factory = new SocketTransportFactory(
            new SocketTransportOptions
            {
                SendBufferSize = 32768,
                ReceiveBufferSize = 32768,
            });
        await using var transport = await factory.ConnectAsync(Endpoint, CancellationToken.None);
        using var server = await _listener.AcceptTcpClientAsync();

        await ExchangeAsync(transport, server.GetStream());

        transport.RemoteEndpoint.Should().Be(Endpoint);
    }

    [Fact]
    public async Task EncryptedConnectionsCarryDataInBothDirectionsAsync()
    {
        using var certificate = CreateCertificate("localhost");
        var expectedHash = certificate.GetCertHashString();
        var factory = CreateTlsFactory((
                _,
                presented,
                _,
                _) =>
            string.Equals(presented!.GetCertHashString(), expectedHash, StringComparison.Ordinal));
        var connecting = factory.ConnectAsync(Endpoint, CancellationToken.None).AsTask();
        using var server = await _listener.AcceptTcpClientAsync();
        await using var stream = new SslStream(server.GetStream());
        await stream.AuthenticateAsServerAsync(certificate).WaitAsync(Timeout);
        await using var transport = await connecting.WaitAsync(Timeout);

        await ExchangeAsync(transport, stream);
    }

    [Fact]
    public async Task UntrustedCertificatesAreRefusedByDefaultAsync()
    {
        using var certificate = CreateCertificate("localhost");
        var connecting = CreateTlsFactory(callback: null).ConnectAsync(Endpoint, CancellationToken.None).AsTask();
        using var server = await _listener.AcceptTcpClientAsync();
        await using var stream = new SslStream(server.GetStream());
        var authenticating = stream.AuthenticateAsServerAsync(certificate);

        await FluentActions.Awaiting(() => connecting.WaitAsync(Timeout))
            .Should()
            .ThrowAsync<AuthenticationException>();

        // With TLS 1.3 the server can finish before the client refuses, so only the end matters, not the result.
        await Task.WhenAny(authenticating).WaitAsync(Timeout);
    }

    [Fact]
    public async Task AbortEndsAPendingReadAsync()
    {
        await using var transport = await new SocketTransportFactory().ConnectAsync(Endpoint, CancellationToken.None);
        using var server = await _listener.AcceptTcpClientAsync();
        var reading = transport.ReadAsync(new byte[10]).AsTask();

        transport.Abort();

        (await FluentActions.Awaiting(() => reading.WaitAsync(Timeout)).Should().ThrowAsync<Exception>())
            .Which.Should()
            .Match(e => e is SocketException || e is ObjectDisposedException || e is OperationCanceledException);
        transport.Abort();
    }

    [Fact]
    public async Task ConnectingToNobodyFailsAndCanBeCanceledAsync()
    {
        var endpoint = Endpoint;
        var factory = new SocketTransportFactory();
        await FluentActions
            .Awaiting(() => factory.ConnectAsync(endpoint, new CancellationToken(canceled: true)).AsTask())
            .Should()
            .ThrowAsync<OperationCanceledException>();
        _listener.Stop();

        await FluentActions
            .Awaiting(() => factory.ConnectAsync(endpoint, CancellationToken.None).AsTask())
            .Should()
            .ThrowAsync<SocketException>();
    }

    private static SocketTransportFactory CreateTlsFactory(RemoteCertificateValidationCallback? callback) =>
        new(
            new SocketTransportOptions
            {
                Tls = new TlsOptions
                {
                    RemoteCertificateValidationCallback = callback,
                    CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
                },
            });

    private static X509Certificate2 CreateCertificate(string host)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest($"CN={host}", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName(host);
        request.CertificateExtensions.Add(names.Build());
        var now = DateTimeOffset.UtcNow;
        using var certificate = request.CreateSelfSigned(now.AddDays(-1), now.AddDays(1));

        // Windows cannot use a certificate whose key exists only in memory for a TLS server.
        return X509CertificateLoader.LoadPkcs12(certificate.Export(X509ContentType.Pkcs12), password: null);
    }

    private static async Task ExchangeAsync(
        ITransport transport,
        Stream server)
    {
        ReadOnlyMemory<byte> data = new byte[]
        {
            1,
            2,
            3,
            4,
            5,
        };
        while (!data.IsEmpty)
        {
            data = data[await transport.WriteAsync(data).AsTask().WaitAsync(Timeout)..];
        }

        var received = new byte[5];
        await server.ReadExactlyAsync(received).AsTask().WaitAsync(Timeout);
        received.Should().Equal(1, 2, 3, 4, 5);
        await server.WriteAsync(
            new byte[]
            {
                9,
                8,
            });
        var buffer = new byte[10];
        var read = 0;
        while (read < 2)
        {
            read += await transport.ReadAsync(buffer.AsMemory(read)).AsTask().WaitAsync(Timeout);
        }

        buffer[..2].Should().Equal(9, 8);
    }
}
