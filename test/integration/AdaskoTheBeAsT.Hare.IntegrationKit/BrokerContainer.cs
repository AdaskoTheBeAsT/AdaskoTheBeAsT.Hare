using System;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Hare.Core.Transport;
using Docker.DotNet.Models;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Configurations;
using Testcontainers.RabbitMq;

namespace AdaskoTheBeAsT.Hare.IntegrationKit;

/// <summary>
/// A broker with the streams plugin. The environment variable <c>HARE_RABBITMQ_IMAGE</c> selects another version.
/// </summary>
/// <remarks>
/// With <c>HARE_RABBITMQ_DIRECT=true</c> the clients use the address of the container instead of a published port. It
/// works only when the clients run in a container of the same Docker network, and it takes the relay of Docker Desktop
/// out of a measurement.
/// </remarks>
public sealed class BrokerContainer : IAsyncDisposable
{
    public const string UserName = "hare";

    [SuppressMessage(
        "Security",
        "S2068:Hard-coded credentials",
        Justification = "A container that lives as long as the tests.")]
    public const string Password = "hare-secret";

    private const int AmqpPort = 5672;
    private const int StreamPort = 5552;
    private const string Plugins = "[rabbitmq_management,rabbitmq_stream,rabbitmq_stream_management].";

    private static readonly bool IsDirect = string.Equals(
        Environment.GetEnvironmentVariable("HARE_RABBITMQ_DIRECT"),
        "true",
        StringComparison.OrdinalIgnoreCase);

    private readonly RabbitMqContainer _container;

    /// <summary>Prepares a broker. It runs after <see cref="StartAsync"/>.</summary>
    /// <param name="isLoopbackOnly">
    /// Publishes the ports on 127.0.0.1 only. On all interfaces, Docker Desktop for Windows sends the traffic through a
    /// relay that adds pauses of about 40 ms, which hide the speed of a client. It does not work with a remote Docker host.
    /// </param>
    public BrokerContainer(bool isLoopbackOnly = false)
    {
        var builder = new RabbitMqBuilder(
                Environment.GetEnvironmentVariable("HARE_RABBITMQ_IMAGE") ?? "rabbitmq:4-management")
            .WithUsername(UserName)
            .WithPassword(Password)
            .WithPortBinding(StreamPort, assignRandomHostPort: true)
            .WithResourceMapping(Encoding.ASCII.GetBytes(Plugins), FilePath.Of("/etc/rabbitmq/enabled_plugins"))

            // It waits for a log message, because a rabbitmq command that runs before the server creates a cookie the
            // server cannot read.
            .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("Server startup complete"));
        _container = (isLoopbackOnly ? builder.WithCreateParameterModifier(PublishOnLoopbackOnly) : builder).Build();
    }

    public HareEndpoint AmqpEndpoint => GetEndpoint(AmqpPort);

    public HareEndpoint StreamEndpoint => GetEndpoint(StreamPort);

    public Task StartAsync(CancellationToken cancellationToken) => _container.StartAsync(cancellationToken);

    /// <summary>Runs <c>rabbitmqctl</c> and returns its output. A failure throws.</summary>
    public async Task<string> RunCtlAsync(params string[] arguments)
    {
        var result = await _container.ExecAsync(["rabbitmqctl", "--quiet", .. arguments]);
        return result.ExitCode == 0
            ? result.Stdout
            : throw new InvalidOperationException(
                $"rabbitmqctl {string.Join(' ', arguments)} failed: {result.Stdout}{result.Stderr}");
    }

    public ValueTask DisposeAsync() => _container.DisposeAsync();

    private static void PublishOnLoopbackOnly(CreateContainerParameters parameters)
    {
        var bindings = parameters.HostConfig?.PortBindings
                       ?? throw new InvalidOperationException("The container has no port bindings.");
        foreach (var binding in bindings.Values.SelectMany(static binding => binding))
        {
            binding.HostIP = "127.0.0.1";
        }
    }

    private HareEndpoint GetEndpoint(int port) =>
        IsDirect
            ? new HareEndpoint(_container.IpAddress, port)
            : new HareEndpoint(_container.Hostname, _container.GetMappedPublicPort(port));
}
